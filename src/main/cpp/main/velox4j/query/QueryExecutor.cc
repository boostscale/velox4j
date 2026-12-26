/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "velox4j/query/QueryExecutor.h"
#include <folly/executors/InlineExecutor.h>

#include <velox/exec/Operator.h>
#include <velox/exec/PlanNodeStats.h>
#include <velox/exec/Task.h>
#include "velox4j/config/QueryConfig.h"
#include "velox4j/connector/Connectors.h"
#include "velox4j/init/Globals.h"
#include "velox4j/query/Query.h"

#include <utility>

namespace velox4j {

using namespace facebook::velox;

QueryTaskStats::QueryTaskStats(const exec::TaskStats& taskStats)
    : taskStats_(taskStats) {}

folly::dynamic QueryTaskStats::toJson() const {
  folly::dynamic obj = folly::dynamic::object;
  obj["planStats"] = exec::toPlanStatsJson(taskStats_);
  return obj;
}

QueryTask::QueryTask(
    MemoryManager* memoryManager,
    std::shared_ptr<const Query> query)
    : memoryManager_(memoryManager), query_(std::move(query)) {
  static std::atomic<uint32_t> executionId{
      0}; // Velox query ID, same with taskId.
  const uint32_t eid = executionId++;
  // The query's config map also holds Velox's own entries, which
  // parseByPrefix() leaves to Velox.
  const query_config::Knobs knobs =
      query_config::parseByPrefix(query_->queryConfig()->toMap());
  const bool parallel = knobs.get(query_config::EXECUTION_MODE) ==
      query_config::ExecutionMode::PARALLEL;
  const int32_t maxDrivers = knobs.get(query_config::MAX_DRIVERS);
  const int32_t maxThreads = knobs.get(query_config::MAX_THREADS);

  if (parallel) {
    folly::Executor* drivers = globals().driverExecutor;
    if (maxThreads > 0) {
      limitingExecutor_ =
          std::make_unique<ConcurrencyLimitingExecutor>(drivers, maxThreads);
      drivers = limitingExecutor_.get();
    }
    executor_ = std::make_unique<DrainingExecutor>(drivers);
  }

  if (auto* spill = globals().spillExecutor) {
    spillExecutor_ = std::make_unique<DrainingExecutor>(spill);
  }

  exec::CursorParameters params;
  params.planNode = query_->plan();
  params.queryCtx = core::QueryCtx::create(
      executor_.get(),
      core::QueryConfig{query_->queryConfig()->toMap()},
      query_->connectorConfig()->toMap(),
      cache::AsyncDataCache::getInstance(),
      memoryManager_
          ->getVeloxPool(
              fmt::format("Query Memory Pool - EID {}", std::to_string(eid)),
              memory::MemoryPool::Kind::kAggregate)
          ->shared_from_this(),
      spillExecutor_.get(),
      fmt::format("Query Context - EID {}", std::to_string(eid)));
  if (auto* io = globals().ioExecutor) {
    ioExecutor_ = std::make_unique<DrainingExecutor>(io);
  }
  params.queryCtx->setRegistry(
      connector::ConnectorRegistry::kRegistryKey,
      newConnectors(ioExecutor_.get()));
  params.taskIdPrefix = fmt::format("Task - EID {}", std::to_string(eid));
  params.spillDirectory = knobs.get(query_config::SPILL_DIRECTORY);
  if (parallel) {
    params.serialExecution = false;
    params.maxDrivers = maxDrivers;
    // Copies each batch into this pool, which loads its lazy vectors on the
    // driver's thread: a driver may move on before Java reads the batch.
    params.copyResult = true;
    params.outputPool =
        memoryManager_
            ->getVeloxPool(
                fmt::format("Query Output Pool - EID {}", std::to_string(eid)),
                memory::MemoryPool::Kind::kLeaf)
            ->shared_from_this();
    cursor_ = exec::TaskCursor::create(params);
  } else {
    params.serialExecution = true;
    // Returns the task's own vectors, without copying them. saveDrivers()
    // keeps a lazy vector loadable after the task finishes.
    params.copyResult = false;
    cursor_ = exec::TaskCursor::create(params);
    saveDrivers();
  }
}

QueryTask::~QueryTask() {
  // Waits for the drivers to stop, because the parallel cursor does not, and a
  // running driver still uses the memory pools of this task.
  cursor_->task()->requestCancel().wait();
}

ExportIterator::State QueryTask::advance() {
  if (hasPendingState_) {
    hasPendingState_ = false;
    return pendingState_;
  }
  VELOX_CHECK_NULL(pending_);
  return next(false);
}

void QueryTask::wait() {
  VELOX_CHECK(!hasPendingState_);
  VELOX_CHECK_NULL(pending_);
  pendingState_ = next(true);
  hasPendingState_ = true;
}

RowVectorPtr QueryTask::get() {
  VELOX_CHECK_NOT_NULL(
      pending_,
      "QueryTask: No pending row vector to return. Make sure the "
      "iterator is available via member function advance() first");
  const auto out = pending_;
  pending_ = nullptr;
  return out;
}

void QueryTask::addSplit(
    const core::PlanNodeId& planNodeId,
    int32_t groupId,
    std::shared_ptr<connector::ConnectorSplit> connectorSplit) {
  auto cs = connectorSplit;
  cursor_->task()->addSplit(planNodeId, exec::Split{std::move(cs), groupId});
}

void QueryTask::noMoreSplits(const core::PlanNodeId& planNodeId) {
  cursor_->task()->noMoreSplits(planNodeId);
}

std::unique_ptr<QueryTaskStats> QueryTask::collectStats() {
  const auto stats = cursor_->task()->taskStats();
  return std::make_unique<QueryTaskStats>(stats);
}

ExportIterator::State QueryTask::next(bool wait) {
  while (true) {
    // Asks the cursor again only once the future is fulfilled, because the
    // parallel cursor must not be asked before.
    while (future_.valid() && !future_.isReady()) {
      // Throws the error of a task that another thread terminated, because
      // its future may then stay unfulfilled.
      if (const auto error = cursor_->task()->error()) {
        std::rethrow_exception(error);
      }
      if (!wait) {
        return State::BLOCKED;
      }
      future_.wait(std::chrono::seconds(1));
    }
    ContinueFuture future = ContinueFuture::makeEmpty();
    if (cursor_->moveNext(&future)) {
      pending_ = cursor_->current();
      return State::AVAILABLE;
    }
    if (!future.valid()) {
      // Waits for the drivers to close, because the parallel cursor ends once
      // they have produced their output, and a driver adds its stats to the
      // task only when it closes. A serial task's drivers are closed already.
      cursor_->task()->allDriversClosedFuture().wait();
      return State::FINISHED;
    }
    future_ = std::move(future).via(&folly::InlineExecutor::instance());
  }
}

void QueryTask::saveDrivers() {
  // Doing this will prevent the planned operators in drivers from being
  // destroyed together with the drivers themselves in the last call to
  // Task::next (see
  // https://github.com/facebookincubator/velox/blob/4adec182144e23d7c7d6422e0090d5b59eb32b86/velox/exec/Driver.cpp#L727C13-L727C18),
  // so if a lazy vector is not loaded while the scan is drained, a meaningful
  // error
  // (https://github.com/facebookincubator/velox/blob/7af0fce2c27424fbdec1974d96bb1a6d1296419d/velox/dwio/common/ColumnLoader.cpp#L32-L35)
  // can be thrown when the vector is being loaded rather than just crashing
  // the process with "pure virtual function call" or so. A serial task creates
  // its drivers when it is created, so they all exist here.
  cursor_->task()->testingVisitDrivers([&](exec::Driver* driver) -> void {
    drivers_.push_back(driver->shared_from_this());
  });
}

QueryExecutor::QueryExecutor(
    MemoryManager* memoryManager,
    std::shared_ptr<const Query> query)
    : memoryManager_(memoryManager), query_(query) {}

std::unique_ptr<QueryTask> QueryExecutor::execute() const {
  return std::make_unique<QueryTask>(memoryManager_, query_);
}
} // namespace velox4j
