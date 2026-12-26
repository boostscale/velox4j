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

#pragma once

#include <velox/exec/Cursor.h>
#include <velox/exec/Driver.h>
#include <velox/exec/TaskStats.h>

#include "velox4j/iterator/ExportIterator.h"
#include "velox4j/memory/MemoryManager.h"
#include "velox4j/query/DrainingExecutor.h"
#include "velox4j/query/ConcurrencyLimitingExecutor.h"
#include "velox4j/query/Query.h"

namespace velox4j {

/// QueryTaskStats is a JSON-able object that wraps the task stats
/// fetched from a Velox task.
class QueryTaskStats {
 public:
  QueryTaskStats(const facebook::velox::exec::TaskStats& taskStats);

  folly::dynamic toJson() const;

 private:
  facebook::velox::exec::TaskStats taskStats_;
};

/// An ExportIterator implementation that is backed by a Velox task cursor
/// (exec::TaskCursor), which runs the query's plan in the execution mode that
/// the query's velox4j.query.* config entries choose (see
/// src/main/knobs/query.knobs.toml): SERIAL on the thread that calls advance()
/// and wait(), or PARALLEL on drivers in a thread pool of the task's own.
class QueryTask : public ExportIterator {
 public:
  QueryTask(MemoryManager* memoryManager, std::shared_ptr<const Query> query);

  ~QueryTask() override;

  State advance() override;

  void wait() override;

  facebook::velox::RowVectorPtr get() override;

  void addSplit(
      const facebook::velox::core::PlanNodeId& planNodeId,
      int32_t groupId,
      std::shared_ptr<facebook::velox::connector::ConnectorSplit>
          connectorSplit);

  void noMoreSplits(const facebook::velox::core::PlanNodeId& planNodeId);

  std::unique_ptr<QueryTaskStats> collectStats();

 private:
  // Asks the cursor for the next batch. If `wait`, keeps waiting while the
  // task is blocked, so the result is never BLOCKED.
  State next(bool wait);

  void saveDrivers();

  MemoryManager* const memoryManager_;
  const std::shared_ptr<const Query> query_;
  // Limits the threads of the driver pool that the task's work uses at once, and
  // is null without velox4j.query.maxThreads. Declared before executor_, so it
  // outlives executor_'s wait for the work it holds.
  std::unique_ptr<ConcurrencyLimitingExecutor> limitingExecutor_;
  // Runs the task's work in PARALLEL mode, and is null in SERIAL mode. Declared
  // before cursor_, so it waits for the task's work after the cursor is gone.
  std::unique_ptr<DrainingExecutor> executor_;
  // Preloads splits and prefetches file data for the task's Hive connectors,
  // and is null if Velox4J has no IO threads. Declared before cursor_, so it
  // waits for the task's reads after the cursor is gone.
  std::unique_ptr<DrainingExecutor> ioExecutor_;
  // Spills the task's operators in parallel, and is null if Velox4J has no
  // spill threads. Declared before cursor_, so it waits for the task's spills
  // after the cursor is gone.
  std::unique_ptr<DrainingExecutor> spillExecutor_;
  std::unique_ptr<facebook::velox::exec::TaskCursor> cursor_;
  std::vector<std::shared_ptr<facebook::velox::exec::Driver>> drivers_{};
  // Valid after the cursor reports that the task is blocked: fulfilled when it
  // may make progress again. A folly::Future rather than a ContinueFuture,
  // because only a Future can be waited for with a timeout more than once.
  folly::Future<folly::Unit> future_{folly::Future<folly::Unit>::makeEmpty()};
  // The state wait() found, which the next advance() returns.
  bool hasPendingState_{false};
  State pendingState_{State::BLOCKED};
  facebook::velox::RowVectorPtr pending_{nullptr};
};

class QueryExecutor {
 public:
  QueryExecutor(
      MemoryManager* memoryManager,
      std::shared_ptr<const Query> query);

  // Executes the query. A QueryTask will be returned.
  std::unique_ptr<QueryTask> execute() const;

 private:
  MemoryManager* const memoryManager_;
  const std::shared_ptr<const Query> query_;
};

} // namespace velox4j
