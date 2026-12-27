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

#include "velox4j/cte/Cte.h"

#include <deque>
#include <optional>

#include <folly/container/F14Map.h>
#include <velox/exec/Driver.h>
#include <velox/exec/JoinBridge.h>
#include <velox/exec/Operator.h>
#include <velox/exec/SpillFile.h>
#include <velox/exec/Task.h>

namespace velox4j {

using namespace facebook::velox;

namespace {
// Calls 'visit' on each node of the tree under 'node', 'node' included.
void forEachNode(
    const core::PlanNodePtr& node,
    const std::function<void(const core::PlanNode&)>& visit) {
  visit(*node);
  for (const auto& source : node->sources()) {
    forEachNode(source, visit);
  }
}

// Holds the rows of a CTE's definition, from the writers until every reader
// has taken them. The rows are in parts: a batch in memory, or, once spilled,
// the files of about kSpilledPartBytes of consecutive batches. The drivers of a
// reader each take one part at a time, so they share the batches, and one
// driver reads each spill file. A part is freed once every reader has taken it
// or closed.
//
// It extends JoinBridge, though no join is involved, because that is the only
// state a plugin can share between a task's pipelines: the task creates one per
// CteNode with CteTranslator::toJoinBridge(), operators look it up with
// Task::getCustomJoinBridge(), and the task cancels it when it ends, which
// wakes the readers that wait in isComplete().
//
// No code under 'mutex_' allocates Velox memory, except spill(). Otherwise an
// allocation short of memory would reclaim on the same thread, and the reclaim
// would call spill(), which would wait for 'mutex_' forever. spill() runs in a
// reclaim, while the task is paused, so no other thread holds 'mutex_'.
class CteBridge : public exec::JoinBridge {
 public:
  // A part of the rows: a batch in memory, or the files of spilled batches.
  struct Part {
    RowVectorPtr batch;
    // The bytes of 'batch'.
    uint64_t bytes{0};
    exec::SpillFiles files;
  };

  // 'readerIds' are the ids of the CteScanNodes of this CTE.
  explicit CteBridge(const std::vector<core::PlanNodeId>& readerIds) {
    for (const auto& id : readerIds) {
      readers_[id];
    }
  }

  void append(RowVectorPtr batch) {
    // Not retainedSize(), because the batches of an exchange are slices of one
    // vector, and each would count all of it.
    const uint64_t bytes = batch->estimateFlatSize();
    std::lock_guard<std::mutex> l(mutex_);
    VELOX_CHECK(!complete_);
    parts_.push_back(Part{std::move(batch), bytes, {}});
    inMemoryBytes_ += bytes;
  }

  // Marks the rows complete and resumes the readers that wait for them.
  void complete() {
    std::vector<ContinuePromise> promises;
    {
      std::lock_guard<std::mutex> l(mutex_);
      VELOX_CHECK(!complete_);
      complete_ = true;
      promises = std::move(promises_);
    }
    notify(std::move(promises));
  }

  // Returns true if the rows are complete. Otherwise returns false and sets
  // 'future', which completes with them.
  bool isComplete(ContinueFuture* future) {
    std::lock_guard<std::mutex> l(mutex_);
    VELOX_CHECK(!cancelled_, "The CTE's definition was cancelled");
    if (complete_) {
      return true;
    }
    promises_.emplace_back("CteBridge::isComplete");
    *future = promises_.back().getSemiFuture();
    return false;
  }

  // Returns the next part for the drivers of reader 'readerId', or std::nullopt
  // after the last. Each part goes to one driver of each reader.
  std::optional<Part> take(const core::PlanNodeId& readerId) {
    std::lock_guard<std::mutex> l(mutex_);
    VELOX_CHECK(complete_);
    auto& reader = this->reader(readerId);
    if (reader.position == numFreed_ + parts_.size()) {
      return std::nullopt;
    }
    auto part = parts_[reader.position++ - numFreed_];
    freeTaken();
    return part;
  }

  // Closes reader 'readerId' when the last of its 'numDrivers' drivers closes,
  // so that the parts it has not taken can be freed.
  void close(const core::PlanNodeId& readerId, int32_t numDrivers) {
    std::lock_guard<std::mutex> l(mutex_);
    if (++reader(readerId).numClosedDrivers == numDrivers) {
      readers_.erase(readerId);
      freeTaken();
    }
  }

  // Returns the bytes of the batches in memory.
  uint64_t inMemoryBytes() const {
    return inMemoryBytes_;
  }

  // Writes the batches in memory to spill files under 'config', and frees them.
  // Allocates from 'pool' and records the spill in 'stats'. Must run in a
  // reclaim.
  //
  // A spilled part ends where a reader's next part starts, so that no reader
  // has taken only some of its batches:
  //
  //   parts          b0 b1 b2 b3 b4        reader 1 is at b1, reader 2 at b3
  //   after spill    [b0] [b1 b2] [b3 b4]  reader 1 is at 1, reader 2 at 2
  void spill(
      const common::SpillConfig& config,
      memory::MemoryPool* pool,
      exec::SpillStats* stats) {
    std::lock_guard<std::mutex> l(mutex_);
    std::deque<Part> spilled;
    folly::F14FastMap<core::PlanNodeId, size_t> positions;
    std::unique_ptr<exec::SpillWriter> writer;
    uint64_t writerBytes{0};
    const auto finishPart = [&]() {
      if (writer != nullptr) {
        spilled.push_back(Part{nullptr, 0, writer->finish()});
        writer = nullptr;
        writerBytes = 0;
      }
    };
    for (size_t i = 0; i <= parts_.size(); ++i) {
      for (const auto& [id, reader] : readers_) {
        if (reader.position == numFreed_ + i) {
          finishPart();
          positions[id] = spilled.size();
        }
      }
      if (i == parts_.size() || parts_[i].batch == nullptr) {
        finishPart();
        if (i < parts_.size()) {
          spilled.push_back(parts_[i]);
        }
        continue;
      }
      const auto& batch = parts_[i].batch;
      if (writer == nullptr) {
        writer = std::make_unique<exec::SpillWriter>(
            asRowType(batch->type()),
            std::vector<exec::SpillSortKey>{},
            config.compressionKind,
            fmt::format(
                "{}/{}-cte-{}",
                config.getSpillDirPathCb(),
                config.fileNamePrefix,
                numSpilledParts_++),
            config.maxFileSize,
            config.writeBufferSize,
            config.fileCreateConfig,
            config.updateAndCheckSpillLimitCb,
            pool,
            stats);
      }
      IndexRange range{0, batch->size()};
      writer->write(batch, folly::Range<IndexRange*>(&range, 1));
      writerBytes += parts_[i].bytes;
      if (writerBytes >= kSpilledPartBytes) {
        finishPart();
      }
    }
    // Only now, so that the bridge stays as it was if a write fails.
    parts_ = std::move(spilled);
    numFreed_ = 0;
    for (auto& [id, reader] : readers_) {
      reader.position = positions.at(id);
    }
    stats->spilledInputBytes += inMemoryBytes_;
    inMemoryBytes_ = 0;
  }

 private:
  static constexpr uint64_t kSpilledPartBytes{64 << 20};

  struct Reader {
    // The index of the next part this reader takes, counting freed ones.
    size_t position{0};
    int32_t numClosedDrivers{0};
  };

  Reader& reader(const core::PlanNodeId& readerId) {
    auto it = readers_.find(readerId);
    VELOX_CHECK(it != readers_.end(), "{} does not read this CTE", readerId);
    return it->second;
  }

  // Frees the parts that every reader has taken.
  void freeTaken() {
    size_t end = numFreed_ + parts_.size();
    for (const auto& [id, reader] : readers_) {
      end = std::min(end, reader.position);
    }
    for (; numFreed_ < end; ++numFreed_) {
      inMemoryBytes_ -= parts_.front().bytes;
      parts_.pop_front();
    }
  }

  std::deque<Part> parts_;
  // The number of parts freed from the front of 'parts_'.
  size_t numFreed_{0};
  std::atomic<uint64_t> inMemoryBytes_{0};
  size_t numSpilledParts_{0};
  bool complete_{false};
  // The readers that have not closed.
  folly::F14FastMap<core::PlanNodeId, Reader> readers_;
};

std::shared_ptr<CteBridge> cteBridge(
    exec::OperatorCtx& ctx,
    const core::PlanNodeId& cteId) {
  auto bridge = std::dynamic_pointer_cast<CteBridge>(
      ctx.task()->getCustomJoinBridge(ctx.driverCtx()->splitGroupId, cteId));
  VELOX_CHECK_NOT_NULL(bridge, "Plan node {} is not a CteNode", cteId);
  return bridge;
}

// Returns the rows of a CteNode's body unchanged.
class CteBody : public exec::Operator {
 public:
  CteBody(
      int32_t operatorId,
      exec::DriverCtx* driverCtx,
      const std::shared_ptr<const CteNode>& node)
      : Operator(driverCtx, node->outputType(), operatorId, node->id(), "Cte") {
  }

  bool needsInput() const override {
    return !noMoreInput_ && input_ == nullptr;
  }

  void addInput(RowVectorPtr input) override {
    input_ = std::move(input);
  }

  RowVectorPtr getOutput() override {
    return std::move(input_);
  }

  exec::BlockingReason isBlocked(ContinueFuture* /* future */) override {
    return exec::BlockingReason::kNotBlocked;
  }

  bool isFinished() override {
    return noMoreInput_ && input_ == nullptr;
  }
};

// Ends the pipeline of a CteNode's definition: stores its rows in the bridge,
// and the last of its drivers to end marks them complete.
class CteWrite : public exec::Operator {
 public:
  CteWrite(
      int32_t operatorId,
      exec::DriverCtx* driverCtx,
      const std::shared_ptr<const CteNode>& node)
      : Operator(driverCtx, nullptr, operatorId, node->id(), "CteWrite") {}

  void initialize() override {
    Operator::initialize();
    bridge_ = cteBridge(*operatorCtx_, planNodeId());
  }

  bool needsInput() const override {
    return !noMoreInput_;
  }

  void addInput(RowVectorPtr input) override {
    // Loads lazy columns, so that the readers don't load them from the
    // definition's scan after it has ended. Loading allocates, so it must not
    // run under the bridge's lock.
    input->loadedVector();
    bridge_->append(std::move(input));
  }

  RowVectorPtr getOutput() override {
    return nullptr;
  }

  void noMoreInput() override {
    Operator::noMoreInput();
    std::vector<ContinuePromise> promises;
    std::vector<std::shared_ptr<exec::Operator>> peers;
    if (!operatorCtx_->allPeersArrived(&future_, promises, peers)) {
      return;
    }
    peers.clear();
    for (auto& promise : promises) {
      promise.setValue();
    }
    bridge_->complete();
  }

  exec::BlockingReason isBlocked(ContinueFuture* future) override {
    if (!future_.valid()) {
      return exec::BlockingReason::kNotBlocked;
    }
    *future = std::move(future_);
    return exec::BlockingReason::kWaitForJoinBuild;
  }

  bool isFinished() override {
    return noMoreInput_ && !future_.valid();
  }

 private:
  std::shared_ptr<CteBridge> bridge_;
  ContinueFuture future_{ContinueFuture::makeEmpty()};
};

// Returns the rows of a CTE once they are complete. The drivers of one
// CteScanNode return each row once between them. If spilling is enabled, a
// reclaim spills the rows that are in the bridge's memory.
class CteScan : public exec::SourceOperator {
 public:
  CteScan(
      int32_t operatorId,
      exec::DriverCtx* driverCtx,
      const std::shared_ptr<const CteScanNode>& node)
      : SourceOperator(
            driverCtx,
            node->outputType(),
            operatorId,
            node->id(),
            "CteScan",
            driverCtx->makeSpillConfig(operatorId, "CteScan")),
        cteId_(node->cteId()) {}

  void initialize() override {
    Operator::initialize();
    bridge_ = cteBridge(*operatorCtx_, cteId_);
  }

  exec::BlockingReason isBlocked(ContinueFuture* future) override {
    if (!complete_) {
      if (!bridge_->isComplete(future)) {
        return exec::BlockingReason::kWaitForJoinBuild;
      }
      complete_ = true;
    }
    return exec::BlockingReason::kNotBlocked;
  }

  RowVectorPtr getOutput() override {
    VELOX_CHECK(complete_);
    while (true) {
      if (file_ != nullptr) {
        RowVectorPtr batch;
        if (file_->nextBatch(batch)) {
          return withOutputType(batch);
        }
        file_ = nullptr;
      } else if (nextFile_ < files_.size()) {
        VELOX_CHECK(canSpill());
        file_ = exec::SpillReadFile::create(
            files_[nextFile_++],
            spillConfig()->readBufferSize,
            pool(),
            nullptr,
            spillStats_.get());
      } else if (auto part = bridge_->take(planNodeId())) {
        if (part->batch != nullptr) {
          return withOutputType(part->batch);
        }
        files_ = std::move(part->files);
        nextFile_ = 0;
      } else {
        finished_ = true;
        return nullptr;
      }
    }
  }

  bool isFinished() override {
    return finished_;
  }

  bool reclaimableBytes(uint64_t& reclaimableBytes) const override {
    reclaimableBytes =
        canReclaim() && bridge_ != nullptr ? bridge_->inMemoryBytes() : 0;
    return canReclaim();
  }

  void reclaim(
      uint64_t /* targetBytes */,
      memory::MemoryReclaimer::Stats& /* stats */) override {
    VELOX_CHECK(canReclaim());
    VELOX_CHECK_NOT_NULL(bridge_);
    bridge_->spill(*spillConfig(), pool(), spillStats_.get());
  }

  void close() override {
    if (bridge_ != nullptr) {
      bridge_->close(
          planNodeId(),
          operatorCtx_->task()->numDrivers(operatorCtx_->driver()));
      bridge_ = nullptr;
    }
    file_ = nullptr;
    SourceOperator::close();
  }

 private:
  // The same rows, under this reader's column names.
  RowVectorPtr withOutputType(const RowVectorPtr& batch) {
    return std::make_shared<RowVector>(
        pool(), outputType_, batch->nulls(), batch->size(), batch->children());
  }

  const core::PlanNodeId cteId_;
  std::shared_ptr<CteBridge> bridge_;
  bool complete_{false};
  bool finished_{false};
  // The files of the spilled part this driver reads, and the next to open.
  exec::SpillFiles files_;
  size_t nextFile_{0};
  std::unique_ptr<exec::SpillReadFile> file_;
};

// Turns CteNode and CteScanNode into operators, with one CteBridge per CteNode,
// which CteWrite writes and the CteScans read:
//
//   plan                      pipelines
//   -- Project                0: CteScan -> HashProbe -> CteBody -> Project
//      -- Cte[c]              1: CteScan -> HashBuild
//         -- HashJoin         2: TableScan -> CteWrite
//            -- CteScan[c]
//            -- CteScan[c]
//         -- TableScan
class CteTranslator : public exec::Operator::PlanNodeTranslator {
 public:
  using PlanNodeTranslator::toOperator;

  std::unique_ptr<exec::Operator> toOperator(
      exec::DriverCtx* ctx,
      int32_t id,
      const core::PlanNodePtr& node) override {
    if (auto cte = std::dynamic_pointer_cast<const CteNode>(node)) {
      return std::make_unique<CteBody>(id, ctx, cte);
    }
    if (auto scan = std::dynamic_pointer_cast<const CteScanNode>(node)) {
      return std::make_unique<CteScan>(id, ctx, scan);
    }
    return nullptr;
  }

  std::unique_ptr<exec::JoinBridge> toJoinBridge(
      const core::PlanNodePtr& node) override {
    if (auto cte = std::dynamic_pointer_cast<const CteNode>(node)) {
      std::vector<core::PlanNodeId> readerIds;
      forEachNode(cte->sources()[0], [&](const core::PlanNode& source) {
        if (auto scan = dynamic_cast<const CteScanNode*>(&source);
            scan != nullptr && scan->cteId() == cte->id()) {
          readerIds.push_back(scan->id());
        }
      });
      return std::make_unique<CteBridge>(readerIds);
    }
    return nullptr;
  }

  exec::OperatorSupplier toOperatorSupplier(
      const core::PlanNodePtr& node) override {
    if (auto cte = std::dynamic_pointer_cast<const CteNode>(node)) {
      return [cte](int32_t operatorId, exec::DriverCtx* ctx) {
        return std::make_unique<CteWrite>(operatorId, ctx, cte);
      };
    }
    return nullptr;
  }
};
} // namespace

CteNode::CteNode(
    const core::PlanNodeId& id,
    core::PlanNodePtr body,
    core::PlanNodePtr definition)
    : PlanNode(id), sources_{std::move(body), std::move(definition)} {
  const auto& definitionType = sources_[1]->outputType();
  forEachNode(sources_[0], [&](const core::PlanNode& node) {
    if (auto scan = dynamic_cast<const CteScanNode*>(&node);
        scan != nullptr && scan->cteId() == id) {
      VELOX_USER_CHECK(
          scan->outputType()->equivalent(*definitionType),
          "CteScanNode {} has types {}, but the definition of CTE {} has {}",
          scan->id(),
          scan->outputType()->toString(),
          id,
          definitionType->toString());
    }
  });
  forEachNode(sources_[1], [&](const core::PlanNode& node) {
    if (auto scan = dynamic_cast<const CteScanNode*>(&node)) {
      VELOX_USER_CHECK_NE(
          scan->cteId(), id, "The definition of CTE {} reads itself", id);
    }
  });
}

core::PlanNodePtr CteNode::create(const folly::dynamic& obj, void* context) {
  auto sources = ISerializable::deserialize<std::vector<core::PlanNode>>(
      obj["sources"], context);
  VELOX_USER_CHECK_EQ(sources.size(), 2, "CteNode has a body and a definition");
  return std::make_shared<CteNode>(
      obj["id"].asString(), std::move(sources[0]), std::move(sources[1]));
}

void CteNode::registerSerDe() {
  DeserializationWithContextRegistryForSharedPtr().Register(
      "CteNode", CteNode::create);
}

CteScanNode::CteScanNode(
    const core::PlanNodeId& id,
    core::PlanNodeId cteId,
    RowTypePtr outputType)
    : PlanNode(id),
      cteId_(std::move(cteId)),
      outputType_(std::move(outputType)) {}

folly::dynamic CteScanNode::serialize() const {
  auto obj = PlanNode::serialize();
  obj["cteId"] = cteId_;
  obj["outputType"] = outputType_->serialize();
  return obj;
}

core::PlanNodePtr CteScanNode::create(
    const folly::dynamic& obj,
    void* /* context */) {
  return std::make_shared<CteScanNode>(
      obj["id"].asString(),
      obj["cteId"].asString(),
      asRowType(ISerializable::deserialize<Type>(obj["outputType"])));
}

void CteScanNode::registerSerDe() {
  DeserializationWithContextRegistryForSharedPtr().Register(
      "CteScanNode", CteScanNode::create);
}

void registerCteOperators() {
  exec::Operator::registerOperator(std::make_unique<CteTranslator>());
}
} // namespace velox4j
