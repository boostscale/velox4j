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


#include "velox4j/cte/CteBridge.h"

#include <velox/exec/MemoryReclaimer.h>

namespace velox4j {

using namespace facebook::velox;

// Spills the bridge when Velox reclaims memory from its pool.
class CteBridge::Reclaimer : public exec::MemoryReclaimer {
 public:
  explicit Reclaimer(CteBridge* bridge)
      : exec::MemoryReclaimer(0), bridge_(bridge) {}

  bool reclaimableBytes(
      const memory::MemoryPool& /* pool */,
      uint64_t& reclaimableBytes) const override {
    reclaimableBytes = bridge_->inMemoryBytes_;
    return true;
  }

  // Returns what the whole task has freed, because the batches are in the pools
  // of the operators that made them. Otherwise Velox would see nothing freed,
  // and spill other operators too.
  uint64_t reclaim(
      memory::MemoryPool* /* pool */,
      uint64_t targetBytes,
      uint64_t /* maxWaitMs */,
      Stats& stats) override {
    return memory::MemoryReclaimer::run(
        [&]() {
          const auto* taskPool = bridge_->task_->pool();
          const int64_t before = taskPool->reservedBytes();
          bridge_->spill(targetBytes);
          return std::max<int64_t>(0, before - taskPool->reservedBytes());
        },
        stats);
  }

 private:
  CteBridge* const bridge_;
};

CteBridge::CteBridge(const std::vector<core::PlanNodeId>& scanIds) {
  for (const auto& id : scanIds) {
    scans_[id];
  }
}

void CteBridge::enableSpill(
    exec::Task* task,
    memory::MemoryPool* nodePool,
    common::SpillConfig config) {
  std::lock_guard<std::mutex> l(mutex_);
  if (spillPool_ != nullptr || nodePool->reclaimer() == nullptr) {
    return;
  }
  // The callbacks of an operator's config use its driver, which may end before
  // the CTE is read.
  config.getSpillDirPathCb = [task]() -> std::string_view {
    return task->getOrCreateSpillDirectory();
  };
  config.updateAndCheckSpillLimitCb = [task](uint64_t bytes) {
    task->queryCtx()->updateSpilledBytesAndCheckLimit(bytes);
  };
  task_ = task;
  spillConfig_ = std::move(config);
  spillPool_ = nodePool->addLeafChild(
      fmt::format("{}.cte", nodePool->name()),
      true,
      std::make_unique<Reclaimer>(this));
}

void CteBridge::append(RowVectorPtr batch) {
  // Not retainedSize(), because the batches of an exchange are slices of one
  // vector, and each would count all of it.
  const uint64_t bytes = batch->estimateFlatSize();
  std::lock_guard<std::mutex> l(mutex_);
  VELOX_CHECK(!complete_);
  if (segments_.empty() || segments_.back().bytes() >= kSegmentBytes ||
      !segments_.back().inMemory()) {
    segments_.emplace_back();
  }
  segments_.back().append(std::move(batch), bytes);
  inMemoryBytes_ += bytes;
}

void CteBridge::complete() {
  std::vector<ContinuePromise> promises;
  {
    std::lock_guard<std::mutex> l(mutex_);
    VELOX_CHECK(!complete_);
    complete_ = true;
    promises = std::move(promises_);
  }
  notify(std::move(promises));
}

bool CteBridge::isComplete(ContinueFuture* future) {
  std::lock_guard<std::mutex> l(mutex_);
  VELOX_CHECK(!cancelled_, "The CTE's definition was cancelled");
  if (complete_) {
    return true;
  }
  promises_.emplace_back("CteBridge::isComplete");
  *future = promises_.back().getSemiFuture();
  return false;
}

std::unique_ptr<CteSegmentReader> CteBridge::nextSegment(
    const core::PlanNodeId& scanId,
    memory::MemoryPool* pool,
    exec::SpillStats* stats) {
  std::lock_guard<std::mutex> l(mutex_);
  VELOX_CHECK(complete_);
  auto& next = scan(scanId).nextSegment;
  if (next == numFreed_ + segments_.size()) {
    return nullptr;
  }
  auto reader = segments_[next++ - numFreed_].newReader(pool, stats);
  freeTaken();
  return reader;
}

void CteBridge::close(const core::PlanNodeId& scanId, int32_t numDrivers) {
  std::lock_guard<std::mutex> l(mutex_);
  if (++scan(scanId).numClosedDrivers == numDrivers) {
    scans_.erase(scanId);
    freeTaken();
  }
}

exec::SpillStats CteBridge::takeSpillStats() {
  std::lock_guard<std::mutex> l(mutex_);
  exec::SpillStats stats = spillStats_;
  spillStats_.reset();
  return stats;
}

void CteBridge::spill(uint64_t targetBytes) {
  std::lock_guard<std::mutex> l(mutex_);
  uint64_t spilledBytes{0};
  for (auto it = segments_.rbegin(); it != segments_.rend(); ++it) {
    if (targetBytes != 0 && spilledBytes >= targetBytes) {
      return;
    }
    if (!it->inMemory()) {
      continue;
    }
    const auto pathPrefix = fmt::format(
        "{}/{}-cte-{}",
        spillConfig_->getSpillDirPathCb(),
        spillConfig_->fileNamePrefix,
        numSpilledSegments_++);
    it->spill(*spillConfig_, pathPrefix, spillPool_.get(), &spillStats_);
    spilledBytes += it->bytes();
    inMemoryBytes_ -= it->bytes();
  }
}

CteBridge::Scan& CteBridge::scan(const core::PlanNodeId& scanId) {
  auto it = scans_.find(scanId);
  VELOX_CHECK(it != scans_.end(), "{} does not read this CTE", scanId);
  return it->second;
}

void CteBridge::freeTaken() {
  size_t end = numFreed_ + segments_.size();
  for (const auto& [id, scan] : scans_) {
    end = std::min(end, scan.nextSegment);
  }
  for (; numFreed_ < end; ++numFreed_) {
    if (segments_.front().inMemory()) {
      inMemoryBytes_ -= segments_.front().bytes();
    }
    segments_.pop_front();
  }
}
} // namespace velox4j
