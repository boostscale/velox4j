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

#include <folly/container/F14Map.h>
#include <velox/exec/JoinBridge.h>
#include <velox/exec/Task.h>
#include <atomic>
#include <deque>
#include <optional>
#include "velox4j/cte/CteSegment.h"

namespace velox4j {

/// Holds the rows of a CTE's definition, from its writers until every CteScan
/// of the plan has read them. The rows are in segments of about kSegmentBytes.
/// The drivers of a scan each take one segment at a time, so that they read
/// each row once between them. A segment is freed once every scan has taken it.
///
/// When memory runs short, the last segments go to disk first, because they are
/// read last:
///
///   [memory] [memory] [memory] [memory]
///   [memory] [memory] [disk]   [disk]      after a spill
///
/// It extends JoinBridge, though no join is involved, because that is the only
/// state a plugin can share between a task's pipelines: the task creates one
/// per CteNode, operators look it up with Task::getCustomJoinBridge(), and the
/// task cancels it when it ends, which wakes the scans that wait in
/// isComplete().
class CteBridge : public facebook::velox::exec::JoinBridge {
 public:
  /// 'scanIds' are the ids of the CteScanNodes of this CTE.
  explicit CteBridge(
      const std::vector<facebook::velox::core::PlanNodeId>& scanIds);

  /// Lets Velox spill the rows of this CTE of 'task', whose node has the pool
  /// 'nodePool', under 'config'. Does nothing after the first call.
  void enableSpill(
      facebook::velox::exec::Task* task,
      facebook::velox::memory::MemoryPool* nodePool,
      facebook::velox::common::SpillConfig config);

  /// Adds 'batch', whose columns must be loaded.
  void append(facebook::velox::RowVectorPtr batch);

  /// Marks the rows complete and resumes the scans that wait for them.
  void complete();

  /// Returns true if the rows are complete. Otherwise returns false and sets
  /// 'future', which completes with them.
  bool isComplete(facebook::velox::ContinueFuture* future);

  /// Returns a reader of the next segment for one driver of the CteScanNode
  /// 'scanId', or nullptr after the last. None of the scan's other drivers gets
  /// that segment. For 'pool' and 'stats', see CteSegment::newReader().
  std::unique_ptr<CteSegmentReader> nextSegment(
      const facebook::velox::core::PlanNodeId& scanId,
      facebook::velox::memory::MemoryPool* pool,
      facebook::velox::exec::SpillStats* stats);

  /// Closes the CteScanNode 'scanId' when the last of its 'numDrivers' drivers
  /// closes, so that the segments it has not read can be freed.
  void close(
      const facebook::velox::core::PlanNodeId& scanId,
      int32_t numDrivers);

  /// Returns the statistics of the spills since the last call.
  facebook::velox::exec::SpillStats takeSpillStats();

 private:
  static constexpr uint64_t kSegmentBytes{8 << 20};

  class Reclaimer;

  struct Scan {
    // The index of the next segment, counting freed ones.
    size_t nextSegment{0};
    int32_t numClosedDrivers{0};
  };

  // Moves segments to disk, from the last, until their bytes reach
  // 'targetBytes', or all if it is 0. Must run in a reclaim.
  void spill(uint64_t targetBytes);

  Scan& scan(const facebook::velox::core::PlanNodeId& scanId);

  // Frees the segments that every scan has taken.
  void freeTaken();

  // No code under JoinBridge's 'mutex_' allocates Velox memory, except spill().
  // Otherwise an allocation short of memory would reclaim on the same thread,
  // and the reclaim would call spill(), which would wait for 'mutex_' forever.
  // spill() runs in a reclaim, while the task is paused, so no other thread
  // holds 'mutex_'.
  std::deque<CteSegment> segments_;
  // The number of segments freed from the front of 'segments_'.
  size_t numFreed_{0};
  std::atomic<uint64_t> inMemoryBytes_{0};
  bool complete_{false};
  // The CteScanNodes that have not closed.
  folly::F14FastMap<facebook::velox::core::PlanNodeId, Scan> scans_;

  facebook::velox::exec::Task* task_{nullptr};
  std::optional<facebook::velox::common::SpillConfig> spillConfig_;
  facebook::velox::exec::SpillStats spillStats_;
  size_t numSpilledSegments_{0};
  // For the buffers of spill(). Its reclaimer is how Velox asks for a spill.
  std::shared_ptr<facebook::velox::memory::MemoryPool> spillPool_;
};

} // namespace velox4j
