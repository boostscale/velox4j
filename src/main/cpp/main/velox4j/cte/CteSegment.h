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

#include <velox/common/base/SpillConfig.h>
#include <velox/exec/SpillFile.h>
#include <variant>

namespace velox4j {

/// Reads the batches of one CteSegment, wherever they are.
class CteSegmentReader {
 public:
  virtual ~CteSegmentReader() = default;

  /// Returns the next batch, or nullptr after the last.
  virtual facebook::velox::RowVectorPtr next() = 0;
};

/// Some consecutive batches of a CTE, in memory, or on disk once spilled.
class CteSegment {
 public:
  /// Adds 'batch' of 'bytes' bytes. The segment must be in memory.
  void append(facebook::velox::RowVectorPtr batch, uint64_t bytes);

  bool inMemory() const {
    return std::holds_alternative<InMemory>(batches_);
  }

  /// The bytes of the batches in memory, also after a spill.
  uint64_t bytes() const {
    return bytes_;
  }

  /// Returns a reader of all the batches, which stays valid when the segment is
  /// spilled or destroyed. It allocates from 'pool' and records reads from disk
  /// in 'stats'.
  std::unique_ptr<CteSegmentReader> newReader(
      facebook::velox::memory::MemoryPool* pool,
      facebook::velox::exec::SpillStats* stats) const;

  /// Moves the batches from memory to files at 'pathPrefix', which are deleted
  /// with the segment and its readers. Allocates from 'pool' and records the
  /// spill in 'stats'.
  void spill(
      const facebook::velox::common::SpillConfig& config,
      const std::string& pathPrefix,
      facebook::velox::memory::MemoryPool* pool,
      facebook::velox::exec::SpillStats* stats);

 private:
  class MemoryReader;
  class DiskReader;
  struct Files;

  using InMemory = std::vector<facebook::velox::RowVectorPtr>;
  using OnDisk = std::shared_ptr<const Files>;

  std::variant<InMemory, OnDisk> batches_;
  uint64_t bytes_{0};
};
} // namespace velox4j
