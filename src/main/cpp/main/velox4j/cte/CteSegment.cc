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


#include "velox4j/cte/CteSegment.h"

#include <velox/common/file/FileSystems.h>

namespace velox4j {

using namespace facebook::velox;

// Deletes the files when destroyed.
struct CteSegment::Files {
  const exec::SpillFiles files;
  const uint64_t readBufferSize;

  ~Files() {
    for (const auto& file : files) {
      try {
        filesystems::getFileSystem(file.path, nullptr)->remove(file.path);
      } catch (const std::exception& e) {
        // The task deletes its whole spill directory when it ends.
        LOG(WARNING) << "Failed to delete spill file " << file.path << ": "
                     << e.what();
      }
    }
  }
};

class CteSegment::MemoryReader : public CteSegmentReader {
 public:
  explicit MemoryReader(InMemory batches) : batches_(std::move(batches)) {}

  RowVectorPtr next() override {
    return next_ == batches_.size() ? nullptr : std::move(batches_[next_++]);
  }

 private:
  InMemory batches_;
  size_t next_{0};
};

class CteSegment::DiskReader : public CteSegmentReader {
 public:
  DiskReader(OnDisk files, memory::MemoryPool* pool, exec::SpillStats* stats)
      : files_(std::move(files)), pool_(pool), stats_(stats) {}

  RowVectorPtr next() override {
    RowVectorPtr batch;
    while (file_ == nullptr || !file_->nextBatch(batch)) {
      if (nextFile_ == files_->files.size()) {
        return nullptr;
      }
      file_ = exec::SpillReadFile::create(
          files_->files[nextFile_++],
          files_->readBufferSize,
          pool_,
          nullptr,
          stats_);
    }
    return batch;
  }

 private:
  const OnDisk files_;
  memory::MemoryPool* const pool_;
  exec::SpillStats* const stats_;
  size_t nextFile_{0};
  std::unique_ptr<exec::SpillReadFile> file_;
};

void CteSegment::append(RowVectorPtr batch, uint64_t bytes) {
  std::get<InMemory>(batches_).push_back(std::move(batch));
  bytes_ += bytes;
}

std::unique_ptr<CteSegmentReader> CteSegment::newReader(
    memory::MemoryPool* pool,
    exec::SpillStats* stats) const {
  if (inMemory()) {
    return std::make_unique<MemoryReader>(std::get<InMemory>(batches_));
  }
  return std::make_unique<DiskReader>(std::get<OnDisk>(batches_), pool, stats);
}

void CteSegment::spill(
    const common::SpillConfig& config,
    const std::string& pathPrefix,
    memory::MemoryPool* pool,
    exec::SpillStats* stats) {
  const auto& batches = std::get<InMemory>(batches_);
  exec::SpillWriter writer(
      asRowType(batches[0]->type()),
      {},
      config.compressionKind,
      pathPrefix,
      config.maxFileSize,
      config.writeBufferSize,
      config.fileCreateConfig,
      config.updateAndCheckSpillLimitCb,
      pool,
      stats);
  for (const auto& batch : batches) {
    IndexRange range{0, batch->size()};
    writer.write(batch, folly::Range<IndexRange*>(&range, 1));
  }
  batches_ = OnDisk(new Files{writer.finish(), config.readBufferSize});
  stats->spilledInputBytes += bytes_;
}
} // namespace velox4j
