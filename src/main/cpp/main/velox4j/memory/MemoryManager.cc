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

#include "velox4j/memory/MemoryManager.h"
#include <chrono>
#include <thread>
#include "velox4j/init/Globals.h"

namespace velox4j {
using namespace facebook;

namespace {

// How long a driver waits before it asks the allocation listener for memory
// again.
constexpr std::chrono::milliseconds kGrowRetryInterval{100};

class ListenableArbitrator : public velox::memory::MemoryArbitrator {
 public:
  ListenableArbitrator(const Config& config, AllocationListener* listener)
      : MemoryArbitrator(config),
        listener_(listener),
        memoryPoolTransferCapacity_(
            globals().config.get(global_config::MEMORY_TRANSFER_CAPACITY)),
        memoryMaxWaitMs_(
            globals().config.get(global_config::MEMORY_MAX_WAIT_MS)),
        memoryMinReclaimBytes_(
            globals().config.get(global_config::MEMORY_MIN_RECLAIM_BYTES)) {}
  std::string kind() const override {
    return kind_;
  }

  void shutdown() override {}

  void addPool(
      const std::shared_ptr<velox::memory::MemoryPool>& pool) override {
    VELOX_CHECK_EQ(pool->capacity(), 0);

    std::unique_lock guard{mutex_};
    VELOX_CHECK_EQ(candidates_.count(pool.get()), 0);
    candidates_.emplace(pool.get(), pool->weak_from_this());
  }

  void removePool(velox::memory::MemoryPool* pool) override {
    VELOX_CHECK_EQ(pool->reservedBytes(), 0);
    shrinkCapacity(pool, pool->capacity());

    std::unique_lock guard{mutex_};
    const auto ret = candidates_.erase(pool);
    VELOX_CHECK_EQ(ret, 1);
  }

  void growCapacity(velox::memory::MemoryPool* pool, uint64_t targetBytes)
      override {
    // Set arbitration context to allow memory over-use during recursive
    // arbitration. See MemoryPoolImpl::maybeIncrementReservation.
    velox::memory::ScopedMemoryArbitrationContext ctx{};
    velox::memory::MemoryPool* candidate;
    {
      std::unique_lock guard{mutex_};
      VELOX_CHECK_EQ(
          candidates_.size(),
          1,
          "ListenableArbitrator should only be used within a single root pool");
      candidate = candidates_.begin()->first;
    }
    VELOX_CHECK(
        pool->root() == candidate, "Illegal state in ListenableArbitrator");

    growCapacityInternal(pool->root(), targetBytes);
  }

  uint64_t shrinkCapacity(
      uint64_t targetBytes,
      bool allowSpill,
      bool allowAbort) override {
    velox::memory::ScopedMemoryArbitrationContext ctx{};
    velox::memory::MemoryReclaimer::Stats status;
    velox::memory::MemoryPool* pool = nullptr;
    {
      std::unique_lock guard{mutex_};
      VELOX_CHECK_EQ(
          candidates_.size(),
          1,
          "ListenableArbitrator should only be used within a single root pool");
      pool = candidates_.begin()->first;
    }
    if (allowSpill) {
      // Spills at least memoryMinReclaimBytes_, because each spill pauses the
      // query, and a query short of memory asks for a few MB at a time.
      // 0 means all.
      const uint64_t reclaimBytes = targetBytes == 0
          ? 0
          : std::max<uint64_t>(targetBytes, memoryMinReclaimBytes_);
      pool->reclaim(
          reclaimBytes,
          memoryMaxWaitMs_,
          status); // ignore the output
    }
    return shrinkCapacityInternal(pool, 0);
  }

  uint64_t shrinkCapacity(velox::memory::MemoryPool* pool, uint64_t targetBytes)
      override {
    return shrinkCapacityInternal(pool, targetBytes);
  }

  Stats stats() const override {
    Stats stats; // no-op
    return stats;
  }

  std::string toString() const override {
    return fmt::format(
        "ARBITRATOR[{}] CAPACITY {} {}",
        kind_,
        velox::succinctBytes(capacity()),
        stats().toString());
  }

 private:
  void growCapacityInternal(velox::memory::MemoryPool* pool, uint64_t bytes) {
    // Since
    // https://github.com/facebookincubator/velox/pull/9557/files#diff-436e44b7374032f8f5d7eb45869602add6f955162daa2798d01cc82f8725724dL812-L820,
    // We should pass bytes as parameter "reservationBytes" when calling ::grow.
    auto freeByes = pool->freeBytes();
    if (freeByes > bytes) {
      if (growPool(pool, 0, bytes)) {
        return;
      }
    }
    auto reclaimedFreeBytes = shrinkPool(pool, 0);
    auto neededBytes = velox::bits::roundUp(
        bytes - reclaimedFreeBytes, memoryPoolTransferCapacity_);
    // The listener refuses when it can't free enough memory by spilling, such
    // as while another driver stores a batch, which a spill can't interrupt. So
    // asks again until the time limit, as Velox's own arbitrator waits for
    // memory. Meanwhile this driver is suspended, so the others can spill.
    const auto deadline = std::chrono::steady_clock::now() +
        std::chrono::milliseconds(memoryMaxWaitMs_);
    while (true) {
      try {
        listener_->allocationChanged(neededBytes);
        break;
      } catch (const std::exception&) {
        if (std::chrono::steady_clock::now() >= deadline) {
          // Gives back the free capacity taken from the pool above.
          listener_->allocationChanged(-reclaimedFreeBytes);
          throw;
        }
      }
      std::this_thread::sleep_for(kGrowRetryInterval);
    }
    auto ret = growPool(pool, reclaimedFreeBytes + neededBytes, bytes);
    VELOX_CHECK(
        ret,
        "{} failed to grow {} bytes, current state {}",
        pool->name(),
        velox::succinctBytes(bytes),
        pool->toString());
  }

  uint64_t shrinkCapacityInternal(
      velox::memory::MemoryPool* pool,
      uint64_t bytes) {
    uint64_t freeBytes = shrinkPool(pool, bytes);
    listener_->allocationChanged(-freeBytes);
    return freeBytes;
  }

  const uint64_t memoryPoolTransferCapacity_;
  const uint64_t memoryMaxWaitMs_;
  const uint64_t memoryMinReclaimBytes_;
  AllocationListener* listener_{nullptr};

  mutable std::mutex mutex_;
  inline static std::string kind_ = "VELOX4J";
  std::unordered_map<
      velox::memory::MemoryPool*,
      std::weak_ptr<velox::memory::MemoryPool>>
      candidates_;
};

class ArbitratorFactoryRegister {
 public:
  explicit ArbitratorFactoryRegister(AllocationListener* listener)
      : listener_(listener) {
    static std::atomic_uint32_t id{0UL};
    kind_ = "VELOX4J_ARBITRATOR_FACTORY_" + std::to_string(id++);
    velox::memory::MemoryArbitrator::registerFactory(
        kind_,
        [this](const velox::memory::MemoryArbitrator::Config& config)
            -> std::unique_ptr<velox::memory::MemoryArbitrator> {
          return std::make_unique<ListenableArbitrator>(config, listener_);
        });
  }

  virtual ~ArbitratorFactoryRegister() {
    velox::memory::MemoryArbitrator::unregisterFactory(kind_);
  }

  const std::string& getKind() const {
    return kind_;
  }

 private:
  std::string kind_;
  AllocationListener* listener_;
};
} // namespace

MemoryManager::MemoryManager(std::unique_ptr<AllocationListener> listener)
    : listener_(std::move(listener)) {
  ArbitratorFactoryRegister afr(listener_.get());
  velox::memory::MemoryManager::Options mmOptions;
  mmOptions.alignment = velox::memory::MemoryAllocator::kDefaultAlignment;
  mmOptions.trackDefaultUsage = true; // memory usage tracking
  mmOptions.checkUsageLeak = true; // leak check
  mmOptions.coreOnAllocationFailureEnabled = false;
  mmOptions.allocatorCapacity = velox::memory::kMaxMemory;
  mmOptions.arbitratorKind = afr.getKind();
  veloxMemoryManager_ =
      std::make_unique<velox::memory::MemoryManager>(mmOptions);
  veloxRootPool_ = veloxMemoryManager_->addRootPool(
      "root",
      velox::memory::kMaxMemory, // the 3rd capacity
      facebook::velox::memory::MemoryReclaimer::create());
}

namespace {
void logErrorOnLeak(const velox::memory::MemoryPool* pool, bool& leakFound) {
  if (pool->usedBytes() != 0) {
    LOG(ERROR)
        << "[Velox4J MemoryManager DTOR] "
        << "Memory leak found on Velox memory pool: " << pool->toString()
        << ". "
        << "Please make sure your code released all opened resources already.";
    leakFound = true;
  }
}
} // namespace

bool MemoryManager::tryDestruct() {
  bool leakFound{false};
  // Velox memory pools considered safe to destruct when no alive allocations.
  for (const auto& pair : veloxPoolRefs_) {
    const auto& veloxPool = pair.second;
    VELOX_CHECK_NOT_NULL(veloxPool);
    logErrorOnLeak(veloxPool.get(), leakFound);
  }
  logErrorOnLeak(veloxRootPool_.get(), leakFound);
  veloxPoolRefs_.clear();
  veloxRootPool_.reset();

  // Velox memory manager considered safe to destruct when no alive pools.
  if (veloxMemoryManager_) {
    if (veloxMemoryManager_->numPools() > 3) {
      LOG(ERROR) << "[Velox4J MemoryManager DTOR] " << "There are "
                 << veloxMemoryManager_->numPools()
                 << " outstanding Velox memory pools.";
      leakFound = true;
    }
    if (veloxMemoryManager_->numPools() < 3) {
      VELOX_FAIL(
          "Fatal: Velox memory manager should have at least 3 built-in pools");
    }
    int32_t spillPoolCount = 0;
    int32_t cachePoolCount = 0;
    int32_t tracePoolCount = 0;
    veloxMemoryManager_->deprecatedSysRootPool().visitChildren(
        [&](velox::memory::MemoryPool* child) -> bool {
          if (child == veloxMemoryManager_->spillPool()) {
            spillPoolCount++;
          }
          if (child == veloxMemoryManager_->cachePool()) {
            cachePoolCount++;
          }
          if (child == veloxMemoryManager_->tracePool()) {
            tracePoolCount++;
          }
          return true;
        });
    VELOX_CHECK(
        spillPoolCount == 1,
        "Illegal pool count state: spillPoolCount: {}",
        spillPoolCount);
    VELOX_CHECK(
        cachePoolCount == 1,
        "Illegal pool count state: cachePoolCount: {}",
        cachePoolCount);
    VELOX_CHECK(
        tracePoolCount == 1,
        "Illegal pool count state: tracePoolCount: {}",
        tracePoolCount);
  }
  veloxMemoryManager_.reset();
  return !leakFound;
}

MemoryManager::~MemoryManager() {
  bool succeeded{false};
  try {
    succeeded = tryDestruct();
  } catch (const std::exception& ex) {
    LOG(ERROR) << "[Velox4J MemoryManager DTOR] "
               << " Error occurred: " << ex.what();
  }
  if (!succeeded) {
    LOG(ERROR) << "[Velox4J MemoryManager DTOR] "
               << "Fatal: Memory leak found, aborting the destruction of "
                  "MemoryManager. This could cause the process to crash.";
    VELOX_FAIL("Memory leak found during destruction of MemoryManager");
  }
}

velox::memory::MemoryPool* MemoryManager::getVeloxPool(
    const std::string& name,
    const velox::memory::MemoryPool::Kind& kind) {
  std::lock_guard<std::mutex> guard(poolMutex_);
  if (veloxPoolRefs_.count(name) > 0) {
    const auto& pool = veloxPoolRefs_[name];
    VELOX_CHECK_EQ(
        pool->kind(),
        kind,
        "Pool [{}] was already created but with different kind",
        name);
    return pool.get();
  }
  switch (kind) {
    case velox::memory::MemoryPool::Kind::kLeaf: {
      auto pool = veloxRootPool_->addLeafChild(
          name, true, velox::memory::MemoryReclaimer::create());
      veloxPoolRefs_[name] = pool;
      return pool.get();
    }
    case velox::memory::MemoryPool::Kind::kAggregate: {
      auto pool = veloxRootPool_->addAggregateChild(
          name, velox::memory::MemoryReclaimer::create());
      veloxPoolRefs_[name] = pool;
      return pool.get();
    }
    default: {
      VELOX_FAIL("Unexpected memory pool kind");
    }
  }
  VELOX_FAIL("Unreachable code");
}

uint64_t MemoryManager::shrink(uint64_t targetBytes) {
  return veloxMemoryManager_->shrinkPools(
      targetBytes, /*allowSpill=*/true, /*allowAbort=*/false);
}
} // namespace velox4j
