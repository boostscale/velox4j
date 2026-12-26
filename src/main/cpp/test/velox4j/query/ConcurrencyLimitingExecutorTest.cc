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
#include "velox4j/query/ConcurrencyLimitingExecutor.h"
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <gtest/gtest.h>
#include <atomic>
#include <chrono>
#include <mutex>
#include <thread>
#include <vector>

namespace velox4j {
namespace {
// Destroys each function it gets without running it.
class DroppingExecutor : public folly::Executor {
 public:
  void add(folly::Func /*func*/) override {}
};

// Counts its destruction, so a test sees when the executor destroys a function.
class CountsDestruction {
 public:
  explicit CountsDestruction(std::shared_ptr<std::atomic<int>> destroyed)
      : destroyed_(std::move(destroyed)) {}

  CountsDestruction(CountsDestruction&& other) noexcept = default;

  ~CountsDestruction() {
    if (destroyed_ != nullptr) {
      ++*destroyed_;
    }
  }

 private:
  std::shared_ptr<std::atomic<int>> destroyed_;
};

// Waits until `count` reaches `expected`, for at most 10 seconds.
void waitFor(const std::atomic<int>& count, int expected) {
  for (int i = 0; i < 1000 && count < expected; ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
}
} // namespace

TEST(ConcurrencyLimitingExecutorTest, runsAtMostMaxConcurrencyAtOnce) {
  folly::CPUThreadPoolExecutor parent(4);
  ConcurrencyLimitingExecutor executor(&parent, 2);
  std::atomic<int> running{0};
  std::atomic<int> mostRunning{0};
  std::atomic<int> ran{0};
  for (int i = 0; i < 8; ++i) {
    executor.add([&] {
      const int now = ++running;
      int most = mostRunning;
      while (now > most && !mostRunning.compare_exchange_weak(most, now)) {
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
      --running;
      ++ran;
    });
  }
  waitFor(ran, 8);
  ASSERT_EQ(ran, 8);
  ASSERT_EQ(mostRunning, 2);
}

TEST(ConcurrencyLimitingExecutorTest, runsWaitingFunctionsInTheOrderAdded) {
  folly::CPUThreadPoolExecutor parent(4);
  ConcurrencyLimitingExecutor executor(&parent, 1);
  std::mutex mutex;
  std::vector<int> order;
  std::atomic<int> ran{0};
  for (int i = 0; i < 5; ++i) {
    executor.add([&, i] {
      {
        std::lock_guard<std::mutex> lock(mutex);
        order.push_back(i);
      }
      ++ran;
    });
  }
  waitFor(ran, 5);
  std::lock_guard<std::mutex> lock(mutex);
  ASSERT_EQ(order, (std::vector<int>{0, 1, 2, 3, 4}));
}

TEST(ConcurrencyLimitingExecutorTest, endsDroppedWork) {
  // Otherwise the dropped first function would count as running forever, and
  // the second would wait until the executor is destroyed.
  DroppingExecutor parent;
  ConcurrencyLimitingExecutor executor(&parent, 1);
  auto destroyed = std::make_shared<std::atomic<int>>(0);
  std::atomic<bool> ran{false};
  executor.add([&ran, capture = CountsDestruction(destroyed)] { ran = true; });
  executor.add([&ran, capture = CountsDestruction(destroyed)] { ran = true; });
  ASSERT_EQ(*destroyed, 2);
  ASSERT_FALSE(ran);
}
} // namespace velox4j
