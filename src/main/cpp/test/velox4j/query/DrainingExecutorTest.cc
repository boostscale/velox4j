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
#include "velox4j/query/DrainingExecutor.h"
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <gtest/gtest.h>
#include <atomic>
#include <chrono>
#include <thread>

namespace velox4j {
namespace {
// Sets a flag when destroyed, after a delay, so that a waiter that doesn't wait
// for the destruction sees the flag unset.
class SlowToDestroy {
 public:
  explicit SlowToDestroy(std::shared_ptr<std::atomic<bool>> destroyed)
      : destroyed_(std::move(destroyed)) {}

  SlowToDestroy(SlowToDestroy&& other) noexcept = default;

  ~SlowToDestroy() {
    if (destroyed_ != nullptr) {
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
      *destroyed_ = true;
    }
  }

 private:
  std::shared_ptr<std::atomic<bool>> destroyed_;
};

// Destroys each function it gets without running it.
class DroppingExecutor : public folly::Executor {
 public:
  void add(folly::Func /*func*/) override {}
};
} // namespace

TEST(DrainingExecutorTest, waitsForRunningWork) {
  folly::CPUThreadPoolExecutor parent(1);
  std::atomic<bool> finished{false};
  {
    DrainingExecutor executor(&parent);
    executor.add([&finished] {
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
      finished = true;
    });
  }
  ASSERT_TRUE(finished);
}

TEST(DrainingExecutorTest, waitsForWorkToBeDestroyed) {
  folly::CPUThreadPoolExecutor parent(1);
  auto destroyed = std::make_shared<std::atomic<bool>>(false);
  {
    DrainingExecutor executor(&parent);
    executor.add([capture = SlowToDestroy(destroyed)] {});
  }
  ASSERT_TRUE(*destroyed);
}

TEST(DrainingExecutorTest, countsDroppedWorkAsDone) {
  DroppingExecutor parent;
  std::atomic<bool> ran{false};
  {
    DrainingExecutor executor(&parent);
    executor.add([&ran] { ran = true; });
  }
  ASSERT_FALSE(ran);
}
} // namespace velox4j
