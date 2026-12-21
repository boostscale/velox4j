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
#include <velox/common/base/Exceptions.h>
#include <condition_variable>
#include <mutex>

namespace velox4j {
struct DrainingExecutor::State {
  std::mutex mutex;
  std::condition_variable drained;
  size_t inFlight{0};

  void start() {
    std::lock_guard<std::mutex> lock(mutex);
    ++inFlight;
  }

  void finish() {
    std::lock_guard<std::mutex> lock(mutex);
    if (--inFlight == 0) {
      drained.notify_all();
    }
  }

  void wait() {
    std::unique_lock<std::mutex> lock(mutex);
    drained.wait(lock, [this] { return inFlight == 0; });
  }
};

// A function added to the executor, which counts as in flight until it is
// destroyed, whether the parent ran it or dropped it.
class DrainingExecutor::Work {
 public:
  Work(std::shared_ptr<State> state, folly::Func func)
      : state_(std::move(state)), func_(std::move(func)) {
    state_->start();
  }

  Work(Work&& other) noexcept = default;

  ~Work() {
    // Destroys the function first, because its captures may hold what the
    // owner releases once the executor is drained.
    func_ = nullptr;
    if (state_ != nullptr) {
      state_->finish();
    }
  }

  void operator()() {
    func_();
    func_ = nullptr;
  }

 private:
  std::shared_ptr<State> state_;
  folly::Func func_;
};

DrainingExecutor::DrainingExecutor(folly::Executor* parent)
    : parent_(parent), state_(std::make_shared<State>()) {
  VELOX_CHECK_NOT_NULL(parent_);
}

DrainingExecutor::~DrainingExecutor() {
  state_->wait();
}

void DrainingExecutor::add(folly::Func func) {
  parent_->add(Work(state_, std::move(func)));
}

void DrainingExecutor::addWithPriority(folly::Func func, int8_t priority) {
  parent_->addWithPriority(Work(state_, std::move(func)), priority);
}

uint8_t DrainingExecutor::getNumPriorities() const {
  return parent_->getNumPriorities();
}
} // namespace velox4j
