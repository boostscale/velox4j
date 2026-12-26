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
#include <velox/common/base/Exceptions.h>
#include <deque>
#include <mutex>
#include <optional>
#include <utility>

namespace velox4j {
struct ConcurrencyLimitingExecutor::State {
  State(folly::Executor* parent, int32_t maxConcurrency)
      : parent(parent), maxConcurrency(maxConcurrency) {}

  folly::Executor* const parent;
  const int32_t maxConcurrency;

  std::mutex mutex;
  // The functions given to the parent, which it runs or will run.
  int32_t running{0};
  // The functions that wait to run, in the order they were added, with their
  // priority if they have one.
  std::deque<std::pair<folly::Func, std::optional<int8_t>>> waiting;

  // Gives `func` to the parent now if fewer than maxConcurrency run, else
  // once one ends.
  static void submit(
      const std::shared_ptr<State>& state,
      folly::Func func,
      std::optional<int8_t> priority) {
    {
      std::lock_guard<std::mutex> lock(state->mutex);
      if (state->running == state->maxConcurrency) {
        state->waiting.emplace_back(std::move(func), priority);
        return;
      }
      ++state->running;
    }
    start(state, std::move(func), priority);
  }

  // Gives `func`, which counts as running, to the parent.
  static void start(
      const std::shared_ptr<State>& state,
      folly::Func func,
      std::optional<int8_t> priority);

  // Starts the function that has waited longest in place of one that ended,
  // or, if none waits, counts one fewer running.
  static void end(const std::shared_ptr<State>& state) {
    std::pair<folly::Func, std::optional<int8_t>> next;
    {
      std::lock_guard<std::mutex> lock(state->mutex);
      if (state->waiting.empty()) {
        --state->running;
        return;
      }
      next = std::move(state->waiting.front());
      state->waiting.pop_front();
    }
    start(state, std::move(next.first), next.second);
  }
};

// A function given to the parent, which counts as running until it is
// destroyed.
class ConcurrencyLimitingExecutor::Running {
 public:
  Running(std::shared_ptr<State> state, folly::Func func)
      : state_(std::move(state)), func_(std::move(func)) {}

  Running(Running&& other) noexcept = default;

  ~Running() {
    if (state_ != nullptr) {
      // Destroys the function first, so its captures are gone when the next
      // function starts.
      func_ = nullptr;
      State::end(state_);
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

void ConcurrencyLimitingExecutor::State::start(
    const std::shared_ptr<State>& state,
    folly::Func func,
    std::optional<int8_t> priority) {
  Running running(state, std::move(func));
  if (priority.has_value()) {
    state->parent->addWithPriority(std::move(running), priority.value());
  } else {
    state->parent->add(std::move(running));
  }
}

ConcurrencyLimitingExecutor::ConcurrencyLimitingExecutor(
    folly::Executor* parent,
    int32_t maxConcurrency)
    : state_(std::make_shared<State>(parent, maxConcurrency)) {
  VELOX_CHECK_NOT_NULL(parent);
  VELOX_CHECK_GE(maxConcurrency, 1);
}

void ConcurrencyLimitingExecutor::add(folly::Func func) {
  State::submit(state_, std::move(func), std::nullopt);
}

void ConcurrencyLimitingExecutor::addWithPriority(
    folly::Func func,
    int8_t priority) {
  State::submit(state_, std::move(func), priority);
}

uint8_t ConcurrencyLimitingExecutor::getNumPriorities() const {
  return state_->parent->getNumPriorities();
}
} // namespace velox4j
