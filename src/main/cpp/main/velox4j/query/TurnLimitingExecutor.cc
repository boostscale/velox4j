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
#include "velox4j/query/TurnLimitingExecutor.h"
#include <velox/common/base/Exceptions.h>
#include <deque>
#include <mutex>
#include <optional>
#include <utility>

namespace velox4j {
struct TurnLimitingExecutor::State {
  State(folly::Executor* parent, int32_t maxTurns)
      : parent(parent), maxTurns(maxTurns) {}

  folly::Executor* const parent;
  const int32_t maxTurns;

  std::mutex mutex;
  // The functions that hold a turn: those the parent runs or will run.
  int32_t turns{0};
  // The functions that wait for a turn, in the order they were added, with
  // their priority if they have one.
  std::deque<std::pair<folly::Func, std::optional<int8_t>>> waiting;

  // Runs `func` on the parent now if a turn is free, else once one is.
  static void submit(
      const std::shared_ptr<State>& state,
      folly::Func func,
      std::optional<int8_t> priority) {
    {
      std::lock_guard<std::mutex> lock(state->mutex);
      if (state->turns == state->maxTurns) {
        state->waiting.emplace_back(std::move(func), priority);
        return;
      }
      ++state->turns;
    }
    dispatch(state, std::move(func), priority);
  }

  // Adds `func`, which holds a turn, to the parent.
  static void dispatch(
      const std::shared_ptr<State>& state,
      folly::Func func,
      std::optional<int8_t> priority);

  // Gives the turn of a function that ended to the function that has waited
  // longest, or frees it.
  static void passTurn(const std::shared_ptr<State>& state) {
    std::pair<folly::Func, std::optional<int8_t>> next;
    {
      std::lock_guard<std::mutex> lock(state->mutex);
      if (state->waiting.empty()) {
        --state->turns;
        return;
      }
      next = std::move(state->waiting.front());
      state->waiting.pop_front();
    }
    dispatch(state, std::move(next.first), next.second);
  }
};

// A function on the parent, which holds a turn until it is destroyed.
class TurnLimitingExecutor::Turn {
 public:
  Turn(std::shared_ptr<State> state, folly::Func func)
      : state_(std::move(state)), func_(std::move(func)) {}

  Turn(Turn&& other) noexcept = default;

  ~Turn() {
    if (state_ != nullptr) {
      // Destroys the function first, so its captures are gone when the next
      // function starts.
      func_ = nullptr;
      State::passTurn(state_);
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

void TurnLimitingExecutor::State::dispatch(
    const std::shared_ptr<State>& state,
    folly::Func func,
    std::optional<int8_t> priority) {
  Turn turn(state, std::move(func));
  if (priority.has_value()) {
    state->parent->addWithPriority(std::move(turn), priority.value());
  } else {
    state->parent->add(std::move(turn));
  }
}

TurnLimitingExecutor::TurnLimitingExecutor(
    folly::Executor* parent,
    int32_t maxTurns)
    : state_(std::make_shared<State>(parent, maxTurns)) {
  VELOX_CHECK_NOT_NULL(parent);
  VELOX_CHECK_GE(maxTurns, 1);
}

void TurnLimitingExecutor::add(folly::Func func) {
  State::submit(state_, std::move(func), std::nullopt);
}

void TurnLimitingExecutor::addWithPriority(folly::Func func, int8_t priority) {
  State::submit(state_, std::move(func), priority);
}

uint8_t TurnLimitingExecutor::getNumPriorities() const {
  return state_->parent->getNumPriorities();
}
} // namespace velox4j
