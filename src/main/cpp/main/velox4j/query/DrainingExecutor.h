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

#include <folly/Executor.h>
#include <memory>

namespace velox4j {
// An executor that runs its work on a parent executor and, when destroyed,
// waits until all of that work has finished and been destroyed. The owner of
// the work can then release what the work uses, such as memory pools.
class DrainingExecutor final : public folly::Executor {
 public:
  explicit DrainingExecutor(folly::Executor* parent);

  // Waits until each function added to this executor has run, or been dropped
  // by the parent, and been destroyed.
  ~DrainingExecutor() override;

  void add(folly::Func func) override;

  void addWithPriority(folly::Func func, int8_t priority) override;

  uint8_t getNumPriorities() const override;

 private:
  struct State;
  class Work;

  folly::Executor* const parent_;
  const std::shared_ptr<State> state_;
};
} // namespace velox4j
