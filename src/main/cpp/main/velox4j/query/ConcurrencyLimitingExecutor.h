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
#include <cstdint>
#include <memory>

namespace velox4j {
// An executor that runs its work on a parent executor, at most a given number
// of functions at once; the others wait, in the order they were added, for a
// running one to end. A function counts as running from when it is given to
// the parent until it is destroyed, whether the parent ran it or dropped it, so
// a dropped one doesn't count forever.
class ConcurrencyLimitingExecutor final : public folly::Executor {
 public:
  // Runs the functions on `parent`, at most `maxConcurrency` at once.
  ConcurrencyLimitingExecutor(folly::Executor* parent, int32_t maxConcurrency);

  void add(folly::Func func) override;

  void addWithPriority(folly::Func func, int8_t priority) override;

  uint8_t getNumPriorities() const override;

 private:
  struct State;
  class Running;

  const std::shared_ptr<State> state_;
};
} // namespace velox4j
