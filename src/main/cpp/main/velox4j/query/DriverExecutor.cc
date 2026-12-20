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
#include "velox4j/query/DriverExecutor.h"
#include <folly/executors/thread_factory/NamedThreadFactory.h>
#include <velox/common/base/Exceptions.h>

namespace velox4j {
namespace {
// Never deleted, because a driver may still run at process exit, and
// destroying the pool waits for its threads.
folly::CPUThreadPoolExecutor* executor{nullptr};
} // namespace

void initializeDriverExecutor(int32_t numThreads) {
  VELOX_CHECK_NULL(executor, "The driver executor was already created");
  executor = new folly::CPUThreadPoolExecutor(
      numThreads,
      std::make_shared<folly::NamedThreadFactory>("Velox4J-Driver-"));
}

folly::CPUThreadPoolExecutor* driverExecutor() {
  VELOX_CHECK_NOT_NULL(executor, "The driver executor was not created yet");
  return executor;
}
} // namespace velox4j
