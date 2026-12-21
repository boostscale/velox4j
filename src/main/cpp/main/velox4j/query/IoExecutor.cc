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
#include "velox4j/query/IoExecutor.h"
#include <folly/executors/thread_factory/NamedThreadFactory.h>
#include <velox/common/base/Exceptions.h>

namespace velox4j {
namespace {
bool initialized{false};
// Never deleted, because a read may still run at process exit, and destroying
// the pool waits for its threads.
folly::IOThreadPoolExecutor* executor{nullptr};
} // namespace

void initializeIoExecutor(int32_t numThreads) {
  VELOX_CHECK(!initialized, "The IO executor was already created");
  initialized = true;
  if (numThreads > 0) {
    executor = new folly::IOThreadPoolExecutor(
        numThreads, std::make_shared<folly::NamedThreadFactory>("Velox4J-IO-"));
  }
}

folly::IOThreadPoolExecutor* ioExecutor() {
  VELOX_CHECK(initialized, "The IO executor was not created yet");
  return executor;
}
} // namespace velox4j
