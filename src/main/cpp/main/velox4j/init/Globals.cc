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

#include "velox4j/init/Globals.h"
#include <folly/executors/thread_factory/NamedThreadFactory.h>
#include <velox/common/base/Exceptions.h>
#include <optional>
#include <thread>

namespace velox4j {
namespace {
// Set once, by initializeGlobals().
std::optional<Globals> globalState;
} // namespace

void initializeGlobals(global_config::Knobs knobs) {
  VELOX_CHECK(!globalState.has_value(), "Velox4J is already initialized");
  const int32_t driverThreads = knobs.get(global_config::DRIVER_THREADS);
  const int32_t ioThreads = knobs.get(global_config::IO_THREADS);
  const int32_t spillThreads = knobs.get(global_config::SPILL_THREADS);
  globalState = Globals{
      .config = std::move(knobs),
      .driverExecutor = new folly::CPUThreadPoolExecutor(
          driverThreads == 0 ? std::thread::hardware_concurrency()
                             : driverThreads,
          std::make_shared<folly::NamedThreadFactory>("Velox4J-Driver-")),
      .ioExecutor = ioThreads == 0
          ? nullptr
          : new folly::IOThreadPoolExecutor(
                ioThreads,
                std::make_shared<folly::NamedThreadFactory>("Velox4J-IO-")),
      .spillExecutor = spillThreads == 0
          ? nullptr
          : new folly::CPUThreadPoolExecutor(
                spillThreads,
                std::make_shared<folly::NamedThreadFactory>("Velox4J-Spill-"))};
}

const Globals& globals() {
  VELOX_CHECK(globalState.has_value(), "Velox4J is not initialized");
  return *globalState;
}
} // namespace velox4j
