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

#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/executors/IOThreadPoolExecutor.h>
#include "velox4j/config/GlobalConfig.h"

namespace velox4j {
/// Velox4J's process-wide state, which initialize() creates once. The thread
/// pools are never deleted, because their work may still run at process exit,
/// and destroying a pool waits for its threads.
struct Globals {
  /// The global knobs that Velox4J was initialized with.
  global_config::Knobs config;

  /// Runs the drivers of all PARALLEL-mode queries.
  folly::CPUThreadPoolExecutor* driverExecutor;

  /// Preloads splits and prefetches file data for all queries, or is nullptr
  /// if Velox4J has no IO threads.
  folly::IOThreadPoolExecutor* ioExecutor;

  /// Spills the operators of all queries in parallel, or is nullptr if Velox4J
  /// has no spill threads, so that each operator spills on the thread that
  /// asks for memory.
  folly::CPUThreadPoolExecutor* spillExecutor;
};

/// Creates Velox4J's process-wide state from the global knobs. Fails if the
/// knobs are invalid, or if it was already called. Called once, by
/// initialize().
void initializeGlobals(global_config::Knobs knobs);

/// Returns Velox4J's process-wide state. Fails if Velox4J is not initialized.
const Globals& globals();
} // namespace velox4j
