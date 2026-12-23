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
#pragma once

#include <folly/executors/CPUThreadPoolExecutor.h>

namespace velox4j {
// Creates the thread pool that spills the operators of all queries in
// parallel, or no pool if numThreads is 0. Fails if called twice.
void initializeSpillExecutor(int32_t numThreads);

// Returns the thread pool that spills operators in parallel, or nullptr if
// Velox4J was initialized with no spill threads, so that each operator spills
// on the thread that asks for memory. Fails if initializeSpillExecutor() was
// not called yet.
folly::CPUThreadPoolExecutor* spillExecutor();
} // namespace velox4j
