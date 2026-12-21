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

#include <folly/executors/IOThreadPoolExecutor.h>

namespace velox4j {
// Creates the thread pool that preloads splits and prefetches file data for
// all queries, or no pool if numThreads is 0. Fails if called twice.
void initializeIoExecutor(int32_t numThreads);

// Returns the thread pool that preloads splits and prefetches file data, or
// nullptr if Velox4J was initialized with no IO threads. Fails if
// initializeIoExecutor() was not called yet.
folly::IOThreadPoolExecutor* ioExecutor();
} // namespace velox4j
