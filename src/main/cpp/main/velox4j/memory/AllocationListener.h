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

#include <algorithm>
#include <memory>
#include <mutex>

namespace velox4j {

/// A listener that provides a user listening hook (i.e.,`allocationChanged`) to
/// MemoryManager.
class AllocationListener {
 public:
  static std::unique_ptr<AllocationListener> noop();

  virtual ~AllocationListener() = default;

  // Delete copy/move CTORs.
  AllocationListener(AllocationListener&&) = delete;
  AllocationListener(const AllocationListener&) = delete;
  AllocationListener& operator=(const AllocationListener&) = delete;
  AllocationListener& operator=(AllocationListener&&) = delete;

  // Value of diff can be either positive or negative
  virtual void allocationChanged(int64_t diff) = 0;

  virtual const int64_t currentBytes() const = 0;

  virtual const int64_t peakBytes() const = 0;

 protected:
  AllocationListener() = default;
};

} // namespace velox4j
