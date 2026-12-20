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
package org.boostscale.velox4j.memory;

import org.boostscale.velox4j.jni.CalledFromNative;

/** A listener of the native memory that a memory manager's queries allocate and free. */
public interface AllocationListener {
  AllocationListener NOOP = new NoopAllocationListener();

  /**
   * Called when the allocated native memory changes by {@code diff} bytes, which is negative for
   * memory freed. A query in PARALLEL execution mode calls this from several driver threads at
   * once, so implementations must be thread-safe. An exception thrown here fails the allocation,
   * and the query with it.
   */
  @CalledFromNative
  void allocationChanged(long diff);
}
