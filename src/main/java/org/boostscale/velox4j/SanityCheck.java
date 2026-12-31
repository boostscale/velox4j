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
package org.boostscale.velox4j;

import org.boostscale.velox4j.memory.AllocationListener;
import org.boostscale.velox4j.memory.MemoryManager;
import org.boostscale.velox4j.session.Session;

/**
 * A command-line program that checks whether Velox4J can be loaded and initialized on the current
 * machine. Prints the platform if so, and otherwise exits with an error.
 */
public final class SanityCheck {
  public static void main(String[] args) throws Exception {
    Velox4j.initialize();
    try (final MemoryManager memoryManager = Velox4j.newMemoryManager(AllocationListener.NOOP);
        final Session session = Velox4j.newSession(memoryManager)) {
      System.out.printf(
          "Velox4J was loaded and initialized on %s/%s.%n",
          System.getProperty("os.name"), System.getProperty("os.arch"));
    }
  }
}
