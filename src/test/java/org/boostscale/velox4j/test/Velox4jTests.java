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
package org.boostscale.velox4j.test;

import java.util.concurrent.atomic.AtomicBoolean;

import org.boostscale.velox4j.Velox4j;
import org.boostscale.velox4j.config.GlobalConfig;

public class Velox4jTests {
  private static final AtomicBoolean initialized = new AtomicBoolean(false);

  public static void ensureInitialized() {
    if (!initialized.compareAndSet(false, true)) {
      return;
    }
    // So every test that reads files also preloads splits through the IO threads.
    Velox4j.configure(GlobalConfig.IO_THREADS, Runtime.getRuntime().availableProcessors());
    // So every test that spills writes through the spill threads.
    Velox4j.configure(GlobalConfig.SPILL_THREADS, Runtime.getRuntime().availableProcessors());
    Velox4j.initialize();
  }
}
