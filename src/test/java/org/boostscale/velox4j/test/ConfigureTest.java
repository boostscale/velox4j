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

import org.junit.Assert;
import org.junit.Test;

import org.boostscale.velox4j.Velox4j;

// Each test is rejected before configure() changes anything, so it runs whether
// or not other tests initialized Velox4J.
public class ConfigureTest {
  @Test
  public void testConfigureRejectsUnknownKey() {
    IllegalArgumentException e =
        Assert.assertThrows(
            IllegalArgumentException.class, () -> Velox4j.configure("velox4j.typo", "1"));
    Assert.assertEquals("Unknown knob 'velox4j.typo'", e.getMessage());
  }

  @Test
  public void testConfigureRejectsInvalidValue() {
    IllegalArgumentException e =
        Assert.assertThrows(
            IllegalArgumentException.class, () -> Velox4j.configure("velox4j.global.preset", "0"));
    Assert.assertEquals(
        "Invalid value '0' for knob 'velox4j.global.preset', expected one of SPARK, FLINK",
        e.getMessage());
  }
}
