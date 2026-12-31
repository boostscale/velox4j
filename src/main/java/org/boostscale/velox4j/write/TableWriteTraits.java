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
package org.boostscale.velox4j.write;

import org.boostscale.velox4j.jni.JniApi;
import org.boostscale.velox4j.type.RowType;

public class TableWriteTraits {
  private final JniApi jniApi;

  public TableWriteTraits(JniApi jniApi) {
    this.jniApi = jniApi;
  }

  /** Returns the output type of a table write that collects no column statistics. */
  public static RowType outputType() {
    return JniApi.tableWriteTraitsOutputType();
  }

  /** Returns the output type of a table write that collects the statistics of columnStatsSpec. */
  public RowType outputTypeWithColumnStats(ColumnStatsSpec columnStatsSpec) {
    return jniApi.tableWriteTraitsOutputTypeFromColumnStatsSpec(columnStatsSpec);
  }
}
