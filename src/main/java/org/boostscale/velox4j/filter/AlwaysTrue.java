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
package org.boostscale.velox4j.filter;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.base.Preconditions;

public class AlwaysTrue extends Filter {
  public AlwaysTrue() {
    this(true);
  }

  @JsonCreator
  private AlwaysTrue(@JsonProperty("nullAllowed") boolean nullAllowed) {
    super(nullAllowed);
    Preconditions.checkArgument(nullAllowed, "AlwaysTrue should allow nulls");
  }
}
