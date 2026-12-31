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
package org.boostscale.velox4j.plan;

import java.util.List;

import com.fasterxml.jackson.annotation.JsonGetter;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.google.common.base.Preconditions;

import org.boostscale.velox4j.jni.JniApi;
import org.boostscale.velox4j.serializable.ISerializable;

public abstract class PlanNode extends ISerializable {
  private final String id;

  protected PlanNode(String id) {
    this.id = Preconditions.checkNotNull(id);
  }

  @JsonGetter("id")
  public String getId() {
    return id;
  }

  @JsonInclude(JsonInclude.Include.NON_EMPTY)
  @JsonGetter("sources")
  public abstract List<PlanNode> getSources();

  /**
   * Returns a human-readable string representation of this plan tree using Velox's C++ formatting.
   * Does not require a session.
   *
   * @param detailed if true, includes node-specific details (expressions, join keys, etc.)
   * @param recursive if true, includes the entire subtree; otherwise just this node
   */
  public String toFormatString(boolean detailed, boolean recursive) {
    return JniApi.planNodeToString(this, detailed, recursive);
  }
}
