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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

/**
 * A plan node that computes {@code definition} once, so that each {@link CteScanNode} with this
 * node's id in {@code body} reads the definition's rows. Returns the body's rows. The definition
 * runs in its own pipeline, and the readers wait until it has ended, so readers that wait for each
 * other, such as a join's two sides, don't stop it:
 *
 * <pre>
 *   ProjectNode              reads the join's rows, which CteNode returns
 *     CteNode cte
 *       HashJoinNode         body
 *         CteScanNode cte
 *         CteScanNode cte
 *       AggregationNode      definition, computed once
 * </pre>
 */
public class CteNode extends PlanNode {
  private final List<PlanNode> sources;

  public CteNode(String id, PlanNode body, PlanNode definition) {
    super(id);
    this.sources = ImmutableList.of(body, definition);
  }

  @JsonCreator
  private static CteNode create(
      @JsonProperty("id") String id, @JsonProperty("sources") List<PlanNode> sources) {
    Preconditions.checkArgument(
        sources.size() == 2,
        String.format("CteNode should have 2 sources, but has %s", sources.size()));
    return new CteNode(id, sources.get(0), sources.get(1));
  }

  @Override
  public List<PlanNode> getSources() {
    return sources;
  }
}
