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

import java.util.Collections;
import java.util.List;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonGetter;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.base.Preconditions;

import org.boostscale.velox4j.expression.TypedExpr;

/**
 * Returns each row of its source once per entry of {@code projections}, with the columns {@code
 * names} that the entry computes, as Spark's Expand does. Each expression of an entry is a column
 * of the source or a constant, null included.
 */
public class ExpandNode extends PlanNode {
  private final List<PlanNode> sources;
  private final List<List<TypedExpr>> projections;
  private final List<String> names;

  @JsonCreator
  public ExpandNode(
      @JsonProperty("id") String id,
      @JsonProperty("sources") List<PlanNode> sources,
      @JsonProperty("projections") List<List<TypedExpr>> projections,
      @JsonProperty("names") List<String> names) {
    super(id);
    this.sources = Preconditions.checkNotNull(sources);
    this.projections = Preconditions.checkNotNull(projections);
    this.names = Preconditions.checkNotNull(names);
  }

  @Override
  public List<PlanNode> getSources() {
    return Collections.unmodifiableList(sources);
  }

  @JsonGetter("projections")
  public List<List<TypedExpr>> getProjections() {
    return projections;
  }

  @JsonGetter("names")
  public List<String> getNames() {
    return names;
  }
}
