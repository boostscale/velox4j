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
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.base.Preconditions;

import org.boostscale.velox4j.expression.FieldAccessTypedExpr;

/**
 * Returns each row of its source once per element of its {@code unnestVariables}, with the {@code
 * replicateVariables} columns of the row and the element, named by {@code unnestNames}. For a row
 * {@code (k: 1, a: [x, y])}, unnesting {@code a} as {@code e} and replicating {@code k} returns
 * {@code (k: 1, e: x)} and {@code (k: 1, e: y)}. Velox's UnnestNode.
 *
 * <p>An unnest variable is an ARRAY, which gives one output column, or a MAP, which gives two, its
 * key and its value. {@code ordinalityName}, if not null, names a column of each element's position
 * from 1. {@code markerName}, if not null, names a column that is false for a row of an empty or
 * null variable, which then returns one row; without it, such a row returns none.
 */
public class UnnestNode extends PlanNode {
  private final List<FieldAccessTypedExpr> replicateVariables;
  private final List<FieldAccessTypedExpr> unnestVariables;
  private final List<String> unnestNames;
  private final String ordinalityName;
  private final String markerName;
  private final List<PlanNode> sources;

  @JsonCreator
  public UnnestNode(
      @JsonProperty("id") String id,
      @JsonProperty("replicateVariables") List<FieldAccessTypedExpr> replicateVariables,
      @JsonProperty("unnestVariables") List<FieldAccessTypedExpr> unnestVariables,
      @JsonProperty("unnestNames") List<String> unnestNames,
      @JsonProperty("ordinalityName") String ordinalityName,
      @JsonProperty("markerName") String markerName,
      @JsonProperty("sources") List<PlanNode> sources) {
    super(id);
    this.replicateVariables = Preconditions.checkNotNull(replicateVariables);
    this.unnestVariables = Preconditions.checkNotNull(unnestVariables);
    this.unnestNames = Preconditions.checkNotNull(unnestNames);
    this.ordinalityName = ordinalityName; // Nullable.
    this.markerName = markerName; // Nullable.
    this.sources = Preconditions.checkNotNull(sources);
  }

  @JsonGetter("replicateVariables")
  public List<FieldAccessTypedExpr> getReplicateVariables() {
    return replicateVariables;
  }

  @JsonGetter("unnestVariables")
  public List<FieldAccessTypedExpr> getUnnestVariables() {
    return unnestVariables;
  }

  @JsonGetter("unnestNames")
  public List<String> getUnnestNames() {
    return unnestNames;
  }

  @JsonInclude(JsonInclude.Include.NON_NULL)
  @JsonGetter("ordinalityName")
  public String getOrdinalityName() {
    return ordinalityName;
  }

  @JsonInclude(JsonInclude.Include.NON_NULL)
  @JsonGetter("markerName")
  public String getMarkerName() {
    return markerName;
  }

  @Override
  public List<PlanNode> getSources() {
    return Collections.unmodifiableList(sources);
  }
}
