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

import org.boostscale.velox4j.expression.FieldAccessTypedExpr;
import org.boostscale.velox4j.sort.SortOrder;

/**
 * Returns the first {@code count} rows of its source by {@code sortingKeys}, sorted. A partial TopN
 * does this for the rows of each driver, which a {@link LocalMergeNode} above merges.
 */
public class TopNNode extends PlanNode {
  private final List<PlanNode> sources;
  private final List<FieldAccessTypedExpr> sortingKeys;
  private final List<SortOrder> sortingOrders;
  private final int count;
  private final boolean partial;

  @JsonCreator
  public TopNNode(
      @JsonProperty("id") String id,
      @JsonProperty("sources") List<PlanNode> sources,
      @JsonProperty("sortingKeys") List<FieldAccessTypedExpr> sortingKeys,
      @JsonProperty("sortingOrders") List<SortOrder> sortingOrders,
      @JsonProperty("count") int count,
      @JsonProperty("partial") boolean partial) {
    super(id);
    this.sources = Preconditions.checkNotNull(sources);
    this.sortingKeys = Preconditions.checkNotNull(sortingKeys);
    this.sortingOrders = Preconditions.checkNotNull(sortingOrders);
    this.count = count;
    this.partial = partial;
  }

  @Override
  public List<PlanNode> getSources() {
    return Collections.unmodifiableList(sources);
  }

  @JsonGetter("sortingKeys")
  public List<FieldAccessTypedExpr> getSortingKeys() {
    return sortingKeys;
  }

  @JsonGetter("sortingOrders")
  public List<SortOrder> getSortingOrders() {
    return sortingOrders;
  }

  @JsonGetter("count")
  public int getCount() {
    return count;
  }

  @JsonGetter("partial")
  public boolean isPartial() {
    return partial;
  }
}
