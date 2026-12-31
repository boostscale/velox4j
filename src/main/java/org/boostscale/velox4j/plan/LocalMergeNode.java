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
 * Merges the rows of its sources, each already sorted by {@code sortingKeys}, into one sorted
 * stream. Runs in one driver, and merges the output of every driver of every source, so a source
 * such as a partial {@link OrderByNode} sorts in parallel.
 */
public class LocalMergeNode extends PlanNode {
  private final List<PlanNode> sources;
  private final List<FieldAccessTypedExpr> sortingKeys;
  private final List<SortOrder> sortingOrders;

  @JsonCreator
  public LocalMergeNode(
      @JsonProperty("id") String id,
      @JsonProperty("sources") List<PlanNode> sources,
      @JsonProperty("sortingKeys") List<FieldAccessTypedExpr> sortingKeys,
      @JsonProperty("sortingOrders") List<SortOrder> sortingOrders) {
    super(id);
    this.sources = Preconditions.checkNotNull(sources);
    this.sortingKeys = Preconditions.checkNotNull(sortingKeys);
    this.sortingOrders = Preconditions.checkNotNull(sortingOrders);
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
}
