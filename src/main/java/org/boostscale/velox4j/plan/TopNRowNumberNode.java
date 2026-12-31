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
import com.fasterxml.jackson.annotation.JsonValue;
import com.google.common.base.Preconditions;

import org.boostscale.velox4j.expression.FieldAccessTypedExpr;
import org.boostscale.velox4j.sort.SortOrder;

/**
 * Returns, for each group of rows with equal {@code partitionKeys}, the rows whose {@code function}
 * by {@code sortingKeys} is at most {@code limit}, with the rank as the column {@code
 * rowNumberColumnName} if it isn't null. A partial step runs on part of each group's rows, before a
 * final step that sees them all, and may pass its input through; it has no rank column.
 */
public class TopNRowNumberNode extends PlanNode {
  /** The function that ranks the rows of a group. */
  public enum RankFunction {
    ROW_NUMBER("row_number"),
    RANK("rank"),
    DENSE_RANK("dense_rank");

    private final String value;

    RankFunction(String value) {
      this.value = value;
    }

    @JsonValue
    public String toValue() {
      return value;
    }
  }

  private final List<PlanNode> sources;
  private final RankFunction function;
  private final List<FieldAccessTypedExpr> partitionKeys;
  private final List<FieldAccessTypedExpr> sortingKeys;
  private final List<SortOrder> sortingOrders;
  private final String rowNumberColumnName;
  private final int limit;
  private final boolean partial;

  @JsonCreator
  public TopNRowNumberNode(
      @JsonProperty("id") String id,
      @JsonProperty("sources") List<PlanNode> sources,
      @JsonProperty("function") RankFunction function,
      @JsonProperty("partitionKeys") List<FieldAccessTypedExpr> partitionKeys,
      @JsonProperty("sortingKeys") List<FieldAccessTypedExpr> sortingKeys,
      @JsonProperty("sortingOrders") List<SortOrder> sortingOrders,
      @JsonProperty("rowNumberColumnName") String rowNumberColumnName,
      @JsonProperty("limit") int limit,
      @JsonProperty("partial") boolean partial) {
    super(id);
    this.sources = Preconditions.checkNotNull(sources);
    this.function = Preconditions.checkNotNull(function);
    this.partitionKeys = Preconditions.checkNotNull(partitionKeys);
    this.sortingKeys = Preconditions.checkNotNull(sortingKeys);
    this.sortingOrders = Preconditions.checkNotNull(sortingOrders);
    this.rowNumberColumnName = rowNumberColumnName; // Nullable.
    this.limit = limit;
    this.partial = partial;
  }

  @Override
  public List<PlanNode> getSources() {
    return Collections.unmodifiableList(sources);
  }

  @JsonGetter("function")
  public RankFunction getFunction() {
    return function;
  }

  @JsonGetter("partitionKeys")
  public List<FieldAccessTypedExpr> getPartitionKeys() {
    return partitionKeys;
  }

  @JsonGetter("sortingKeys")
  public List<FieldAccessTypedExpr> getSortingKeys() {
    return sortingKeys;
  }

  @JsonGetter("sortingOrders")
  public List<SortOrder> getSortingOrders() {
    return sortingOrders;
  }

  @JsonGetter("rowNumberColumnName")
  public String getRowNumberColumnName() {
    return rowNumberColumnName;
  }

  @JsonGetter("limit")
  public int getLimit() {
    return limit;
  }

  @JsonGetter("partial")
  public boolean isPartial() {
    return partial;
  }
}
