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
package org.boostscale.velox4j.aggregate;

import java.io.Serializable;
import java.util.List;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonGetter;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.base.Preconditions;

import org.boostscale.velox4j.expression.CallTypedExpr;
import org.boostscale.velox4j.expression.FieldAccessTypedExpr;
import org.boostscale.velox4j.sort.SortOrder;
import org.boostscale.velox4j.type.Type;

public class Aggregate implements Serializable {
  public final CallTypedExpr call;
  public final List<Type> rawInputTypes;
  public final FieldAccessTypedExpr mask;
  public final List<FieldAccessTypedExpr> sortingKeys;
  public final List<SortOrder> sortingOrders;
  public final boolean distinct;

  @JsonCreator
  public Aggregate(
      @JsonProperty("call") CallTypedExpr call,
      @JsonProperty("rawInputTypes") List<Type> rawInputTypes,
      @JsonProperty("mask") FieldAccessTypedExpr mask,
      @JsonProperty("sortingKeys") List<FieldAccessTypedExpr> sortingKeys,
      @JsonProperty("sortingOrders") List<SortOrder> sortingOrders,
      @JsonProperty("distinct") boolean distinct) {
    this.call = Preconditions.checkNotNull(call);
    this.rawInputTypes = Preconditions.checkNotNull(rawInputTypes);
    this.mask = mask; // Nullable.
    this.sortingKeys = Preconditions.checkNotNull(sortingKeys);
    this.sortingOrders = Preconditions.checkNotNull(sortingOrders);
    this.distinct = distinct;
  }

  @JsonGetter("call")
  public CallTypedExpr getCall() {
    return call;
  }

  @JsonGetter("rawInputTypes")
  public List<Type> getRawInputTypes() {
    return rawInputTypes;
  }

  @JsonGetter("mask")
  public FieldAccessTypedExpr getMask() {
    return mask;
  }

  @JsonGetter("sortingKeys")
  public List<FieldAccessTypedExpr> getSortingKeys() {
    return sortingKeys;
  }

  @JsonGetter("sortingOrders")
  public List<SortOrder> getSortingOrders() {
    return sortingOrders;
  }

  @JsonGetter("distinct")
  public boolean isDistinct() {
    return distinct;
  }
}
