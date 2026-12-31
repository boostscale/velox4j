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
package org.boostscale.velox4j.connector;

import java.util.List;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonGetter;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.base.Preconditions;

import org.boostscale.velox4j.type.Type;

public class HiveColumnHandle extends ColumnHandle {
  private final String name;
  private final ColumnType columnType;
  private final Type dataType;
  private final Type hiveType;
  private final List<String> requiredSubfields;

  @JsonCreator
  public HiveColumnHandle(
      @JsonProperty("hiveColumnHandleName") String name,
      @JsonProperty("columnType") ColumnType columnType,
      @JsonProperty("dataType") Type dataType,
      @JsonProperty("hiveType") Type hiveType,
      @JsonProperty("requiredSubfields") List<String> requiredSubfields) {
    this.name = Preconditions.checkNotNull(name);
    this.columnType = Preconditions.checkNotNull(columnType);
    this.dataType = Preconditions.checkNotNull(dataType);
    this.hiveType = Preconditions.checkNotNull(hiveType);
    this.requiredSubfields = Preconditions.checkNotNull(requiredSubfields);
  }

  @JsonGetter("hiveColumnHandleName")
  public String getName() {
    return name;
  }

  @JsonGetter("columnType")
  public ColumnType getColumnType() {
    return columnType;
  }

  @JsonGetter("dataType")
  public Type getDataType() {
    return dataType;
  }

  @JsonGetter("hiveType")
  public Type getHiveType() {
    return hiveType;
  }

  @JsonGetter("requiredSubfields")
  public List<String> getRequiredSubfields() {
    return requiredSubfields;
  }
}
