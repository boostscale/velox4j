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

import org.boostscale.velox4j.type.RowType;

/**
 * A leaf plan node that returns the rows of the definition of the {@link CteNode} with id {@code
 * cteId}, under the column names of {@code outputType}. Must be in that CteNode's body.
 */
public class CteScanNode extends PlanNode {
  private final String cteId;
  private final RowType outputType;

  @JsonCreator
  public CteScanNode(
      @JsonProperty("id") String id,
      @JsonProperty("cteId") String cteId,
      @JsonProperty("outputType") RowType outputType) {
    super(id);
    this.cteId = Preconditions.checkNotNull(cteId);
    this.outputType = Preconditions.checkNotNull(outputType);
  }

  @JsonGetter("cteId")
  public String getCteId() {
    return cteId;
  }

  @JsonGetter("outputType")
  public RowType getOutputType() {
    return outputType;
  }

  @Override
  public List<PlanNode> getSources() {
    return Collections.emptyList();
  }
}
