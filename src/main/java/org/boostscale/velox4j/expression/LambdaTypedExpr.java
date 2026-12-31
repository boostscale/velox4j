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
package org.boostscale.velox4j.expression;

import java.util.Collections;
import java.util.List;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonGetter;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.base.Preconditions;

import org.boostscale.velox4j.type.FunctionType;
import org.boostscale.velox4j.type.RowType;
import org.boostscale.velox4j.type.Type;

public class LambdaTypedExpr extends TypedExpr {
  private final Type signature;
  private final TypedExpr body;

  @JsonCreator
  private LambdaTypedExpr(
      @JsonProperty("type") Type returnType,
      @JsonProperty("inputs") List<TypedExpr> inputs,
      @JsonProperty("signature") Type signature,
      @JsonProperty("body") TypedExpr body) {
    super(returnType, inputs);
    Preconditions.checkArgument(getInputs().isEmpty(), "LambdaTypedExpr should have no inputs");
    this.signature = Preconditions.checkNotNull(signature);
    this.body = Preconditions.checkNotNull(body);
    Preconditions.checkArgument(
        returnType instanceof FunctionType, "LambdaTypedExpr returnType should be FunctionType");
  }

  public static LambdaTypedExpr create(RowType signature, TypedExpr body) {
    final FunctionType returnType =
        FunctionType.create(signature.getChildren(), body.getReturnType());
    return new LambdaTypedExpr(returnType, Collections.emptyList(), signature, body);
  }

  @JsonGetter("signature")
  public Type getSignature() {
    return signature;
  }

  @JsonGetter("body")
  public TypedExpr getBody() {
    return body;
  }
}
