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

import java.util.List;
import java.util.Optional;

import org.boostscale.velox4j.jni.JniApi;
import org.boostscale.velox4j.type.Type;

/** APIs in relation to Velox's registered aggregate functions. */
public class AggregateFunctions {

  /**
   * Returns the type of the intermediate result that aggregate function {@code name} computes from
   * arguments of {@code argTypes}, which is the output type of the function's partial aggregation
   * step. Returns an empty {@link Optional} if {@code name} isn't registered or has no signature
   * that accepts {@code argTypes}.
   */
  public Optional<Type> resolveIntermediateType(String name, List<Type> argTypes) {
    return JniApi.aggregateResolveIntermediateType(name, argTypes);
  }
}
