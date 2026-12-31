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
package org.boostscale.velox4j.data;

import java.io.Serializable;
import java.util.List;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;
import com.google.common.base.Preconditions;

/** One or more vectors in the Base64 text that Velox writes and restores. */
public final class SerializedVectors implements Serializable {
  private final String base64;

  @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
  private SerializedVectors(String base64) {
    this.base64 = Preconditions.checkNotNull(base64);
  }

  public static SerializedVectors create(List<? extends BaseVector> vectors) {
    return new SerializedVectors(BaseVectors.serializeAll(vectors));
  }

  @JsonValue
  public String getBase64() {
    return base64;
  }
}
