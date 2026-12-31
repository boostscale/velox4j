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
package org.boostscale.velox4j.serde;

import com.google.common.collect.ImmutableList;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.junit.BeforeClass;
import org.junit.Test;

import org.boostscale.velox4j.Velox4j;
import org.boostscale.velox4j.data.BaseVectorTests;
import org.boostscale.velox4j.expression.ConstantTypedExpr;
import org.boostscale.velox4j.memory.AllocationListener;
import org.boostscale.velox4j.memory.MemoryManager;
import org.boostscale.velox4j.partition.GatherPartitionFunctionSpec;
import org.boostscale.velox4j.partition.HashPartitionFunctionSpec;
import org.boostscale.velox4j.partition.RoundRobinPartitionFunctionSpec;
import org.boostscale.velox4j.session.Session;
import org.boostscale.velox4j.test.Velox4jTests;
import org.boostscale.velox4j.type.IntegerType;
import org.boostscale.velox4j.type.RowType;

public class PartitionFunctionSpecSerdeTest {

  @BeforeClass
  public static void beforeClass() throws Exception {
    Velox4jTests.ensureInitialized();
  }

  @Test
  public void testGatherPartitionFunctionSpec() {
    SerdeTests.testISerializableRoundTrip(new GatherPartitionFunctionSpec());
  }

  @Test
  public void testHashPartitionFunctionSpec() {
    final RowType inputType =
        new RowType(
            ImmutableList.of("foo", "bar"), ImmutableList.of(new IntegerType(), new IntegerType()));
    SerdeTests.testISerializableRoundTrip(
        new HashPartitionFunctionSpec(inputType, ImmutableList.of(0)));
  }

  @Test
  public void testHashPartitionFunctionSpecWithConstants() {
    final RowType inputType =
        new RowType(ImmutableList.of("foo"), ImmutableList.of(new IntegerType()));
    try (final BufferAllocator alloc = new RootAllocator();
        final MemoryManager memoryManager = Velox4j.newMemoryManager(AllocationListener.NOOP);
        final Session session = Velox4j.newSession(memoryManager)) {
      // The constant is a vector because Velox returns every constant here as one.
      final ConstantTypedExpr constant =
          ConstantTypedExpr.create(BaseVectorTests.newSampleIntVector(session, alloc));
      SerdeTests.testISerializableRoundTrip(
          new HashPartitionFunctionSpec(
              inputType, ImmutableList.of(0), ImmutableList.of(constant)));
    }
  }

  @Test
  public void testRoundRobinPartitionFunctionSpec() {
    SerdeTests.testISerializableRoundTrip(new RoundRobinPartitionFunctionSpec());
  }
}
