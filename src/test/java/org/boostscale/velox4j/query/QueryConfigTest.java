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
package org.boostscale.velox4j.query;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.boostscale.velox4j.Velox4j;
import org.boostscale.velox4j.config.Config;
import org.boostscale.velox4j.config.ConnectorConfig;
import org.boostscale.velox4j.config.QueryConfig;
import org.boostscale.velox4j.data.BaseVectorTests;
import org.boostscale.velox4j.exception.VeloxException;
import org.boostscale.velox4j.memory.AllocationListener;
import org.boostscale.velox4j.memory.MemoryManager;
import org.boostscale.velox4j.plan.PlanNode;
import org.boostscale.velox4j.plan.ValuesNode;
import org.boostscale.velox4j.session.Session;
import org.boostscale.velox4j.test.Velox4jTests;

/**
 * Tests that a query task checks the velox4j.query.* entries of its query's config, in either
 * execution mode, when it is created.
 */
public class QueryConfigTest {
  private static MemoryManager memoryManager;
  private Session session;

  @BeforeClass
  public static void beforeClass() throws Exception {
    Velox4jTests.ensureInitialized();
    memoryManager = Velox4j.newMemoryManager(AllocationListener.NOOP);
  }

  @AfterClass
  public static void afterClass() throws Exception {
    memoryManager.close();
  }

  @Before
  public void setUp() throws Exception {
    session = Velox4j.newSession(memoryManager);
  }

  @After
  public void tearDown() throws Exception {
    session.close();
  }

  @Test
  public void testRejectsMaxDriversBelowOne() {
    final Config queryConfig =
        Config.create(
            ImmutableMap.of(QueryConfig.MAX_DRIVERS.key(), QueryConfig.MAX_DRIVERS.format(0)));
    final VeloxException e =
        Assert.assertThrows(VeloxException.class, () -> executeValuesQuery(queryConfig));
    Assert.assertTrue(
        e.getMessage(),
        e.getMessage()
            .contains(
                "Invalid value '0' for knob 'velox4j.query.maxDrivers', expected a value >= 1"));
  }

  @Test
  public void testRejectsUnknownKnob() {
    // A key with the velox4j.query. prefix must be a knob of query.knobs.toml.
    final Config queryConfig = Config.create(ImmutableMap.of("velox4j.query.maxDriver", "4"));
    final VeloxException e =
        Assert.assertThrows(VeloxException.class, () -> executeValuesQuery(queryConfig));
    Assert.assertTrue(
        e.getMessage(), e.getMessage().contains("Unknown knob 'velox4j.query.maxDriver'"));
  }

  private void executeValuesQuery(Config queryConfig) {
    final PlanNode values =
        ValuesNode.create(
            "id-1", ImmutableList.of(BaseVectorTests.newSampleRowVector(session)), false, 1);
    session.queryOps().execute(new Query(values, queryConfig, ConnectorConfig.empty()));
  }
}
