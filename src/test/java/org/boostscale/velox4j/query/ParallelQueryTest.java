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

import java.util.Iterator;
import java.util.Map;
import java.util.NoSuchElementException;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.junit.Assert;
import org.junit.Test;

import org.boostscale.velox4j.config.ConnectorConfig;
import org.boostscale.velox4j.config.QueryConfig;
import org.boostscale.velox4j.connector.ExternalStream;
import org.boostscale.velox4j.connector.ExternalStreamConnectorSplit;
import org.boostscale.velox4j.connector.ExternalStreamTableHandle;
import org.boostscale.velox4j.connector.ExternalStreams;
import org.boostscale.velox4j.data.RowVector;
import org.boostscale.velox4j.exception.VeloxException;
import org.boostscale.velox4j.iterator.ExportIterator;
import org.boostscale.velox4j.iterator.ExportIterators;
import org.boostscale.velox4j.iterator.ImportIterator;
import org.boostscale.velox4j.iterator.ImportIterators;
import org.boostscale.velox4j.plan.TableScanNode;
import org.boostscale.velox4j.test.SampleQueryTests;

/**
 * Runs the query tests in PARALLEL execution mode with 4 drivers, and tests what is particular to
 * it: the drivers run on threads of the task's own pool.
 */
public class ParallelQueryTest extends QueryTest {
  @Override
  protected Map<String, String> modeConfig() {
    return ImmutableMap.of(
        QueryConfig.EXECUTION_MODE.key(),
        QueryConfig.EXECUTION_MODE.format(QueryConfig.ExecutionMode.PARALLEL),
        QueryConfig.MAX_DRIVERS.key(),
        QueryConfig.MAX_DRIVERS.format(numDrivers()));
  }

  @Override
  protected int numDrivers() {
    return 4;
  }

  @Test
  public void testSurfacesExceptionFromDriverThread() {
    final ImportIterator down =
        ImportIterators.fromJavaIterator(
            new Iterator<RowVector>() {
              @Override
              public boolean hasNext() {
                throw new IllegalStateException("The input failed");
              }

              @Override
              public RowVector next() {
                throw new NoSuchElementException();
              }
            });
    final ExternalStream es = session.externalStreamOps().bind(down);
    final QueryTask task = executeExternalStreamScan(es.id());
    final VeloxException e =
        Assert.assertThrows(
            VeloxException.class, () -> ExportIterators.asJavaIterator(task).hasNext());
    Assert.assertTrue(e.getMessage(), e.getMessage().contains("The input failed"));
  }

  @Test
  public void testCloseWhileBlocked() throws Exception {
    // The input never arrives, so the task is still running when it is closed.
    final ExternalStreams.BlockingQueue queue = session.externalStreamOps().newBlockingQueue();
    final QueryTask task = executeExternalStreamScan(queue.id());
    Assert.assertEquals(ExportIterator.State.BLOCKED, task.advance());
    task.close();
  }

  // Executes a scan of the external stream with this ID.
  private QueryTask executeExternalStreamScan(long streamId) {
    final TableScanNode scanNode =
        new TableScanNode(
            "id-1",
            SampleQueryTests.getSchema(),
            new ExternalStreamTableHandle("connector-external-stream"),
            ImmutableList.of());
    final Query query = new Query(scanNode, queryConfig(), ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    task.addSplit(
        scanNode.getId(), new ExternalStreamConnectorSplit("connector-external-stream", streamId));
    task.noMoreSplits(scanNode.getId());
    return task;
  }
}
