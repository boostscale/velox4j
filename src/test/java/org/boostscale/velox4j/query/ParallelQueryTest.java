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

import java.io.File;
import java.util.Iterator;
import java.util.Map;
import java.util.NoSuchElementException;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.junit.Assert;
import org.junit.Test;

import org.boostscale.velox4j.aggregate.AggregateStep;
import org.boostscale.velox4j.config.ConnectorConfig;
import org.boostscale.velox4j.config.QueryConfig;
import org.boostscale.velox4j.connector.ConnectorSplit;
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
import org.boostscale.velox4j.partition.GatherPartitionFunctionSpec;
import org.boostscale.velox4j.plan.AggregationNode;
import org.boostscale.velox4j.plan.LocalPartitionNode;
import org.boostscale.velox4j.plan.TableScanNode;
import org.boostscale.velox4j.test.ExportIteratorTests;
import org.boostscale.velox4j.test.ResourceTests;
import org.boostscale.velox4j.test.SampleQueryTests;

/**
 * Runs the query tests in PARALLEL execution mode with 4 drivers, at most {@link #maxThreads()} of
 * them at once, and tests what is particular to it: the drivers run on threads of the shared driver
 * pool.
 */
public abstract class ParallelQueryTest extends QueryTest {
  /** Returns the query's velox4j.query.maxThreads. */
  protected abstract int maxThreads();

  @Override
  protected Map<String, String> modeConfig() {
    return ImmutableMap.of(
        QueryConfig.EXECUTION_MODE.key(),
        QueryConfig.EXECUTION_MODE.format(QueryConfig.ExecutionMode.PARALLEL),
        QueryConfig.MAX_DRIVERS.key(),
        QueryConfig.MAX_DRIVERS.format(numDrivers()),
        QueryConfig.MAX_THREADS.key(),
        QueryConfig.MAX_THREADS.format(maxThreads()));
  }

  @Override
  protected int numDrivers() {
    return 4;
  }

  @Test
  public void testAggregateMultipleSplits() {
    // The scan drivers each aggregate the splits they read, so the plan gathers their partial
    // results into one final aggregation.
    final File file = NATION_FILE.file();
    final TableScanNode scanNode = newSampleTableScanNode("id-1", NATION_FILE.schema());
    final AggregationNode partialNode =
        newSampleAggregationNodeSumNationKeyByRegionKey(
            "id-2", AggregateStep.PARTIAL, "n_nationkey", scanNode);
    final LocalPartitionNode gatherNode =
        new LocalPartitionNode(
            "id-3",
            LocalPartitionNode.Type.GATHER,
            false,
            new GatherPartitionFunctionSpec(),
            ImmutableList.of(partialNode));
    final AggregationNode finalNode =
        newSampleAggregationNodeSumNationKeyByRegionKey(
            "id-4", AggregateStep.FINAL, "cnt", gatherNode);
    final Query query = new Query(finalNode, queryConfig(), ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    final ConnectorSplit split = newSampleSplit(file);
    for (int i = 0; i < 4; i++) {
      task.addSplit(scanNode.getId(), split);
    }
    task.noMoreSplits(scanNode.getId());
    final String actual = ExportIteratorTests.collectSingleVector(task).toString();
    final String expected =
        ResourceTests.readResourceAsString("query-output/tpch-aggregate-4-splits.tsv");
    Assert.assertEquals(tsvHeader(expected), tsvHeader(actual));
    Assert.assertEquals(sortedTsvRows(expected), sortedTsvRows(actual));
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
