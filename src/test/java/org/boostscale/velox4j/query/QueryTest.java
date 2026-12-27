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
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.junit.*;
import org.junit.rules.TemporaryFolder;

import org.boostscale.velox4j.Velox4j;
import org.boostscale.velox4j.aggregate.Aggregate;
import org.boostscale.velox4j.aggregate.AggregateStep;
import org.boostscale.velox4j.collection.Streams;
import org.boostscale.velox4j.config.Config;
import org.boostscale.velox4j.config.ConnectorConfig;
import org.boostscale.velox4j.config.QueryConfig;
import org.boostscale.velox4j.connector.*;
import org.boostscale.velox4j.data.BaseVectorTests;
import org.boostscale.velox4j.data.RowVector;
import org.boostscale.velox4j.exception.VeloxException;
import org.boostscale.velox4j.expression.CallTypedExpr;
import org.boostscale.velox4j.expression.ConstantTypedExpr;
import org.boostscale.velox4j.expression.FieldAccessTypedExpr;
import org.boostscale.velox4j.iterator.*;
import org.boostscale.velox4j.join.JoinType;
import org.boostscale.velox4j.memory.BytesAllocationListener;
import org.boostscale.velox4j.memory.MemoryManager;
import org.boostscale.velox4j.partition.GatherPartitionFunctionSpec;
import org.boostscale.velox4j.plan.*;
import org.boostscale.velox4j.serde.Serde;
import org.boostscale.velox4j.session.Session;
import org.boostscale.velox4j.sort.SortOrder;
import org.boostscale.velox4j.test.*;
import org.boostscale.velox4j.test.dataset.TestDataFile;
import org.boostscale.velox4j.test.dataset.tpch.TpchDatasets;
import org.boostscale.velox4j.test.dataset.tpch.TpchTableName;
import org.boostscale.velox4j.type.*;
import org.boostscale.velox4j.variant.BigIntValue;
import org.boostscale.velox4j.variant.BooleanValue;
import org.boostscale.velox4j.variant.VarCharValue;
import org.boostscale.velox4j.window.BoundType;
import org.boostscale.velox4j.window.WindowFrame;
import org.boostscale.velox4j.window.WindowFunction;
import org.boostscale.velox4j.window.WindowType;
import org.boostscale.velox4j.write.TableWriteTraits;

/**
 * The query tests, which {@link SerialQueryTest} and the subclasses of {@link ParallelQueryTest}
 * run in each execution mode. A test builds each query's config with {@link #queryConfig}, which
 * holds the entries of the mode.
 */
public abstract class QueryTest {
  private static final String HIVE_CONNECTOR_ID = "connector-hive";
  protected static TestDataFile NATION_FILE;
  protected static TestDataFile REGION_FILE;
  protected static BytesAllocationListener allocationListener;
  protected static MemoryManager memoryManager;

  @Rule public final TemporaryFolder spillFolder = new TemporaryFolder();
  protected static Session session;

  /** Returns the velox4j.query.* config entries of the execution mode under test. */
  protected abstract Map<String, String> modeConfig();

  /** Returns the drivers that each pipeline runs in the execution mode under test. */
  protected abstract int numDrivers();

  /** Returns a query config that holds the entries of the mode under test. */
  protected Config queryConfig() {
    return Config.create(modeConfig());
  }

  /** Returns a query config that holds the entries of the mode under test and these. */
  protected Config queryConfig(Map<String, String> entries) {
    final Map<String, String> all = new LinkedHashMap<>(modeConfig());
    all.putAll(entries);
    return Config.create(all);
  }

  @BeforeClass
  public static void beforeClass() throws Exception {
    Velox4jTests.ensureInitialized();
    allocationListener = new BytesAllocationListener();
    memoryManager = Velox4j.newMemoryManager(allocationListener);
    NATION_FILE = TpchDatasets.get().get(TpchTableName.NATION);
    REGION_FILE = TpchDatasets.get().get(TpchTableName.REGION);
  }

  @AfterClass
  public static void afterClass() throws Exception {
    memoryManager.close();
    Assert.assertEquals(0, allocationListener.currentBytes());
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
  public void testValuesWith2Steps() {
    final PlanNode values =
        ValuesNode.create(
            "id-1", ImmutableList.of(BaseVectorTests.newSampleRowVector(session)), false, 5);
    final Query query = new Query(values, queryConfig(), ConnectorConfig.empty());
    final QueryExecutor exec = session.queryOps().createQueryExecutor(query);
    final QueryTask task = exec.execute();
    SampleQueryTests.assertIterator(task, 5);
  }

  @Test
  public void testValues() {
    final PlanNode values =
        ValuesNode.create(
            "id-1", ImmutableList.of(BaseVectorTests.newSampleRowVector(session)), false, 5);
    final Query query = new Query(values, queryConfig(), ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    SampleQueryTests.assertIterator(task, 5);
  }

  @Test
  public void testTableScan1() {
    final File file = NATION_FILE.file();
    final RowType outputType = NATION_FILE.schema();
    final TableScanNode scanNode = newSampleTableScanNode("id-1", outputType);
    final ConnectorSplit split = newSampleSplit(file);
    final Query query = new Query(scanNode, queryConfig(), ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    task.addSplit(scanNode.getId(), split);
    task.noMoreSplits(scanNode.getId());
    ExportIteratorTests.assertIterator(task)
        .assertNumRowVectors(1)
        .assertRowVectorToString(
            0, ResourceTests.readResourceAsString("query-output/tpch-table-scan-nation.tsv"))
        .run();
  }

  @Test
  public void testTableScan2() {
    final File file = REGION_FILE.file();
    final RowType outputType = REGION_FILE.schema();
    final TableScanNode scanNode = newSampleTableScanNode("id-1", outputType);
    final ConnectorSplit split = newSampleSplit(file);
    final Query query = new Query(scanNode, queryConfig(), ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    task.addSplit(scanNode.getId(), split);
    task.noMoreSplits(scanNode.getId());
    ExportIteratorTests.assertIterator(task)
        .assertNumRowVectors(1)
        .assertRowVectorToString(
            0, ResourceTests.readResourceAsString("query-output/tpch-table-scan-region.tsv"))
        .run();
  }

  @Test
  public void testTableScanCollectMultipleRowVectorsLoadInline() {
    final File file = NATION_FILE.file();
    final RowType outputType = NATION_FILE.schema();
    final TableScanNode scanNode = newSampleTableScanNode("id-1", outputType);
    final ConnectorSplit split = newSampleSplit(file);
    final int maxOutputBatchRows = 7;
    final Query query =
        new Query(
            scanNode,
            queryConfig(
                ImmutableMap.of("max_output_batch_rows", String.format("%d", maxOutputBatchRows))),
            ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    task.addSplit(scanNode.getId(), split);
    task.noMoreSplits(scanNode.getId());
    final List<RowVector> allRvs =
        Streams.fromIterator(ExportIterators.asJavaIterator(task))
            .map(v -> v.flattenedVector().asRowVector())
            .collect(Collectors.toList());
    Assert.assertTrue(allRvs.size() > 1);
    for (RowVector rv : allRvs) {
      Assert.assertTrue(rv.getSize() <= maxOutputBatchRows);
    }
    final RowVector appended =
        session.baseVectorOps().createEmpty(allRvs.get(0).getType()).asRowVector();
    for (RowVector rv : allRvs) {
      appended.append(rv);
    }
    Assert.assertEquals(
        ResourceTests.readResourceAsString("query-output/tpch-table-scan-nation.tsv"),
        appended.toString());
  }

  @Test
  public void testAggregate() {
    final File file = NATION_FILE.file();
    final RowType outputType = NATION_FILE.schema();
    final TableScanNode scanNode = newSampleTableScanNode("id-1", outputType);
    final ConnectorSplit split = newSampleSplit(file);
    final AggregationNode aggregationNode =
        newSampleAggregationNodeSumNationKeyByRegionKey(
            "id-2", AggregateStep.SINGLE, "n_nationkey", scanNode);
    final Query query = new Query(aggregationNode, queryConfig(), ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    task.addSplit(scanNode.getId(), split);
    task.noMoreSplits(scanNode.getId());
    ExportIteratorTests.assertIterator(task)
        .assertNumRowVectors(1)
        .assertRowVectorToString(
            0, ResourceTests.readResourceAsString("query-output/tpch-aggregate-1.tsv"))
        .run();
  }

  @Test
  public void testAggregateStats() {
    final File file = NATION_FILE.file();
    final RowType outputType = NATION_FILE.schema();
    final TableScanNode scanNode = newSampleTableScanNode("id-1", outputType);
    final ConnectorSplit split = newSampleSplit(file);
    final AggregationNode aggregationNode =
        newSampleAggregationNodeSumNationKeyByRegionKey(
            "id-2", AggregateStep.SINGLE, "n_nationkey", scanNode);
    final Query query = new Query(aggregationNode, queryConfig(), ConnectorConfig.empty());
    final QueryTask queryTask = session.queryOps().execute(query);
    queryTask.addSplit(scanNode.getId(), split);
    queryTask.noMoreSplits(scanNode.getId());
    ExportIteratorTests.collect(queryTask);
    final String stats = queryTask.collectStats();

    final JsonNode scanStats = operatorStats(stats, "id-1", "TableScan");
    Assert.assertEquals(numDrivers(), scanStats.get("numDrivers").asInt());
    Assert.assertEquals(1, scanStats.get("numSplits").asInt());
    Assert.assertEquals(25, scanStats.get("inputRows").asInt());

    final JsonNode aggStats = operatorStats(stats, "id-2", "Aggregation");
    Assert.assertEquals(25, aggStats.get("inputRows").asInt());
    Assert.assertEquals(5, aggStats.get("outputRows").asInt());
  }

  @Test
  public void testTableScanPreloadsSplits() {
    final File file = NATION_FILE.file();
    final TableScanNode scanNode = newSampleTableScanNode("id-1", NATION_FILE.schema());
    final Query query = new Query(scanNode, queryConfig(), ConnectorConfig.empty());
    final QueryTask queryTask = session.queryOps().execute(query);
    for (int i = 0; i < 8; i++) {
      queryTask.addSplit(scanNode.getId(), newSampleSplit(file));
    }
    queryTask.noMoreSplits(scanNode.getId());
    ExportIteratorTests.collect(queryTask);
    final JsonNode scanStats = operatorStats(queryTask.collectStats(), "id-1", "TableScan");
    Assert.assertEquals(8 * 25, scanStats.get("outputRows").asInt());
    Assert.assertTrue(scanStats.get("customStats").has("preloadedSplits"));
  }

  @Test
  public void testExternalStreamFromJavaIterator() {
    final String json = SampleQueryTests.readQueryJson();
    final ExportIterator sampleIn = session.queryOps().execute(Serde.fromJson(json, Query.class));
    final ImportIterator down =
        ImportIterators.fromJavaIterator(ExportIterators.asJavaIterator(sampleIn));
    final ExternalStream es = session.externalStreamOps().bind(down);
    final TableScanNode scanNode =
        new TableScanNode(
            "id-1",
            SampleQueryTests.getSchema(),
            new ExternalStreamTableHandle("connector-external-stream"),
            ImmutableList.of());
    final ConnectorSplit split =
        new ExternalStreamConnectorSplit("connector-external-stream", es.id());
    final Query query = new Query(scanNode, queryConfig(), ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    task.addSplit(scanNode.getId(), split);
    task.noMoreSplits(scanNode.getId());
    SampleQueryTests.assertIterator(task);
  }

  @Test
  public void testExternalStreamFromEmptyJavaIterator() {
    final ImportIterator down = ImportIterators.fromJavaIterator(Collections.emptyIterator());
    final ExternalStream es = session.externalStreamOps().bind(down);
    final TableScanNode scanNode =
        new TableScanNode(
            "id-1",
            SampleQueryTests.getSchema(),
            new ExternalStreamTableHandle("connector-external-stream"),
            ImmutableList.of());
    final ConnectorSplit split =
        new ExternalStreamConnectorSplit("connector-external-stream", es.id());
    final Query query = new Query(scanNode, queryConfig(), ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    task.addSplit(scanNode.getId(), split);
    task.noMoreSplits(scanNode.getId());
    ExportIteratorTests.assertIterator(task).assertNumRowVectors(0).run();
  }

  @Test
  public void testBlockingQueue() {
    final ExternalStreams.BlockingQueue queue = session.externalStreamOps().newBlockingQueue();
    final TableScanNode scanNode =
        new TableScanNode(
            "id-1",
            SampleQueryTests.getSchema(),
            new ExternalStreamTableHandle("connector-external-stream"),
            ImmutableList.of());
    final ConnectorSplit split =
        new ExternalStreamConnectorSplit("connector-external-stream", queue.id());
    final Query query = new Query(scanNode, queryConfig(), ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    task.addSplit(scanNode.getId(), split);
    task.noMoreSplits(scanNode.getId());
    final RowVector rv = BaseVectorTests.newSampleRowVector(session);

    // No input added, the up-iterator is considered blocked.
    Assert.assertThrows(VeloxException.class, task::get);
    Assert.assertEquals(ExportIterator.State.BLOCKED, task.advance());
    Assert.assertEquals(ExportIterator.State.BLOCKED, task.advance());

    // Add one input.
    queue.put(rv);
    task.waitFor();
    Assert.assertEquals(ExportIterator.State.AVAILABLE, task.advance());
    Assert.assertThrows(VeloxException.class, task::advance);
    BaseVectorTests.assertEquals(rv, task.get());
    Assert.assertThrows(VeloxException.class, task::get);
    Assert.assertEquals(ExportIterator.State.BLOCKED, task.advance());
    Assert.assertEquals(ExportIterator.State.BLOCKED, task.advance());

    // Add multiple inputs at a time.
    queue.put(rv);
    queue.put(rv);
    task.waitFor();
    Assert.assertThrows(VeloxException.class, task::waitFor);
    Assert.assertEquals(ExportIterator.State.AVAILABLE, task.advance());
    Assert.assertThrows(VeloxException.class, task::advance);
    BaseVectorTests.assertEquals(rv, task.get());
    Assert.assertThrows(VeloxException.class, task::get);
    Assert.assertEquals(ExportIterator.State.AVAILABLE, task.advance());
    Assert.assertThrows(VeloxException.class, task::advance);
    BaseVectorTests.assertEquals(rv, task.get());
    Assert.assertThrows(VeloxException.class, task::get);
    Assert.assertEquals(ExportIterator.State.BLOCKED, task.advance());
    Assert.assertEquals(ExportIterator.State.BLOCKED, task.advance());
  }

  @Test
  public void testBlockingQueueNoMoreInput() throws InterruptedException {
    final ExternalStreams.BlockingQueue queue = session.externalStreamOps().newBlockingQueue();
    final TableScanNode scanNode =
        new TableScanNode(
            "id-1",
            SampleQueryTests.getSchema(),
            new ExternalStreamTableHandle("connector-external-stream"),
            ImmutableList.of());
    final ConnectorSplit split =
        new ExternalStreamConnectorSplit("connector-external-stream", queue.id());
    final Query query = new Query(scanNode, queryConfig(), ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    task.addSplit(scanNode.getId(), split);
    task.noMoreSplits(scanNode.getId());
    final RowVector rv = BaseVectorTests.newSampleRowVector(session);

    // No input added, the up-iterator is considered blocked.
    Assert.assertThrows(VeloxException.class, task::get);
    Assert.assertEquals(ExportIterator.State.BLOCKED, task.advance());
    Assert.assertEquals(ExportIterator.State.BLOCKED, task.advance());

    // Add one input.
    queue.put(rv);
    task.waitFor();
    Assert.assertEquals(ExportIterator.State.AVAILABLE, task.advance());
    Assert.assertThrows(VeloxException.class, task::advance);
    BaseVectorTests.assertEquals(rv, task.get());
    Assert.assertThrows(VeloxException.class, task::get);
    Assert.assertEquals(ExportIterator.State.BLOCKED, task.advance());
    Assert.assertEquals(ExportIterator.State.BLOCKED, task.advance());

    // Add another input, then signal no-more-input.
    queue.put(rv);
    queue.noMoreInput();
    task.waitFor();
    Assert.assertEquals(ExportIterator.State.AVAILABLE, task.advance());
    Assert.assertThrows(VeloxException.class, task::advance);
    BaseVectorTests.assertEquals(rv, task.get());
    // A parallel task finishes on its driver's thread, after this one took the last vector.
    task.waitFor();
    Assert.assertEquals(ExportIterator.State.FINISHED, task.advance());
    Assert.assertThrows(VeloxException.class, task::get);
  }

  @Test
  public void testBlockingQueueNoMoreInputTwoThreads() throws InterruptedException {
    final ExternalStreams.BlockingQueue queue = session.externalStreamOps().newBlockingQueue();
    final TableScanNode scanNode =
        new TableScanNode(
            "id-1",
            SampleQueryTests.getSchema(),
            new ExternalStreamTableHandle("connector-external-stream"),
            ImmutableList.of());
    final ConnectorSplit split =
        new ExternalStreamConnectorSplit("connector-external-stream", queue.id());
    final Query query = new Query(scanNode, queryConfig(), ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    task.addSplit(scanNode.getId(), split);
    task.noMoreSplits(scanNode.getId());

    final Thread consumer =
        TestThreads.newTestThread(
            () -> {
              while (true) {
                final ExportIterator.State state = task.advance();
                if (state == ExportIterator.State.BLOCKED) {
                  task.waitFor();
                  continue;
                }
                Assert.assertEquals(ExportIterator.State.FINISHED, state);
                Assert.assertThrows(VeloxException.class, task::get);
                break;
              }
            });
    consumer.start();

    Thread.sleep(500L);
    queue.noMoreInput();
    consumer.join();
  }

  @Test
  public void testBlockingQueueWithInfiniteIteratorOut() throws Exception {
    final ExternalStreams.BlockingQueue queue = session.externalStreamOps().newBlockingQueue();
    final TableScanNode scanNode =
        new TableScanNode(
            "id-1",
            SampleQueryTests.getSchema(),
            new ExternalStreamTableHandle("connector-external-stream"),
            ImmutableList.of());
    final ConnectorSplit split =
        new ExternalStreamConnectorSplit("connector-external-stream", queue.id());
    final Query query = new Query(scanNode, queryConfig(), ConnectorConfig.empty());

    final InfiniteIterator<RowVector> out;
    final RowVector rv = BaseVectorTests.newSampleRowVector(session);

    {
      final QueryTask task = session.queryOps().execute(query);
      task.addSplit(scanNode.getId(), split);
      task.noMoreSplits(scanNode.getId());
      out = ExportIterators.asInfiniteIterator(task);
    }

    // No input added, the iterator is not available.
    Assert.assertThrows(VeloxException.class, out::get);
    Assert.assertFalse(out.available());
    Assert.assertFalse(out.available());

    // Add one input.
    queue.put(rv);
    Assert.assertThrows(VeloxException.class, out::get);
    out.waitFor();
    out.waitFor();
    Assert.assertTrue(out.available());
    BaseVectorTests.assertEquals(rv, out.get());
    Assert.assertThrows(VeloxException.class, out::get);
    Assert.assertFalse(out.available());
    Assert.assertFalse(out.available());

    // Add multiple inputs at a time.
    queue.put(rv);
    queue.put(rv);
    Assert.assertThrows(VeloxException.class, out::get);
    out.waitFor();
    Assert.assertTrue(out.available());
    Assert.assertTrue(out.available());
    out.waitFor();
    BaseVectorTests.assertEquals(rv, out.get());
    Assert.assertThrows(VeloxException.class, out::get);
    out.waitFor();
    Assert.assertTrue(out.available());
    Assert.assertTrue(out.available());
    out.waitFor();
    BaseVectorTests.assertEquals(rv, out.get());
    Assert.assertThrows(VeloxException.class, out::get);
    Assert.assertFalse(out.available());
    Assert.assertFalse(out.available());

    // Async wait.
    final Thread asyncWaiter =
        TestThreads.newTestThread(
            new Runnable() {
              @Override
              public void run() {
                out.waitFor();
                Assert.assertTrue(out.available());
                BaseVectorTests.assertEquals(rv, out.get());
                Assert.assertFalse(out.available());
              }
            });
    asyncWaiter.start();
    Thread.sleep(500L);
    queue.put(rv);
    asyncWaiter.join();
  }

  @Test
  public void testBlockingQueueTwoThreads() throws InterruptedException {
    final ExternalStreams.BlockingQueue queue = session.externalStreamOps().newBlockingQueue();
    final TableScanNode scanNode =
        new TableScanNode(
            "id-1",
            SampleQueryTests.getSchema(),
            new ExternalStreamTableHandle("connector-external-stream"),
            ImmutableList.of());
    final ConnectorSplit split =
        new ExternalStreamConnectorSplit("connector-external-stream", queue.id());
    final Query query = new Query(scanNode, queryConfig(), ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    task.addSplit(scanNode.getId(), split);
    task.noMoreSplits(scanNode.getId());
    final RowVector rv = BaseVectorTests.newSampleRowVector(session);

    final Object control = new Object();

    // No input added, the up-iterator is considered blocked.
    Assert.assertThrows(VeloxException.class, task::get);
    Assert.assertEquals(ExportIterator.State.BLOCKED, task.advance());
    Assert.assertEquals(ExportIterator.State.BLOCKED, task.advance());

    final Thread testThread =
        TestThreads.newTestThread(
            () -> {
              try {
                synchronized (control) {
                  // Signals the main thread to add one input after 500ms.
                  control.notifyAll();
                  control.wait();

                  // The wait calls should not throw.
                  task.waitFor();
                  Assert.assertThrows(VeloxException.class, task::waitFor);
                  Assert.assertEquals(ExportIterator.State.AVAILABLE, task.advance());
                  Assert.assertThrows(VeloxException.class, task::advance);
                  BaseVectorTests.assertEquals(rv, task.get());
                  Assert.assertThrows(VeloxException.class, task::get);
                  Assert.assertEquals(ExportIterator.State.BLOCKED, task.advance());
                  Assert.assertEquals(ExportIterator.State.BLOCKED, task.advance());

                  // Signals the main thread to add two inputs after 500ms.
                  control.notifyAll();
                  control.wait();

                  // The wait calls should not throw.
                  task.waitFor();
                  Assert.assertThrows(VeloxException.class, task::waitFor);
                  Assert.assertEquals(ExportIterator.State.AVAILABLE, task.advance());
                  Assert.assertThrows(VeloxException.class, task::advance);
                  BaseVectorTests.assertEquals(rv, task.get());
                  Assert.assertThrows(VeloxException.class, task::get);
                  Assert.assertEquals(ExportIterator.State.AVAILABLE, task.advance());
                  Assert.assertThrows(VeloxException.class, task::advance);
                  BaseVectorTests.assertEquals(rv, task.get());
                  Assert.assertThrows(VeloxException.class, task::get);
                  Assert.assertEquals(ExportIterator.State.BLOCKED, task.advance());
                  Assert.assertEquals(ExportIterator.State.BLOCKED, task.advance());

                  // Signals the main thread that the test has passed.
                  control.notifyAll();
                }
              } catch (InterruptedException e) {
                throw new RuntimeException(e);
              }
            });

    synchronized (control) {
      // This makes sure test thread starts processing after control.wait().
      testThread.start();
      control.wait();

      // Add one input after 1s.
      TestThreads.newTestThread(
              () -> {
                try {
                  Thread.sleep(500L);
                  queue.put(rv);
                } catch (InterruptedException e) {
                  throw new RuntimeException(e);
                }
              })
          .start();

      // Signals the test thread to start checking the output.
      control.notifyAll();
      control.wait();

      // Add two inputs at a time after 1s.
      TestThreads.newTestThread(
              () -> {
                try {
                  Thread.sleep(500L);
                  queue.put(rv);
                  queue.put(rv);
                } catch (InterruptedException e) {
                  throw new RuntimeException(e);
                }
              })
          .start();

      // Signals the test thread to start checking the output.
      control.notifyAll();
      control.wait();
    }

    testThread.join();
  }

  @Test
  public void testBlockingQueueWithInputFiltered() throws InterruptedException {
    final ExternalStreams.BlockingQueue queue = session.externalStreamOps().newBlockingQueue();
    final TableScanNode scanNode =
        new TableScanNode(
            "id-1",
            SampleQueryTests.getSchema(),
            new ExternalStreamTableHandle("connector-external-stream"),
            ImmutableList.of());
    final FilterNode filterNode =
        new FilterNode(
            "id-2",
            ImmutableList.of(scanNode),
            ConstantTypedExpr.create(new BooleanType(), new BooleanValue(false)));
    final ConnectorSplit split =
        new ExternalStreamConnectorSplit("connector-external-stream", queue.id());
    final Query query = new Query(filterNode, queryConfig(), ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    task.addSplit(scanNode.getId(), split);
    task.noMoreSplits(scanNode.getId());
    final RowVector rv = BaseVectorTests.newSampleRowVector(session);

    // No input added, the up-iterator is considered blocked.
    Assert.assertThrows(VeloxException.class, task::get);
    Assert.assertEquals(ExportIterator.State.BLOCKED, task.advance());
    Assert.assertEquals(ExportIterator.State.BLOCKED, task.advance());

    // Add one input.
    queue.put(rv);
    Thread.sleep(500L);
    Assert.assertEquals(ExportIterator.State.BLOCKED, task.advance());
    Assert.assertEquals(ExportIterator.State.BLOCKED, task.advance());

    // Add multiple inputs at a time.
    queue.put(rv);
    queue.put(rv);
    Thread.sleep(500L);
    Assert.assertEquals(ExportIterator.State.BLOCKED, task.advance());
    Assert.assertEquals(ExportIterator.State.BLOCKED, task.advance());
  }

  @Test
  public void testProject() {
    final File file = NATION_FILE.file();
    final RowType outputType = NATION_FILE.schema();
    final TableScanNode scanNode = newSampleTableScanNode("id-1", outputType);
    final ConnectorSplit split = newSampleSplit(file);
    final ProjectNode projectNode =
        new ProjectNode(
            "id-2",
            ImmutableList.of(scanNode),
            ImmutableList.of("n_nationkey", "n_comment"),
            ImmutableList.of(
                FieldAccessTypedExpr.create(new BigIntType(), "n_nationkey"),
                FieldAccessTypedExpr.create(new VarCharType(), "n_comment")));
    final Query query = new Query(projectNode, queryConfig(), ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    task.addSplit(scanNode.getId(), split);
    task.noMoreSplits(scanNode.getId());
    ExportIteratorTests.assertIterator(task)
        .assertNumRowVectors(1)
        .assertRowVectorToString(
            0, ResourceTests.readResourceAsString("query-output/tpch-project-1.tsv"))
        .run();
  }

  @Test
  public void testFilter() {
    final File file = NATION_FILE.file();
    final RowType outputType = NATION_FILE.schema();
    final TableScanNode scanNode = newSampleTableScanNode("id-1", outputType);
    final ConnectorSplit split = newSampleSplit(file);
    final FilterNode filterNode =
        new FilterNode(
            "id-2",
            ImmutableList.of(scanNode),
            new CallTypedExpr(
                new BooleanType(),
                ImmutableList.of(
                    FieldAccessTypedExpr.create(new BigIntType(), "n_regionkey"),
                    ConstantTypedExpr.create(new BigIntType(), new BigIntValue(3L))),
                "greaterthanorequal"));
    final Query query = new Query(filterNode, queryConfig(), ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    task.addSplit(scanNode.getId(), split);
    task.noMoreSplits(scanNode.getId());
    ExportIteratorTests.assertIterator(task)
        .assertNumRowVectors(1)
        .assertRowVectorToString(
            0, ResourceTests.readResourceAsString("query-output/tpch-filter-1.tsv"))
        .run();
  }

  @Test
  public void testHashJoin() {
    final File nationFile = NATION_FILE.file();
    final RowType nationOutputType = NATION_FILE.schema();
    final File regionFile = REGION_FILE.file();
    final RowType regionOutputType = REGION_FILE.schema();
    final TableScanNode nationScanNode = newSampleTableScanNode("id-1", nationOutputType);
    final TableScanNode regionScanNode = newSampleTableScanNode("id-2", regionOutputType);
    final ConnectorSplit nationSplit = newSampleSplit(nationFile);
    final ConnectorSplit regionSplit = newSampleSplit(regionFile);
    final HashJoinNode hashJoinNode =
        new HashJoinNode(
            "id-3",
            JoinType.LEFT,
            ImmutableList.of(FieldAccessTypedExpr.create(new BigIntType(), "n_regionkey")),
            ImmutableList.of(FieldAccessTypedExpr.create(new BigIntType(), "r_regionkey")),
            null,
            nationScanNode,
            regionScanNode,
            new RowType(
                ImmutableList.of("n_nationkey", "n_name", "r_regionkey", "r_name"),
                ImmutableList.of(
                    new BigIntType(), new VarCharType(), new BigIntType(), new VarCharType())),
            false,
            false,
            false);
    final Query query = new Query(hashJoinNode, queryConfig(), ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    task.addSplit(nationScanNode.getId(), nationSplit);
    task.addSplit(regionScanNode.getId(), regionSplit);
    task.noMoreSplits(nationScanNode.getId());
    task.noMoreSplits(regionScanNode.getId());
    ExportIteratorTests.assertIterator(task)
        .assertNumRowVectors(1)
        .assertRowVectorToString(
            0, ResourceTests.readResourceAsString("query-output/tpch-join-1.tsv"))
        .run();
  }

  @Test
  public void testNestedLoopJoin() {
    final TableScanNode nationScanNode = newSampleTableScanNode("id-1", NATION_FILE.schema());
    final TableScanNode regionScanNode = newSampleTableScanNode("id-2", REGION_FILE.schema());
    // The rows of testHashJoin, by a condition instead of keys.
    final NestedLoopJoinNode nestedLoopJoinNode =
        new NestedLoopJoinNode(
            "id-3",
            JoinType.INNER,
            new CallTypedExpr(
                new BooleanType(),
                ImmutableList.of(
                    FieldAccessTypedExpr.create(new BigIntType(), "n_regionkey"),
                    FieldAccessTypedExpr.create(new BigIntType(), "r_regionkey")),
                "equalto"),
            nationScanNode,
            regionScanNode,
            new RowType(
                ImmutableList.of("n_nationkey", "n_name", "r_regionkey", "r_name"),
                ImmutableList.of(
                    new BigIntType(), new VarCharType(), new BigIntType(), new VarCharType())));
    final Query query = new Query(nestedLoopJoinNode, queryConfig(), ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    task.addSplit(nationScanNode.getId(), newSampleSplit(NATION_FILE.file()));
    task.addSplit(regionScanNode.getId(), newSampleSplit(REGION_FILE.file()));
    task.noMoreSplits(nationScanNode.getId());
    task.noMoreSplits(regionScanNode.getId());
    ExportIteratorTests.assertIterator(task)
        .assertNumRowVectors(1)
        .assertRowVectorToString(
            0, ResourceTests.readResourceAsString("query-output/tpch-join-1.tsv"))
        .run();
  }

  @Test
  public void testHashJoinRightAnti() {
    final TableScanNode regionScanNode = newSampleTableScanNode("id-1", REGION_FILE.schema());
    final TableScanNode nationScanNode = newSampleTableScanNode("id-2", NATION_FILE.schema());
    // Returns the nations whose key is no region's key: regions 0 to 4 match nations 0 to 4.
    final HashJoinNode hashJoinNode =
        new HashJoinNode(
            "id-3",
            JoinType.RIGHT_ANTI,
            ImmutableList.of(FieldAccessTypedExpr.create(new BigIntType(), "r_regionkey")),
            ImmutableList.of(FieldAccessTypedExpr.create(new BigIntType(), "n_nationkey")),
            null,
            regionScanNode,
            nationScanNode,
            new RowType(
                ImmutableList.of("n_nationkey", "n_name"),
                ImmutableList.of(new BigIntType(), new VarCharType())),
            false,
            false,
            false);
    final Query query = new Query(hashJoinNode, queryConfig(), ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    task.addSplit(regionScanNode.getId(), newSampleSplit(REGION_FILE.file()));
    task.addSplit(nationScanNode.getId(), newSampleSplit(NATION_FILE.file()));
    task.noMoreSplits(regionScanNode.getId());
    task.noMoreSplits(nationScanNode.getId());
    ExportIteratorTests.assertIterator(task)
        .assertNumRowVectors(1)
        .assertRowVectorToString(
            0, ResourceTests.readResourceAsString("query-output/tpch-join-right-anti-1.tsv"))
        .run();
  }

  @Test
  public void testOrderBy() {
    final File file = NATION_FILE.file();
    final RowType outputType = NATION_FILE.schema();
    final TableScanNode scanNode = newSampleTableScanNode("id-1", outputType);
    final ConnectorSplit split = newSampleSplit(file);
    final OrderByNode orderByNode =
        new OrderByNode(
            "id-2",
            ImmutableList.of(scanNode),
            ImmutableList.of(
                FieldAccessTypedExpr.create(new BigIntType(), "n_regionkey"),
                FieldAccessTypedExpr.create(new BigIntType(), "n_nationkey")),
            ImmutableList.of(new SortOrder(true, false), new SortOrder(false, false)),
            false);
    final Query query = new Query(orderByNode, queryConfig(), ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    task.addSplit(scanNode.getId(), split);
    task.noMoreSplits(scanNode.getId());
    ExportIteratorTests.assertIterator(task)
        .assertNumRowVectors(1)
        .assertRowVectorToString(
            0, ResourceTests.readResourceAsString("query-output/tpch-orderby-1.tsv"))
        .run();
  }

  @Test
  public void testLocalMerge() {
    final File file = NATION_FILE.file();
    final RowType outputType = NATION_FILE.schema();
    final TableScanNode scanNode = newSampleTableScanNode("id-1", outputType);
    final List<FieldAccessTypedExpr> sortingKeys =
        ImmutableList.of(
            FieldAccessTypedExpr.create(new BigIntType(), "n_regionkey"),
            FieldAccessTypedExpr.create(new BigIntType(), "n_nationkey"));
    final List<SortOrder> sortingOrders =
        ImmutableList.of(new SortOrder(true, false), new SortOrder(false, false));
    final OrderByNode orderByNode =
        new OrderByNode("id-2", ImmutableList.of(scanNode), sortingKeys, sortingOrders, true);
    final LocalMergeNode localMergeNode =
        new LocalMergeNode("id-3", ImmutableList.of(orderByNode), sortingKeys, sortingOrders);
    final Query query = new Query(localMergeNode, queryConfig(), ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    // Two splits, so that in parallel mode two drivers each sort a copy of the table.
    task.addSplit(scanNode.getId(), newSampleSplit(file));
    task.addSplit(scanNode.getId(), newSampleSplit(file));
    task.noMoreSplits(scanNode.getId());
    ExportIteratorTests.assertIterator(task)
        .assertRowVectorsToString(
            ResourceTests.readResourceAsString("query-output/tpch-local-merge-1.tsv"))
        .run();
  }

  @Test
  public void testShrinkSpills() throws IOException {
    // Feeds two copies of the nation table to an order-by, and frees all memory once the
    // order-by has the first copy, from the driver that reads the second one.
    final File file = NATION_FILE.file();
    final TableScanNode sourceScanNode = newSampleTableScanNode("id-1", NATION_FILE.schema());
    final QueryTask sourceTask =
        session
            .queryOps()
            .execute(new Query(sourceScanNode, queryConfig(), ConnectorConfig.empty()));
    sourceTask.addSplit(sourceScanNode.getId(), newSampleSplit(file));
    sourceTask.addSplit(sourceScanNode.getId(), newSampleSplit(file));
    sourceTask.noMoreSplits(sourceScanNode.getId());
    final Iterator<RowVector> source = ExportIterators.asJavaIterator(sourceTask);
    final long[] shrunkBytes = {-1};
    final ImportIterator down =
        ImportIterators.fromJavaIterator(
            new Iterator<RowVector>() {
              private int numReturned = 0;

              @Override
              public boolean hasNext() {
                if (numReturned == 1 && shrunkBytes[0] < 0) {
                  shrunkBytes[0] = memoryManager.shrink(0);
                }
                return source.hasNext();
              }

              @Override
              public RowVector next() {
                numReturned++;
                return source.next();
              }
            });
    final ExternalStream es = session.externalStreamOps().bind(down);
    final TableScanNode scanNode =
        new TableScanNode(
            "id-1",
            NATION_FILE.schema(),
            new ExternalStreamTableHandle("connector-external-stream"),
            ImmutableList.of());
    final OrderByNode orderByNode =
        new OrderByNode(
            "id-2",
            ImmutableList.of(scanNode),
            ImmutableList.of(
                FieldAccessTypedExpr.create(new BigIntType(), "n_regionkey"),
                FieldAccessTypedExpr.create(new BigIntType(), "n_nationkey")),
            ImmutableList.of(new SortOrder(true, false), new SortOrder(false, false)),
            false);
    final Config config =
        queryConfig(
            ImmutableMap.of(
                "spill_enabled",
                "true",
                QueryConfig.SPILL_DIRECTORY.key(),
                spillFolder.newFolder().getPath()));
    final QueryTask task =
        session.queryOps().execute(new Query(orderByNode, config, ConnectorConfig.empty()));
    task.addSplit(
        scanNode.getId(), new ExternalStreamConnectorSplit("connector-external-stream", es.id()));
    task.noMoreSplits(scanNode.getId());
    ExportIteratorTests.assertIterator(task)
        .assertRowVectorsToString(
            ResourceTests.readResourceAsString("query-output/tpch-local-merge-1.tsv"))
        .run();
    Assert.assertTrue(shrunkBytes[0] > 0);
    Assert.assertTrue(
        operatorStats(task.collectStats(), "id-2", "OrderBy").get("spilledBytes").asLong() > 0);
  }

  @Test
  public void testTopN() {
    final File file = NATION_FILE.file();
    final RowType outputType = NATION_FILE.schema();
    final TableScanNode scanNode = newSampleTableScanNode("id-1", outputType);
    final List<FieldAccessTypedExpr> sortingKeys =
        ImmutableList.of(
            FieldAccessTypedExpr.create(new BigIntType(), "n_regionkey"),
            FieldAccessTypedExpr.create(new BigIntType(), "n_nationkey"));
    final List<SortOrder> sortingOrders =
        ImmutableList.of(new SortOrder(true, false), new SortOrder(false, false));
    final TopNNode topNNode =
        new TopNNode("id-2", ImmutableList.of(scanNode), sortingKeys, sortingOrders, 5, true);
    final LocalMergeNode localMergeNode =
        new LocalMergeNode("id-3", ImmutableList.of(topNNode), sortingKeys, sortingOrders);
    final LimitNode limitNode =
        new LimitNode("id-4", ImmutableList.of(localMergeNode), 0, 5, false);
    final Query query = new Query(limitNode, queryConfig(), ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    // Two splits, so that in parallel mode two drivers each keep the first 5 rows of a copy.
    task.addSplit(scanNode.getId(), newSampleSplit(file));
    task.addSplit(scanNode.getId(), newSampleSplit(file));
    task.noMoreSplits(scanNode.getId());
    ExportIteratorTests.assertIterator(task)
        .assertRowVectorsToString(
            ResourceTests.readResourceAsString("query-output/tpch-topn-1.tsv"))
        .run();
  }

  @Test
  public void testLimit() {
    final File file = NATION_FILE.file();
    final RowType outputType = NATION_FILE.schema();
    final TableScanNode scanNode = newSampleTableScanNode("id-1", outputType);
    final ConnectorSplit split = newSampleSplit(file);
    final LimitNode limitNode = new LimitNode("id-2", ImmutableList.of(scanNode), 5, 3, false);
    final Query query = new Query(limitNode, queryConfig(), ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    task.addSplit(scanNode.getId(), split);
    task.noMoreSplits(scanNode.getId());
    ExportIteratorTests.assertIterator(task)
        .assertNumRowVectors(1)
        .assertRowVectorToString(
            0, ResourceTests.readResourceAsString("query-output/tpch-limit-1.tsv"))
        .run();
  }

  @Test
  public void testUnnest() {
    final File file = NATION_FILE.file();
    final RowType outputType = NATION_FILE.schema();
    final TableScanNode scanNode = newSampleTableScanNode("id-1", outputType);
    // Each nation with the array [n_regionkey, n_regionkey].
    final FieldAccessTypedExpr regionKey =
        FieldAccessTypedExpr.create(new BigIntType(), "n_regionkey");
    final ProjectNode projectNode =
        new ProjectNode(
            "id-2",
            ImmutableList.of(scanNode),
            ImmutableList.of("n_nationkey", "regions"),
            ImmutableList.of(
                FieldAccessTypedExpr.create(new BigIntType(), "n_nationkey"),
                new CallTypedExpr(
                    ArrayType.create(new BigIntType()),
                    ImmutableList.of(regionKey, regionKey),
                    "array")));
    final UnnestNode unnestNode =
        new UnnestNode(
            "id-3",
            ImmutableList.of(FieldAccessTypedExpr.create(new BigIntType(), "n_nationkey")),
            ImmutableList.of(
                FieldAccessTypedExpr.create(ArrayType.create(new BigIntType()), "regions")),
            ImmutableList.of("region"),
            null,
            null,
            ImmutableList.of(projectNode));
    final QueryTask task =
        session.queryOps().execute(new Query(unnestNode, queryConfig(), ConnectorConfig.empty()));
    task.addSplit(scanNode.getId(), newSampleSplit(file));
    task.noMoreSplits(scanNode.getId());
    // Each nation twice, with its region key.
    ExportIteratorTests.assertIterator(task)
        .assertNumRowVectors(1)
        .assertRowVectorToString(
            0, ResourceTests.readResourceAsString("query-output/tpch-unnest-1.tsv"))
        .run();
  }

  @Test
  public void testLocalPartitionGather() {
    final File file = NATION_FILE.file();
    final RowType outputType = NATION_FILE.schema();
    final TableScanNode scanNode1 = newSampleTableScanNode("id-1", outputType);
    final TableScanNode scanNode2 = newSampleTableScanNode("id-2", outputType);
    final ConnectorSplit split1 = newSampleSplit(file);
    final ConnectorSplit split2 = newSampleSplit(file);
    final LocalPartitionNode localPartitionNode =
        new LocalPartitionNode(
            "id-3",
            LocalPartitionNode.Type.GATHER,
            false,
            new GatherPartitionFunctionSpec(),
            ImmutableList.of(scanNode1, scanNode2));
    final Query query = new Query(localPartitionNode, queryConfig(), ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    task.addSplit(scanNode1.getId(), split1);
    task.noMoreSplits(scanNode1.getId());
    task.addSplit(scanNode2.getId(), split2);
    task.noMoreSplits(scanNode2.getId());

    ExportIteratorTests.assertIterator(task)
        .assertNumRowVectors(2)
        .assertRowVectorsToString(
            ResourceTests.readResourceAsString("query-output/tpch-local-partition-gather-1.tsv"))
        .run();
  }

  @Test
  public void testWindow() {

    final File file = NATION_FILE.file();
    final RowType outputType = NATION_FILE.schema();
    final TableScanNode scanNode = newSampleTableScanNode("id-1", outputType);
    final ConnectorSplit split = newSampleSplit(file);

    final WindowNode windowNode =
        new WindowNode(
            "id-2",
            ImmutableList.of(FieldAccessTypedExpr.create(new BigIntType(), "n_regionkey")),
            ImmutableList.of(FieldAccessTypedExpr.create(new BigIntType(), "n_nationkey")),
            ImmutableList.of(new SortOrder(false, true)),
            ImmutableList.of("row_num"),
            ImmutableList.of(
                new WindowFunction(
                    new CallTypedExpr(new IntegerType(), ImmutableList.of(), "row_number"),
                    new WindowFrame(
                        WindowType.RANGE,
                        BoundType.UNBOUNDED_PRECEDING,
                        null,
                        BoundType.CURRENT_ROW,
                        null),
                    false)),
            false,
            ImmutableList.of(scanNode));

    final Query query = new Query(windowNode, queryConfig(), ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    task.addSplit(scanNode.getId(), split);
    task.noMoreSplits(scanNode.getId());
    ExportIteratorTests.assertIterator(task)
        .assertNumRowVectors(1)
        .assertRowVectorToString(
            0, ResourceTests.readResourceAsString("query-output/tpch-window-1.tsv"))
        .run();
  }

  @Test
  public void testTopNRowNumber() {
    final File file = NATION_FILE.file();
    final RowType outputType = NATION_FILE.schema();
    final TableScanNode scanNode = newSampleTableScanNode("id-1", outputType);
    final TopNRowNumberNode topNRowNumberNode =
        new TopNRowNumberNode(
            "id-2",
            ImmutableList.of(scanNode),
            TopNRowNumberNode.RankFunction.ROW_NUMBER,
            ImmutableList.of(FieldAccessTypedExpr.create(new BigIntType(), "n_regionkey")),
            ImmutableList.of(FieldAccessTypedExpr.create(new BigIntType(), "n_nationkey")),
            ImmutableList.of(new SortOrder(false, true)),
            "row_num",
            2,
            false);
    final Query query = new Query(topNRowNumberNode, queryConfig(), ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    task.addSplit(scanNode.getId(), newSampleSplit(file));
    task.noMoreSplits(scanNode.getId());
    ExportIteratorTests.assertIterator(task)
        .assertNumRowVectors(1)
        .assertRowVectorToString(
            0, ResourceTests.readResourceAsString("query-output/tpch-topn-row-number-1.tsv"))
        .run();
  }

  @Test
  public void testExpand() {
    final File file = NATION_FILE.file();
    final RowType outputType = NATION_FILE.schema();
    final TableScanNode scanNode = newSampleTableScanNode("id-1", outputType);
    final FieldAccessTypedExpr regionKey =
        FieldAccessTypedExpr.create(new BigIntType(), "n_regionkey");
    final FieldAccessTypedExpr name = FieldAccessTypedExpr.create(new VarCharType(), "n_name");
    // As Spark's ROLLUP(n_regionkey, n_name): each row by both keys, then by the region alone.
    final ExpandNode expandNode =
        new ExpandNode(
            "id-2",
            ImmutableList.of(scanNode),
            ImmutableList.of(
                ImmutableList.of(
                    regionKey,
                    name,
                    ConstantTypedExpr.create(new BigIntType(), new BigIntValue(0L))),
                ImmutableList.of(
                    regionKey,
                    ConstantTypedExpr.create(new VarCharType(), new VarCharValue(null)),
                    ConstantTypedExpr.create(new BigIntType(), new BigIntValue(1L)))),
            ImmutableList.of("n_regionkey", "n_name", "gid"));
    final Query query = new Query(expandNode, queryConfig(), ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    task.addSplit(scanNode.getId(), newSampleSplit(file));
    task.noMoreSplits(scanNode.getId());
    ExportIteratorTests.assertIterator(task)
        .assertRowVectorsToString(
            ResourceTests.readResourceAsString("query-output/tpch-expand-1.tsv"))
        .run();
  }

  @Test
  public void testDeepPlan() {
    // 200 filters that keep every row, so 400 levels of JSON.
    final TableScanNode scanNode = newSampleTableScanNode("id-0", NATION_FILE.schema());
    PlanNode node = scanNode;
    for (int i = 1; i <= 200; i++) {
      node =
          new FilterNode(
              "id-" + i,
              ImmutableList.of(node),
              ConstantTypedExpr.create(new BooleanType(), new BooleanValue(true)));
    }
    final QueryTask task =
        session.queryOps().execute(new Query(node, queryConfig(), ConnectorConfig.empty()));
    task.addSplit(scanNode.getId(), newSampleSplit(NATION_FILE.file()));
    task.noMoreSplits(scanNode.getId());
    ExportIteratorTests.assertIterator(task)
        .assertNumRowVectors(1)
        .assertRowVectorToString(
            0, ResourceTests.readResourceAsString("query-output/tpch-table-scan-nation.tsv"))
        .run();
  }

  @Test
  public void testCteReadByBothSidesOfJoin() {
    // The join's probe waits for its build, and both read the CTE, as TPC-DS Q4 reads year_total.
    final RowType nationType = NATION_FILE.schema();
    final TableScanNode scanNode = newSampleTableScanNode("id-1", nationType);
    final HashJoinNode joinNode =
        newNationKeyJoinNode(
            "id-4",
            new CteScanNode("id-2", "id-5", nationType),
            new CteScanNode("id-3", "id-5", renamedNationType()));
    final CteNode cteNode = new CteNode("id-5", joinNode, scanNode);
    final Query query = new Query(cteNode, queryConfig(), ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    task.addSplit(scanNode.getId(), newSampleSplit(NATION_FILE.file()));
    task.noMoreSplits(scanNode.getId());
    ExportIteratorTests.assertIterator(task)
        .assertNumRowVectors(1)
        .assertRowVectorToString(
            0, ResourceTests.readResourceAsString("query-output/tpch-table-scan-nation.tsv"))
        .run();
  }

  @Test
  public void testCteReadByAnotherCte() {
    // cte2 is nation's regions 3 and up, from cte1, all of nation. The body joins them.
    final RowType nationType = NATION_FILE.schema();
    final TableScanNode scanNode = newSampleTableScanNode("id-1", nationType);
    final FilterNode filterNode =
        new FilterNode(
            "id-3",
            ImmutableList.of(new CteScanNode("id-2", "id-8", nationType)),
            new CallTypedExpr(
                new BooleanType(),
                ImmutableList.of(
                    FieldAccessTypedExpr.create(new BigIntType(), "n_regionkey"),
                    ConstantTypedExpr.create(new BigIntType(), new BigIntValue(3L))),
                "greaterthanorequal"));
    final HashJoinNode joinNode =
        newNationKeyJoinNode(
            "id-6",
            new CteScanNode("id-4", "id-8", nationType),
            new CteScanNode("id-5", "id-7", renamedNationType()));
    final CteNode cte2 = new CteNode("id-7", joinNode, filterNode);
    final CteNode cte1 = new CteNode("id-8", cte2, scanNode);
    final Query query = new Query(cte1, queryConfig(), ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    task.addSplit(scanNode.getId(), newSampleSplit(NATION_FILE.file()));
    task.noMoreSplits(scanNode.getId());
    ExportIteratorTests.assertIterator(task)
        .assertNumRowVectors(1)
        .assertRowVectorToString(
            0, ResourceTests.readResourceAsString("query-output/tpch-filter-1.tsv"))
        .run();
  }

  @Test
  public void testCteShrinkSpills() throws IOException {
    // The CTE is two copies of the nation table, and frees all memory once it has the first
    // copy, so the reader reads the first copy from a spill file and the second from memory.
    final File file = NATION_FILE.file();
    final TableScanNode sourceScanNode = newSampleTableScanNode("id-1", NATION_FILE.schema());
    final QueryTask sourceTask =
        session
            .queryOps()
            .execute(new Query(sourceScanNode, queryConfig(), ConnectorConfig.empty()));
    sourceTask.addSplit(sourceScanNode.getId(), newSampleSplit(file));
    sourceTask.addSplit(sourceScanNode.getId(), newSampleSplit(file));
    sourceTask.noMoreSplits(sourceScanNode.getId());
    final Iterator<RowVector> source = ExportIterators.asJavaIterator(sourceTask);
    final ImportIterator down =
        ImportIterators.fromJavaIterator(
            new Iterator<RowVector>() {
              private int numReturned = 0;

              @Override
              public boolean hasNext() {
                if (numReturned == 1) {
                  memoryManager.shrink(0);
                }
                return source.hasNext();
              }

              @Override
              public RowVector next() {
                numReturned++;
                return source.next();
              }
            });
    final ExternalStream es = session.externalStreamOps().bind(down);
    final TableScanNode scanNode =
        new TableScanNode(
            "id-1",
            NATION_FILE.schema(),
            new ExternalStreamTableHandle("connector-external-stream"),
            ImmutableList.of());
    final OrderByNode orderByNode =
        new OrderByNode(
            "id-3",
            ImmutableList.of(new CteScanNode("id-2", "id-4", NATION_FILE.schema())),
            ImmutableList.of(
                FieldAccessTypedExpr.create(new BigIntType(), "n_regionkey"),
                FieldAccessTypedExpr.create(new BigIntType(), "n_nationkey")),
            ImmutableList.of(new SortOrder(true, false), new SortOrder(false, false)),
            false);
    final CteNode cteNode = new CteNode("id-4", orderByNode, scanNode);
    final Config config =
        queryConfig(
            ImmutableMap.of(
                "spill_enabled",
                "true",
                QueryConfig.SPILL_DIRECTORY.key(),
                spillFolder.newFolder().getPath()));
    final QueryTask task =
        session.queryOps().execute(new Query(cteNode, config, ConnectorConfig.empty()));
    task.addSplit(
        scanNode.getId(), new ExternalStreamConnectorSplit("connector-external-stream", es.id()));
    task.noMoreSplits(scanNode.getId());
    ExportIteratorTests.assertIterator(task)
        .assertRowVectorsToString(
            ResourceTests.readResourceAsString("query-output/tpch-local-merge-1.tsv"))
        .run();
    Assert.assertTrue(
        operatorStats(task.collectStats(), "id-4", "Cte").get("spilledBytes").asLong() > 0);
  }

  // Returns nation's types under other names, for the build side of a join of nation with itself.
  private static RowType renamedNationType() {
    return new RowType(
        ImmutableList.of("k", "name", "region", "comment"), NATION_FILE.schema().getChildren());
  }

  // Returns the inner join of nation rows 'probe' with nation rows 'build' under
  // renamedNationType(), on the nation key, with the probe's columns.
  private static HashJoinNode newNationKeyJoinNode(String id, PlanNode probe, PlanNode build) {
    return new HashJoinNode(
        id,
        JoinType.INNER,
        ImmutableList.of(FieldAccessTypedExpr.create(new BigIntType(), "n_nationkey")),
        ImmutableList.of(FieldAccessTypedExpr.create(new BigIntType(), "k")),
        null,
        probe,
        build,
        NATION_FILE.schema(),
        false,
        false,
        false);
  }

  protected static TableWriteNode newSampleTableWriteNode(
      String id, RowType schema, File folder, String fileName, TableScanNode scanNode) {
    final ConnectorInsertTableHandle handle =
        new HiveInsertTableHandle(
            toColumnHandles(schema),
            new LocationHandle(
                folder.getAbsolutePath(),
                folder.getAbsolutePath(),
                LocationHandle.TableType.NEW,
                fileName),
            FileFormat.PARQUET,
            null,
            CompressionKind.GZIP,
            ImmutableMap.of(),
            true,
            new HiveInsertFileNameGenerator(),
            ImmutableMap.of());
    final RowType outputType = TableWriteTraits.outputType();
    final TableWriteNode tableWriteNode =
        new TableWriteNode(
            id,
            schema,
            schema.getNames(),
            null,
            HIVE_CONNECTOR_ID,
            handle,
            false,
            outputType,
            CommitStrategy.NO_COMMIT,
            ImmutableList.of(scanNode));
    return tableWriteNode;
  }

  private static List<Assignment> toAssignments(RowType rowType) {
    final List<Assignment> list = new ArrayList<>();
    for (int i = 0; i < rowType.size(); i++) {
      final String name = rowType.getNames().get(i);
      final Type type = rowType.getChildren().get(i);
      list.add(
          new Assignment(
              name,
              new HiveColumnHandle(name, ColumnType.REGULAR, type, type, ImmutableList.of())));
    }
    return list;
  }

  private static List<HiveColumnHandle> toColumnHandles(RowType rowType) {
    final List<HiveColumnHandle> list = new ArrayList<>();
    for (int i = 0; i < rowType.size(); i++) {
      final String name = rowType.getNames().get(i);
      final Type type = rowType.getChildren().get(i);
      list.add(new HiveColumnHandle(name, ColumnType.REGULAR, type, type, ImmutableList.of()));
    }
    return list;
  }

  protected static ConnectorSplit newSampleSplit(File file) {
    return new HiveConnectorSplit(
        "connector-hive",
        0,
        false,
        file.getAbsolutePath(),
        FileFormat.PARQUET,
        0,
        file.length(),
        ImmutableMap.of(),
        null,
        null,
        ImmutableMap.of(),
        null,
        ImmutableMap.of(),
        ImmutableMap.of(),
        null,
        null);
  }

  protected static TableScanNode newSampleTableScanNode(String planNodeId, RowType outputType) {
    final TableScanNode scanNode =
        new TableScanNode(
            planNodeId,
            outputType,
            new HiveTableHandle(
                "connector-hive", "tab-1", ImmutableList.of(), null, outputType, ImmutableMap.of()),
            toAssignments(outputType));
    return scanNode;
  }

  // Creates the given step of sum(n_nationkey) grouped by n_regionkey, which sums the input column.
  protected static AggregationNode newSampleAggregationNodeSumNationKeyByRegionKey(
      String planNodeId, AggregateStep step, String input, PlanNode source) {
    return new AggregationNode(
        planNodeId,
        step,
        ImmutableList.of(FieldAccessTypedExpr.create(new BigIntType(), "n_regionkey")),
        ImmutableList.of(),
        ImmutableList.of("cnt"),
        ImmutableList.of(
            new Aggregate(
                new CallTypedExpr(
                    new BigIntType(),
                    ImmutableList.of(FieldAccessTypedExpr.create(new BigIntType(), input)),
                    "sum"),
                ImmutableList.of(new BigIntType()),
                null,
                ImmutableList.of(),
                ImmutableList.of(),
                false)),
        false,
        false,
        ImmutableList.of(source),
        null,
        ImmutableList.of());
  }

  // Returns the statistics of plan node planNodeId in the task statistics JSON.
  // Returns the statistics of one operator of a plan node, which may run as several. With the
  // stats of a hash join and a scan:
  //   {"planStats": [
  //     {"planNodeId": "id-3", "operatorType": "HashBuild", "inputRows": 5, ...},
  //     {"planNodeId": "id-3", "operatorType": "HashProbe", "inputRows": 25, ...},
  //     {"planNodeId": "id-1", "operatorType": "TableScan", "inputRows": 25, ...}]}
  // operatorStats(stats, "id-3", "HashProbe") returns the second.
  private static JsonNode operatorStats(String stats, String planNodeId, String operatorType) {
    try {
      for (JsonNode operator : new ObjectMapper().readTree(stats).get("planStats")) {
        if (operator.get("planNodeId").asText().equals(planNodeId)
            && operator.get("operatorType").asText().equals(operatorType)) {
          return operator;
        }
      }
    } catch (JsonProcessingException e) {
      throw new RuntimeException(e);
    }
    throw new AssertionError("No statistics for " + operatorType + " of plan node " + planNodeId);
  }

  protected static String tsvHeader(String tsv) {
    final String[] lines = tsvLines(tsv);
    Assert.assertTrue(lines.length > 0);
    return lines[0];
  }

  protected static List<String> sortedTsvRows(String tsv) {
    final String[] lines = tsvLines(tsv);
    return Arrays.stream(lines).skip(1).sorted().collect(Collectors.toList());
  }

  private static String[] tsvLines(String tsv) {
    String normalized = tsv;
    while (normalized.endsWith("\n")) {
      normalized = normalized.substring(0, normalized.length() - 1);
    }
    return normalized.split("\n");
  }
}
