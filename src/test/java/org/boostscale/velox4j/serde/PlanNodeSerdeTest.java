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
import org.junit.*;

import org.boostscale.velox4j.Velox4j;
import org.boostscale.velox4j.aggregate.Aggregate;
import org.boostscale.velox4j.aggregate.AggregateStep;
import org.boostscale.velox4j.connector.CommitStrategy;
import org.boostscale.velox4j.data.BaseVectorTests;
import org.boostscale.velox4j.expression.CallTypedExpr;
import org.boostscale.velox4j.expression.ConstantTypedExpr;
import org.boostscale.velox4j.expression.FieldAccessTypedExpr;
import org.boostscale.velox4j.join.JoinType;
import org.boostscale.velox4j.memory.BytesAllocationListener;
import org.boostscale.velox4j.memory.MemoryManager;
import org.boostscale.velox4j.partition.GatherPartitionFunctionSpec;
import org.boostscale.velox4j.partition.HashPartitionFunctionSpec;
import org.boostscale.velox4j.partition.RoundRobinPartitionFunctionSpec;
import org.boostscale.velox4j.plan.AggregationNode;
import org.boostscale.velox4j.plan.CteNode;
import org.boostscale.velox4j.plan.CteScanNode;
import org.boostscale.velox4j.plan.ExpandNode;
import org.boostscale.velox4j.plan.FilterNode;
import org.boostscale.velox4j.plan.HashJoinNode;
import org.boostscale.velox4j.plan.LimitNode;
import org.boostscale.velox4j.plan.LocalMergeNode;
import org.boostscale.velox4j.plan.LocalPartitionNode;
import org.boostscale.velox4j.plan.NestedLoopJoinNode;
import org.boostscale.velox4j.plan.OrderByNode;
import org.boostscale.velox4j.plan.PlanNode;
import org.boostscale.velox4j.plan.ProjectNode;
import org.boostscale.velox4j.plan.TableWriteNode;
import org.boostscale.velox4j.plan.TopNNode;
import org.boostscale.velox4j.plan.TopNRowNumberNode;
import org.boostscale.velox4j.plan.UnnestNode;
import org.boostscale.velox4j.plan.ValuesNode;
import org.boostscale.velox4j.plan.WindowNode;
import org.boostscale.velox4j.session.Session;
import org.boostscale.velox4j.sort.SortOrder;
import org.boostscale.velox4j.test.Velox4jTests;
import org.boostscale.velox4j.type.ArrayType;
import org.boostscale.velox4j.type.BooleanType;
import org.boostscale.velox4j.type.IntegerType;
import org.boostscale.velox4j.type.RowType;
import org.boostscale.velox4j.variant.BooleanValue;
import org.boostscale.velox4j.variant.IntegerValue;
import org.boostscale.velox4j.window.BoundType;
import org.boostscale.velox4j.window.WindowFrame;
import org.boostscale.velox4j.window.WindowFunction;
import org.boostscale.velox4j.window.WindowType;
import org.boostscale.velox4j.write.ColumnStatsSpec;

public class PlanNodeSerdeTest {
  private static BytesAllocationListener allocationListener;
  private static MemoryManager memoryManager;
  private static Session session;

  @BeforeClass
  public static void beforeClass() throws Exception {
    Velox4jTests.ensureInitialized();
    allocationListener = new BytesAllocationListener();
    memoryManager = Velox4j.newMemoryManager(allocationListener);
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
  public void testSortOrder() {
    final SortOrder order = new SortOrder(true, true);
    SerdeTests.testJavaBeanRoundTrip(order);
  }

  @Test
  public void testAggregateStep() {
    SerdeTests.testJavaBeanRoundTrip(AggregateStep.INTERMEDIATE);
  }

  @Test
  public void testAggregate() {
    final Aggregate aggregate = SerdeTests.newSampleAggregate();
    SerdeTests.testJavaBeanRoundTrip(aggregate);
  }

  @Test
  public void testJoinType() {
    SerdeTests.testJavaBeanRoundTrip(JoinType.LEFT_SEMI_FILTER);
  }

  // Ignored by https://github.com/velox4j/velox4j/issues/104.
  @Ignore
  public void testValuesNode() {
    // The case fails in debug build. Should investigate.
    final PlanNode values =
        ValuesNode.create(
            "id-1", ImmutableList.of(BaseVectorTests.newSampleRowVector(session)), true, 1);
    SerdeTests.testISerializableRoundTrip(values);
  }

  @Test
  public void testTableScanNode() {
    final PlanNode scan =
        SerdeTests.newSampleTableScanNode("id-1", SerdeTests.newSampleOutputType());
    SerdeTests.testISerializableRoundTrip(scan);
  }

  @Test
  public void testAggregationNode() {
    final AggregationNode aggregationNode = SerdeTests.newSampleAggregationNode("id-2", "id-1");
    SerdeTests.testISerializableRoundTrip(aggregationNode);
  }

  @Test
  public void testProjectNode() {
    final PlanNode scan =
        SerdeTests.newSampleTableScanNode("id-1", SerdeTests.newSampleOutputType());
    final ProjectNode projectNode =
        new ProjectNode(
            "id-2",
            ImmutableList.of(scan),
            ImmutableList.of("foo"),
            ImmutableList.of(FieldAccessTypedExpr.create(new IntegerType(), "foo")));
    SerdeTests.testISerializableRoundTrip(projectNode);
  }

  @Test
  public void testFilterNode() {
    final PlanNode scan =
        SerdeTests.newSampleTableScanNode("id-1", SerdeTests.newSampleOutputType());
    final FilterNode filterNode =
        new FilterNode(
            "id-2",
            ImmutableList.of(scan),
            ConstantTypedExpr.create(new BooleanType(), new BooleanValue(true)));
    SerdeTests.testISerializableRoundTrip(filterNode);
  }

  @Test
  public void testDeeplyNestedNodes() {
    PlanNode node = SerdeTests.newSampleTableScanNode("id-0", SerdeTests.newSampleOutputType());
    for (int i = 1; i <= 200; i++) {
      node =
          new FilterNode(
              "id-" + i,
              ImmutableList.of(node),
              ConstantTypedExpr.create(new BooleanType(), new BooleanValue(true)));
    }
    SerdeTests.testISerializableRoundTrip(node);
  }

  @Test
  public void testHashJoinNode() {
    final PlanNode scan1 =
        SerdeTests.newSampleTableScanNode(
            "id-1",
            new RowType(
                ImmutableList.of("foo1", "bar1"),
                ImmutableList.of(new IntegerType(), new IntegerType())));
    final PlanNode scan2 =
        SerdeTests.newSampleTableScanNode(
            "id-2",
            new RowType(
                ImmutableList.of("foo2", "bar2"),
                ImmutableList.of(new IntegerType(), new IntegerType())));
    final PlanNode joinNode =
        new HashJoinNode(
            "id-3",
            JoinType.INNER,
            ImmutableList.of(FieldAccessTypedExpr.create(new IntegerType(), "foo1")),
            ImmutableList.of(FieldAccessTypedExpr.create(new IntegerType(), "foo2")),
            ConstantTypedExpr.create(new BooleanType(), new BooleanValue(true)),
            scan1,
            scan2,
            new RowType(
                ImmutableList.of("foo1", "bar1", "foo2", "bar2"),
                ImmutableList.of(
                    new IntegerType(), new IntegerType(), new IntegerType(), new IntegerType())),
            false,
            false,
            false);
    SerdeTests.testISerializableRoundTrip(joinNode);
  }

  @Test
  public void testSemiProjectHashJoinNode() {
    final PlanNode scan1 =
        SerdeTests.newSampleTableScanNode(
            "id-1",
            new RowType(
                ImmutableList.of("foo1", "bar1"),
                ImmutableList.of(new IntegerType(), new IntegerType())));
    final PlanNode scan2 =
        SerdeTests.newSampleTableScanNode(
            "id-2",
            new RowType(
                ImmutableList.of("foo2", "bar2"),
                ImmutableList.of(new IntegerType(), new IntegerType())));
    final PlanNode joinNode =
        new HashJoinNode(
            "id-3",
            JoinType.LEFT_SEMI_PROJECT,
            ImmutableList.of(FieldAccessTypedExpr.create(new IntegerType(), "foo1")),
            ImmutableList.of(FieldAccessTypedExpr.create(new IntegerType(), "foo2")),
            ConstantTypedExpr.create(new BooleanType(), new BooleanValue(true)),
            scan1,
            scan2,
            new RowType(
                ImmutableList.of("foo1", "bar1", "matched"),
                ImmutableList.of(new IntegerType(), new IntegerType(), new BooleanType())),
            true,
            false,
            true);
    SerdeTests.testISerializableRoundTrip(joinNode);
  }

  @Test
  public void testOrderByNode() {
    final PlanNode scan =
        SerdeTests.newSampleTableScanNode("id-1", SerdeTests.newSampleOutputType());
    final OrderByNode orderByNode =
        new OrderByNode(
            "id-2",
            ImmutableList.of(scan),
            ImmutableList.of(FieldAccessTypedExpr.create(new IntegerType(), "foo1")),
            ImmutableList.of(new SortOrder(true, false)),
            false);
    SerdeTests.testISerializableRoundTrip(orderByNode);
  }

  @Test
  public void testLocalMergeNode() {
    final PlanNode scan =
        SerdeTests.newSampleTableScanNode("id-1", SerdeTests.newSampleOutputType());
    final LocalMergeNode localMergeNode =
        new LocalMergeNode(
            "id-2",
            ImmutableList.of(scan),
            ImmutableList.of(FieldAccessTypedExpr.create(new IntegerType(), "foo1")),
            ImmutableList.of(new SortOrder(true, false)));
    SerdeTests.testISerializableRoundTrip(localMergeNode);
  }

  @Test
  public void testTopNNode() {
    final PlanNode scan =
        SerdeTests.newSampleTableScanNode("id-1", SerdeTests.newSampleOutputType());
    final TopNNode topNNode =
        new TopNNode(
            "id-2",
            ImmutableList.of(scan),
            ImmutableList.of(FieldAccessTypedExpr.create(new IntegerType(), "foo1")),
            ImmutableList.of(new SortOrder(true, false)),
            5,
            true);
    SerdeTests.testISerializableRoundTrip(topNNode);
  }

  @Test
  public void testNestedLoopJoinNode() {
    final PlanNode left =
        SerdeTests.newSampleTableScanNode("id-1", SerdeTests.newSampleOutputType());
    final PlanNode right =
        SerdeTests.newSampleTableScanNode(
            "id-2", new RowType(ImmutableList.of("bar1"), ImmutableList.of(new IntegerType())));
    final RowType outputType =
        new RowType(
            ImmutableList.of("foo", "bar1"),
            ImmutableList.of(new IntegerType(), new IntegerType()));
    final CallTypedExpr condition =
        new CallTypedExpr(
            new BooleanType(),
            ImmutableList.of(
                FieldAccessTypedExpr.create(new IntegerType(), "foo"),
                FieldAccessTypedExpr.create(new IntegerType(), "bar1")),
            "lessthan");
    SerdeTests.testISerializableRoundTrip(
        new NestedLoopJoinNode("id-3", JoinType.LEFT, condition, left, right, outputType));
    // A cross join has no condition.
    SerdeTests.testISerializableRoundTrip(
        new NestedLoopJoinNode("id-3", JoinType.INNER, null, left, right, outputType));
  }

  @Test
  public void testTopNRowNumberNode() {
    final PlanNode scan =
        SerdeTests.newSampleTableScanNode("id-1", SerdeTests.newSampleOutputType());
    final TopNRowNumberNode topNRowNumberNode =
        new TopNRowNumberNode(
            "id-2",
            ImmutableList.of(scan),
            TopNRowNumberNode.RankFunction.RANK,
            ImmutableList.of(FieldAccessTypedExpr.create(new IntegerType(), "foo1")),
            ImmutableList.of(FieldAccessTypedExpr.create(new IntegerType(), "foo2")),
            ImmutableList.of(new SortOrder(true, false)),
            "rank",
            5,
            false);
    SerdeTests.testISerializableRoundTrip(topNRowNumberNode);
  }

  @Test
  public void testExpandNode() {
    final PlanNode scan =
        SerdeTests.newSampleTableScanNode("id-1", SerdeTests.newSampleOutputType());
    final ExpandNode expandNode =
        new ExpandNode(
            "id-2",
            ImmutableList.of(scan),
            ImmutableList.of(
                ImmutableList.of(
                    FieldAccessTypedExpr.create(new IntegerType(), "foo1"),
                    ConstantTypedExpr.create(new IntegerType(), new IntegerValue(0))),
                ImmutableList.of(
                    ConstantTypedExpr.create(new IntegerType(), new IntegerValue(null)),
                    ConstantTypedExpr.create(new IntegerType(), new IntegerValue(1)))),
            ImmutableList.of("foo1", "gid"));
    SerdeTests.testISerializableRoundTrip(expandNode);
  }

  @Test
  public void testUnnestNode() {
    final PlanNode scan =
        SerdeTests.newSampleTableScanNode(
            "id-1",
            new RowType(
                ImmutableList.of("foo", "bar"),
                ImmutableList.of(new IntegerType(), ArrayType.create(new IntegerType()))));
    final UnnestNode unnestNode =
        new UnnestNode(
            "id-2",
            ImmutableList.of(FieldAccessTypedExpr.create(new IntegerType(), "foo")),
            ImmutableList.of(
                FieldAccessTypedExpr.create(ArrayType.create(new IntegerType()), "bar")),
            ImmutableList.of("element"),
            "ordinality",
            null,
            ImmutableList.of(scan));
    SerdeTests.testISerializableRoundTrip(unnestNode);
  }

  @Test
  public void testLimitNode() {
    final PlanNode scan =
        SerdeTests.newSampleTableScanNode("id-1", SerdeTests.newSampleOutputType());
    final LimitNode limitNode = new LimitNode("id-2", ImmutableList.of(scan), 5, 3, false);
    SerdeTests.testISerializableRoundTrip(limitNode);
  }

  @Test
  public void testCteNode() {
    final RowType rowType = SerdeTests.newSampleOutputType();
    final PlanNode definition = SerdeTests.newSampleTableScanNode("id-1", rowType);
    final CteScanNode scanNode = new CteScanNode("id-2", "id-3", rowType);
    SerdeTests.testISerializableRoundTrip(new CteNode("id-3", scanNode, definition));
  }

  @Test
  public void testTableWriteNode() {
    final RowType rowType = SerdeTests.newSampleOutputType();
    final PlanNode scan = SerdeTests.newSampleTableScanNode("id-1", rowType);
    final ColumnStatsSpec columnStatsSpec = SerdeTests.newSampleColumnStatsSpec();
    // The outputType for TableWriteNode must match Velox's computed type, which includes:
    // metadata columns (rows, fragments, commitcontext) followed by column stats columns.
    final RowType tableWriteOutputType = session.tableWriteTraitsOps().outputType(columnStatsSpec);
    final TableWriteNode tableWriteNode =
        new TableWriteNode(
            "id-2",
            rowType,
            rowType.getNames(),
            columnStatsSpec,
            "connector-1",
            SerdeTests.newSampleHiveInsertTableHandle(),
            true,
            tableWriteOutputType,
            CommitStrategy.TASK_COMMIT,
            ImmutableList.of(scan));
    SerdeTests.testISerializableRoundTrip(tableWriteNode);
  }

  @Test
  public void testWindowType() {
    SerdeTests.testJavaBeanRoundTrip(WindowType.ROWS);
  }

  @Test
  public void testBoundType() {
    SerdeTests.testJavaBeanRoundTrip(BoundType.CURRENT_ROW);
  }

  @Test
  public void testWindowFrame() {
    final WindowFrame frame =
        new WindowFrame(
            WindowType.ROWS,
            BoundType.UNBOUNDED_PRECEDING,
            ConstantTypedExpr.create(new IntegerType(), new IntegerValue(100)),
            BoundType.CURRENT_ROW,
            ConstantTypedExpr.create(new IntegerType(), new IntegerValue(200)));
    SerdeTests.testJavaBeanRoundTrip(frame);
  }

  @Test
  public void testWindowFunction() {
    final WindowFunction windowFunction = SerdeTests.newSampleWindowFunction();
    SerdeTests.testJavaBeanRoundTrip(windowFunction);
  }

  @Test
  public void testWindowNode() {
    final WindowNode windowNode = SerdeTests.newSampleWindowNode("id-1", "id-2");
    SerdeTests.testISerializableRoundTrip(windowNode);
  }

  @Test
  public void testLocalPartitionNodeGather() {
    final PlanNode scan =
        SerdeTests.newSampleTableScanNode("id-1", SerdeTests.newSampleOutputType());
    final LocalPartitionNode node =
        new LocalPartitionNode(
            "id-2",
            LocalPartitionNode.Type.GATHER,
            false,
            new GatherPartitionFunctionSpec(),
            ImmutableList.of(scan));
    SerdeTests.testISerializableRoundTrip(node);
  }

  @Test
  public void testLocalPartitionNodeRepartitionWithHash() {
    final RowType inputType =
        new RowType(
            ImmutableList.of("foo1", "bar1"),
            ImmutableList.of(new IntegerType(), new IntegerType()));
    final PlanNode scan = SerdeTests.newSampleTableScanNode("id-1", inputType);
    final LocalPartitionNode node =
        new LocalPartitionNode(
            "id-2",
            LocalPartitionNode.Type.REPARTITION,
            false,
            new HashPartitionFunctionSpec(inputType, ImmutableList.of(0)),
            ImmutableList.of(scan));
    SerdeTests.testISerializableRoundTrip(node);
  }

  @Test
  public void testLocalPartitionNodeRepartitionWithRoundRobin() {
    final PlanNode scan =
        SerdeTests.newSampleTableScanNode("id-1", SerdeTests.newSampleOutputType());
    final LocalPartitionNode node =
        new LocalPartitionNode(
            "id-2",
            LocalPartitionNode.Type.REPARTITION,
            false,
            new RoundRobinPartitionFunctionSpec(),
            ImmutableList.of(scan));
    SerdeTests.testISerializableRoundTrip(node);
  }
}
