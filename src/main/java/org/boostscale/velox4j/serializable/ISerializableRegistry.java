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
package org.boostscale.velox4j.serializable;

import org.boostscale.velox4j.config.Config;
import org.boostscale.velox4j.config.ConnectorConfig;
import org.boostscale.velox4j.connector.*;
import org.boostscale.velox4j.eval.Evaluation;
import org.boostscale.velox4j.expression.CallTypedExpr;
import org.boostscale.velox4j.expression.CastTypedExpr;
import org.boostscale.velox4j.expression.ConcatTypedExpr;
import org.boostscale.velox4j.expression.ConstantTypedExpr;
import org.boostscale.velox4j.expression.DereferenceTypedExpr;
import org.boostscale.velox4j.expression.FieldAccessTypedExpr;
import org.boostscale.velox4j.expression.InputTypedExpr;
import org.boostscale.velox4j.expression.LambdaTypedExpr;
import org.boostscale.velox4j.filter.AlwaysTrue;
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
import org.boostscale.velox4j.plan.ProjectNode;
import org.boostscale.velox4j.plan.TableScanNode;
import org.boostscale.velox4j.plan.TableWriteNode;
import org.boostscale.velox4j.plan.TopNNode;
import org.boostscale.velox4j.plan.TopNRowNumberNode;
import org.boostscale.velox4j.plan.UnnestNode;
import org.boostscale.velox4j.plan.ValuesNode;
import org.boostscale.velox4j.plan.WindowNode;
import org.boostscale.velox4j.query.Query;
import org.boostscale.velox4j.serde.Serde;
import org.boostscale.velox4j.serde.SerdeRegistry;
import org.boostscale.velox4j.serde.SerdeRegistryFactory;
import org.boostscale.velox4j.type.ArrayType;
import org.boostscale.velox4j.type.BigIntType;
import org.boostscale.velox4j.type.BooleanType;
import org.boostscale.velox4j.type.DateType;
import org.boostscale.velox4j.type.DecimalType;
import org.boostscale.velox4j.type.DoubleType;
import org.boostscale.velox4j.type.FunctionType;
import org.boostscale.velox4j.type.HugeIntType;
import org.boostscale.velox4j.type.IntegerType;
import org.boostscale.velox4j.type.IntervalDayTimeType;
import org.boostscale.velox4j.type.IntervalYearMonthType;
import org.boostscale.velox4j.type.MapType;
import org.boostscale.velox4j.type.OpaqueType;
import org.boostscale.velox4j.type.RealType;
import org.boostscale.velox4j.type.RowType;
import org.boostscale.velox4j.type.SmallIntType;
import org.boostscale.velox4j.type.TimestampType;
import org.boostscale.velox4j.type.TinyIntType;
import org.boostscale.velox4j.type.UnknownType;
import org.boostscale.velox4j.type.VarCharType;
import org.boostscale.velox4j.type.VarbinaryType;

public final class ISerializableRegistry {
  private static final SerdeRegistry NAME_REGISTRY =
      SerdeRegistryFactory.createForBaseClass(ISerializable.class).key("name");

  private ISerializableRegistry() {}

  public static void registerAll() {
    Serde.registerBaseClass(ISerializable.class);
    registerTypes();
    registerExprs();
    registerConnectors();
    registerFilters();
    registerPlanNodes();
    registerPartitionFunctionSpecs();
    registerConfig();
    registerEvaluation();
    registerQuery();
  }

  private static void registerTypes() {
    final SerdeRegistry typeRegistry = NAME_REGISTRY.registerFactory("Type").key("type");
    typeRegistry.registerClass("BOOLEAN", BooleanType.class);
    typeRegistry.registerClass("TINYINT", TinyIntType.class);
    typeRegistry.registerClass("SMALLINT", SmallIntType.class);
    typeRegistry.registerClass("INTEGER", IntegerType.class);
    typeRegistry.registerClass("BIGINT", BigIntType.class);
    typeRegistry.registerClass("HUGEINT", HugeIntType.class);
    typeRegistry.registerClass("REAL", RealType.class);
    typeRegistry.registerClass("DOUBLE", DoubleType.class);
    typeRegistry.registerClass("VARCHAR", VarCharType.class);
    typeRegistry.registerClass("VARBINARY", VarbinaryType.class);
    typeRegistry.registerClass("TIMESTAMP", TimestampType.class);
    typeRegistry.registerClass("ARRAY", ArrayType.class);
    typeRegistry.registerClass("MAP", MapType.class);
    typeRegistry.registerClass("ROW", RowType.class);
    typeRegistry.registerClass("FUNCTION", FunctionType.class);
    typeRegistry.registerClass("UNKNOWN", UnknownType.class);
    typeRegistry.registerClass("OPAQUE", OpaqueType.class);
    typeRegistry.registerClass("DECIMAL", DecimalType.class);
    NAME_REGISTRY
        .registerFactory("IntervalDayTimeType")
        .key("type")
        .registerClass("INTERVAL DAY TO SECOND", IntervalDayTimeType.class);
    NAME_REGISTRY
        .registerFactory("IntervalYearMonthType")
        .key("type")
        .registerClass("INTERVAL YEAR TO MONTH", IntervalYearMonthType.class);
    NAME_REGISTRY.registerFactory("DateType").key("type").registerClass("DATE", DateType.class);
  }

  private static void registerExprs() {
    NAME_REGISTRY.registerClass("CallTypedExpr", CallTypedExpr.class);
    NAME_REGISTRY.registerClass("CastTypedExpr", CastTypedExpr.class);
    NAME_REGISTRY.registerClass("ConcatTypedExpr", ConcatTypedExpr.class);
    NAME_REGISTRY.registerClass("ConstantTypedExpr", ConstantTypedExpr.class);
    NAME_REGISTRY.registerClass("DereferenceTypedExpr", DereferenceTypedExpr.class);
    NAME_REGISTRY.registerClass("FieldAccessTypedExpr", FieldAccessTypedExpr.class);
    NAME_REGISTRY.registerClass("InputTypedExpr", InputTypedExpr.class);
    NAME_REGISTRY.registerClass("LambdaTypedExpr", LambdaTypedExpr.class);
  }

  private static void registerConnectors() {
    NAME_REGISTRY.registerClass("HiveColumnHandle", HiveColumnHandle.class);
    NAME_REGISTRY.registerClass("HiveConnectorSplit", HiveConnectorSplit.class);
    NAME_REGISTRY.registerClass("HiveTableHandle", HiveTableHandle.class);
    NAME_REGISTRY.registerClass("ExternalStreamConnectorSplit", ExternalStreamConnectorSplit.class);
    NAME_REGISTRY.registerClass("ExternalStreamTableHandle", ExternalStreamTableHandle.class);
    NAME_REGISTRY.registerClass("LocationHandle", LocationHandle.class);
    NAME_REGISTRY.registerClass("HiveSortingColumn", HiveSortingColumn.class);
    NAME_REGISTRY.registerClass("HiveBucketProperty", HiveBucketProperty.class);
    NAME_REGISTRY.registerClass("HiveInsertTableHandle", HiveInsertTableHandle.class);
    NAME_REGISTRY.registerClass("HiveInsertFileNameGenerator", HiveInsertFileNameGenerator.class);
  }

  private static void registerFilters() {
    NAME_REGISTRY.registerClass("AlwaysTrue", AlwaysTrue.class);
  }

  private static void registerPlanNodes() {
    NAME_REGISTRY.registerClass("ValuesNode", ValuesNode.class);
    NAME_REGISTRY.registerClass("TableScanNode", TableScanNode.class);
    NAME_REGISTRY.registerClass("AggregationNode", AggregationNode.class);
    NAME_REGISTRY.registerClass("ProjectNode", ProjectNode.class);
    NAME_REGISTRY.registerClass("FilterNode", FilterNode.class);
    NAME_REGISTRY.registerClass("HashJoinNode", HashJoinNode.class);
    NAME_REGISTRY.registerClass("NestedLoopJoinNode", NestedLoopJoinNode.class);
    NAME_REGISTRY.registerClass("OrderByNode", OrderByNode.class);
    NAME_REGISTRY.registerClass("LimitNode", LimitNode.class);
    NAME_REGISTRY.registerClass("TableWriteNode", TableWriteNode.class);
    NAME_REGISTRY.registerClass("WindowNode", WindowNode.class);
    NAME_REGISTRY.registerClass("LocalPartitionNode", LocalPartitionNode.class);
    NAME_REGISTRY.registerClass("LocalMergeNode", LocalMergeNode.class);
    NAME_REGISTRY.registerClass("TopNNode", TopNNode.class);
    NAME_REGISTRY.registerClass("TopNRowNumberNode", TopNRowNumberNode.class);
    NAME_REGISTRY.registerClass("UnnestNode", UnnestNode.class);
    NAME_REGISTRY.registerClass("ExpandNode", ExpandNode.class);
    NAME_REGISTRY.registerClass("CteNode", CteNode.class);
    NAME_REGISTRY.registerClass("CteScanNode", CteScanNode.class);
  }

  private static void registerPartitionFunctionSpecs() {
    NAME_REGISTRY.registerClass("GatherPartitionFunctionSpec", GatherPartitionFunctionSpec.class);
    NAME_REGISTRY.registerClass("HashPartitionFunctionSpec", HashPartitionFunctionSpec.class);
    NAME_REGISTRY.registerClass(
        "RoundRobinPartitionFunctionSpec", RoundRobinPartitionFunctionSpec.class);
  }

  private static void registerConfig() {
    NAME_REGISTRY.registerClass("velox4j.Config", Config.class);
    NAME_REGISTRY.registerClass("velox4j.ConnectorConfig", ConnectorConfig.class);
  }

  private static void registerEvaluation() {
    NAME_REGISTRY.registerClass("velox4j.Evaluation", Evaluation.class);
  }

  private static void registerQuery() {
    NAME_REGISTRY.registerClass("velox4j.Query", Query.class);
  }
}
