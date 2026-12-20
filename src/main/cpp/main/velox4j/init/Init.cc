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

#include "velox4j/init/Init.h"
#include <velox/common/memory/Memory.h>
#include <velox/connectors/common/FileConfig.h>
#include <velox/connectors/hive/HiveConnector.h>
#include <velox/connectors/hive/HiveConnectorSplit.h>
#include <velox/connectors/hive/HiveDataSink.h>
#include <velox/dwio/parquet/RegisterParquetReader.h>
#include <velox/dwio/parquet/RegisterParquetWriter.h>
#include <velox/dwio/parquet/common/ParquetConfig.h>
#include <velox/exec/PartitionFunction.h>
#include <velox/functions/lib/window/RegistrationFunctions.h>
#include <velox/functions/prestosql/aggregates/RegisterAggregateFunctions.h>
#include <velox/functions/prestosql/registration/RegistrationFunctions.h>
#include <velox/functions/prestosql/window/WindowFunctionsRegistration.h>
#include <velox/functions/sparksql/aggregates/Register.h>
#include <velox/functions/sparksql/registration/Register.h>
#include <velox/functions/sparksql/window/WindowFunctionsRegistration.h>
#include "velox4j/config/Config.h"
#include "velox4j/config/GlobalConfig.h"
#include "velox4j/connector/ExternalStream.h"
#include "velox4j/eval/Evaluation.h"
#include "velox4j/query/DriverExecutor.h"
#include "velox4j/query/Query.h"

namespace velox4j {

using namespace facebook::velox;

namespace {
void init(const std::function<void()>& f) {
  static std::atomic<bool> initialized{false};
  bool expected = false;
  if (!initialized.compare_exchange_strong(expected, true)) {
    VELOX_FAIL("Velox4J was already initialized");
  }
  f();
}

void initForSpark() {
  FLAGS_velox_memory_leak_check_enabled = true;
  FLAGS_velox_memory_pool_capacity_transfer_across_tasks = true;
  FLAGS_velox_exception_user_stacktrace_enabled = true;
  FLAGS_velox_exception_system_stacktrace_enabled = true;
  filesystems::registerLocalFileSystem();
  memory::MemoryManager::Options mmOptions;
  mmOptions.trackDefaultUsage = true;
  mmOptions.checkUsageLeak = true;
  memory::MemoryManager::initialize(mmOptions);
  dwio::common::registerFileSinks();
  parquet::registerParquetReaderFactory();
  parquet::registerParquetWriterFactory();
  functions::sparksql::registerFunctions();
  aggregate::prestosql::registerAllAggregateFunctions(
      "",
      true /*registerCompanionFunctions*/,
      false /*onlyPrestoSignatures*/,
      true /*overwrite*/);
  functions::aggregate::sparksql::registerAggregateFunctions(
      "", true /*registerCompanionFunctions*/, true /*overwrite*/);
  window::prestosql::registerAllWindowFunctions();
  functions::window::sparksql::registerWindowFunctions("");

  ConfigArray::registerSerDe();
  ConnectorConfigArray::registerSerDe();
  Evaluation::registerSerDe();
  Query::registerSerDe();
  Type::registerSerDe();
  common::Filter::registerSerDe();
  connector::hive::HiveTableHandle::registerSerDe();
  connector::hive::LocationHandle::registerSerDe();
  connector::hive::HiveColumnHandle::registerSerDe();
  connector::hive::HiveConnectorSplit::registerSerDe();
  connector::hive::HiveConnector::registerSerDe();
  connector::hive::HiveInsertTableHandle::registerSerDe();
  connector::hive::LocationHandle::registerSerDe();
  connector::hive::HiveSortingColumn::registerSerDe();
  connector::hive::HiveBucketProperty::registerSerDe();
  connector::hive::HiveInsertFileNameGenerator::registerSerDe();
  connector::registerConnector(std::make_shared<connector::hive::HiveConnector>(
      "connector-hive",
      std::make_shared<
          config::ConfigBase>(std::unordered_map<std::string, std::string>{
          {connector::hive::HiveConfig::kFileColumnNamesReadAsLowerCase,
           "false"},
          {connector::hive::HiveConfig::kPartitionPathAsLowerCaseSession,
           "false"},
          {"hive.parquet." +
               std::string(parquet::ParquetConfig::kWriterTimestampUnit),
           "6"},
          {connector::hive::HiveConfig::kReadTimestampUnit, "6"},
          {connector::hive::HiveConfig::kMaxPartitionsPerWriters, "10000"},
          {connector::hive::HiveConfig::kIgnoreMissingFilesSession, "false"},
          {connector::hive::HiveConfig::kReadTimestampPartitionValueAsLocalTime,
           "false"},
          {"hive." + std::string(connector::FileConfig::kUseColumnNames),
           "true"},
          {connector::hive::HiveConfig::kEnableFileHandleCache, "false"},
          {connector::hive::HiveConfig::kMaxCoalescedBytes, "67108864"},
          {connector::hive::HiveConfig::kMaxCoalescedDistance, "512KB"},
          {connector::hive::HiveConfig::kPrefetchRowGroups, "1"},
          {connector::hive::HiveConfig::kLoadQuantum, "268435456"},
          {"hive." + std::string(connector::FileConfig::kFilePreloadThreshold),
           "1048576"}}),
      nullptr));
  ExternalStreamConnectorSplit::registerSerDe();
  ExternalStreamTableHandle::registerSerDe();
  connector::registerConnector(std::make_shared<ExternalStreamConnector>(
      "connector-external-stream",
      std::make_shared<facebook::velox::config::ConfigBase>(
          std::unordered_map<std::string, std::string>())));
  core::PlanNode::registerSerDe();
  core::ITypedExpr::registerSerDe();
  exec::registerPartitionFunctionSerDe();
}

void initForFlink() {
  FLAGS_velox_memory_leak_check_enabled = true;
  FLAGS_velox_memory_pool_capacity_transfer_across_tasks = true;
  FLAGS_velox_exception_user_stacktrace_enabled = true;
  FLAGS_velox_exception_system_stacktrace_enabled = true;
  filesystems::registerLocalFileSystem();
  memory::MemoryManager::Options mmOptions;
  mmOptions.trackDefaultUsage = true;
  mmOptions.checkUsageLeak = true;
  memory::MemoryManager::initialize(mmOptions);
  dwio::common::registerFileSinks();
  parquet::registerParquetReaderFactory();
  parquet::registerParquetWriterFactory();
  functions::sparksql::registerFunctions();
  functions::prestosql::registerAllScalarFunctions();
  aggregate::prestosql::registerAllAggregateFunctions(
      "",
      true /*registerCompanionFunctions*/,
      false /*onlyPrestoSignatures*/,
      true /*overwrite*/);
  functions::aggregate::sparksql::registerAggregateFunctions(
      "", true /*registerCompanionFunctions*/, true /*overwrite*/);
  window::prestosql::registerAllWindowFunctions();
  functions::window::sparksql::registerWindowFunctions("");
  // Spark's registration above overwrites Presto's BIGINT row_number/rank/
  // dense_rank with INTEGER variants. ANSI SQL and most non-Spark engines
  // specify BIGINT return types for these ranking functions, and the Velox
  // implementation uses an int64 counter internally so keeping the result as
  // INTEGER risks silent overflow past INT32_MAX rows per partition.
  // Re-register the BIGINT variants for just these three ranking functions
  // while preserving Spark's INTEGER overloads for nth_value and ntile,
  // which remain useful for plans that pass integer-typed arguments.
  functions::window::registerRowNumberBigint("row_number");
  functions::window::registerRankBigint("rank");
  functions::window::registerDenseRankBigint("dense_rank");

  ConfigArray::registerSerDe();
  ConnectorConfigArray::registerSerDe();
  Evaluation::registerSerDe();
  Query::registerSerDe();
  Type::registerSerDe();
  common::Filter::registerSerDe();
  connector::hive::HiveTableHandle::registerSerDe();
  connector::hive::LocationHandle::registerSerDe();
  connector::hive::HiveColumnHandle::registerSerDe();
  connector::hive::HiveConnectorSplit::registerSerDe();
  connector::hive::HiveConnector::registerSerDe();
  connector::hive::HiveInsertTableHandle::registerSerDe();
  connector::hive::LocationHandle::registerSerDe();
  connector::hive::HiveSortingColumn::registerSerDe();
  connector::hive::HiveBucketProperty::registerSerDe();
  connector::hive::HiveInsertFileNameGenerator::registerSerDe();
  connector::registerConnector(std::make_shared<connector::hive::HiveConnector>(
      "connector-hive",
      std::make_shared<facebook::velox::config::ConfigBase>(
          std::unordered_map<std::string, std::string>()),
      nullptr));
  ExternalStreamConnectorSplit::registerSerDe();
  ExternalStreamTableHandle::registerSerDe();
  connector::registerConnector(std::make_shared<ExternalStreamConnector>(
      "connector-external-stream",
      std::make_shared<facebook::velox::config::ConfigBase>(
          std::unordered_map<std::string, std::string>())));
  core::PlanNode::registerSerDe();
  core::ITypedExpr::registerSerDe();
  exec::registerPartitionFunctionSerDe();
}
} // namespace

void initialize(const std::shared_ptr<ConfigArray>& configArray) {
  init([&]() -> void {
    const global_config::Knobs values =
        global_config::parse(configArray->toMap());
    switch (values.get(global_config::PRESET)) {
      case global_config::Preset::SPARK:
        initForSpark();
        break;
      case global_config::Preset::FLINK:
        initForFlink();
        break;
    }
    FLAGS_v = values.get(global_config::LOGGING_VERBOSE_LEVEL);
    const int32_t driverThreads = values.get(global_config::DRIVER_THREADS);
    VELOX_USER_CHECK_GE(
        driverThreads,
        0,
        "{} must not be negative",
        global_config::DRIVER_THREADS.key());
    initializeDriverExecutor(
        driverThreads == 0 ? std::thread::hardware_concurrency()
                           : driverThreads);
  });
}
} // namespace velox4j
