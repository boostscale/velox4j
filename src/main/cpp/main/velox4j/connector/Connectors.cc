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
#include "velox4j/connector/Connectors.h"
#include <velox/connectors/hive/HiveConnector.h>
#include "velox4j/connector/ExternalStream.h"

namespace velox4j {
using namespace facebook::velox;

namespace {
std::shared_ptr<const config::ConfigBase>& hiveConnectorConfig() {
  static std::shared_ptr<const config::ConfigBase> config;
  return config;
}
} // namespace

void initializeConnectors(
    std::shared_ptr<const config::ConfigBase> hiveConfig) {
  VELOX_CHECK_NULL(
      hiveConnectorConfig(), "The connectors were already initialized");
  VELOX_CHECK_NOT_NULL(hiveConfig);
  hiveConnectorConfig() = std::move(hiveConfig);
}

std::shared_ptr<connector::ConnectorRegistry::Registry> newConnectors(
    folly::Executor* ioExecutor) {
  const auto& hiveConfig = hiveConnectorConfig();
  VELOX_CHECK_NOT_NULL(hiveConfig, "The connectors were not initialized yet");
  auto connectors = connector::ConnectorRegistry::create(
      &connector::ConnectorRegistry::global());
  connectors->insert(
      "connector-hive",
      std::make_shared<connector::hive::HiveConnector>(
          "connector-hive", hiveConfig, ioExecutor));
  connectors->insert(
      "connector-external-stream",
      std::make_shared<ExternalStreamConnector>(
          "connector-external-stream",
          std::make_shared<config::ConfigBase>(
              std::unordered_map<std::string, std::string>())));
  return connectors;
}
} // namespace velox4j
