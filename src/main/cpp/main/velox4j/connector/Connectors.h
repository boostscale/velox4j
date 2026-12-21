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
#pragma once

#include <folly/Executor.h>
#include <velox/common/config/Config.h>
#include <velox/connectors/ConnectorRegistry.h>

namespace velox4j {
// Saves the config of the Hive connector of the preset. Fails if called twice.
void initializeConnectors(
    std::shared_ptr<const facebook::velox::config::ConfigBase> hiveConfig);

// Returns Velox4J's connectors for one query: "connector-hive", which reads
// files on 'ioExecutor', or in the drivers if 'ioExecutor' is nullptr, and
// "connector-external-stream". The registry falls back to the global one for
// other IDs, so connectors registered there stay usable. Fails if
// initializeConnectors() was not called.
std::shared_ptr<facebook::velox::connector::ConnectorRegistry::Registry>
newConnectors(folly::Executor* ioExecutor);
} // namespace velox4j
