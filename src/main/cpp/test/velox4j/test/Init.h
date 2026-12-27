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

#include <folly/Singleton.h>

#include "velox4j/config/GlobalConfig.h"
#include "velox4j/init/Init.h"

namespace velox4j {
inline void testingEnsureInitializedForSpark() {
  static std::once_flag flag;
  auto conf = std::make_shared<ConfigArray>(
      std::vector<std::pair<std::string, std::string>>{
          {global_config::PRESET.key(),
           global_config::PRESET.format(global_config::Preset::SPARK)}});
  std::call_once(flag, [&]() {
    // Lets folly create its singletons, as folly::init() does in Velox's own
    // tests. Otherwise a query that waits with a timeout aborts the process.
    folly::SingletonVault::singleton()->registrationComplete();
    initialize(conf);
  });
}
} // namespace velox4j
