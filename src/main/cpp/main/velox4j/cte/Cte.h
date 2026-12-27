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

#include <velox/core/PlanNode.h>

namespace velox4j {

/// A plan node that computes its second source, the definition, once, so that
/// each CteScanNode with its id in its first source, the body, reads the
/// definition's rows. Returns the body's rows. The definition runs in its own
/// pipeline, and the readers wait until it has ended, so readers that wait for
/// each other, such as a join's two sides, don't stop it:
///
///   -- Project                 reads the join's rows, which Cte returns
///      -- Cte[cte]
///         -- HashJoin           body
///            -- CteScan[cte]
///            -- CteScan[cte]
///         -- Aggregation        definition, computed once
///
/// If spilling is enabled, a memory reclaim writes the rows in memory to spill
/// files, which the readers then read.
class CteNode : public facebook::velox::core::PlanNode {
 public:
  /// Fails if the definition reads this CTE, or if a CteScanNode of this CTE in
  /// the body has other types than the definition.
  CteNode(
      const facebook::velox::core::PlanNodeId& id,
      facebook::velox::core::PlanNodePtr body,
      facebook::velox::core::PlanNodePtr definition);

  const facebook::velox::RowTypePtr& outputType() const override {
    return sources_[0]->outputType();
  }

  const std::vector<facebook::velox::core::PlanNodePtr>& sources()
      const override {
    return sources_;
  }

  std::string_view name() const override {
    return "Cte";
  }

  static facebook::velox::core::PlanNodePtr create(
      const folly::dynamic& obj,
      void* context);

  static void registerSerDe();

 private:
  void addDetails(std::stringstream& /* stream */) const override {}

  const std::vector<facebook::velox::core::PlanNodePtr> sources_;
};

/// A leaf plan node that returns the rows of the definition of the CteNode with
/// id 'cteId', under the column names of 'outputType'. Must be in the body of
/// that CteNode.
class CteScanNode : public facebook::velox::core::PlanNode {
 public:
  CteScanNode(
      const facebook::velox::core::PlanNodeId& id,
      facebook::velox::core::PlanNodeId cteId,
      facebook::velox::RowTypePtr outputType);

  const facebook::velox::core::PlanNodeId& cteId() const {
    return cteId_;
  }

  const facebook::velox::RowTypePtr& outputType() const override {
    return outputType_;
  }

  const std::vector<facebook::velox::core::PlanNodePtr>& sources()
      const override {
    static const std::vector<facebook::velox::core::PlanNodePtr> kNoSources;
    return kNoSources;
  }

  std::string_view name() const override {
    return "CteScan";
  }

  folly::dynamic serialize() const override;

  static facebook::velox::core::PlanNodePtr create(
      const folly::dynamic& obj,
      void* context);

  static void registerSerDe();

 private:
  void addDetails(std::stringstream& stream) const override {
    stream << cteId_;
  }

  const facebook::velox::core::PlanNodeId cteId_;
  const facebook::velox::RowTypePtr outputType_;
};

/// Registers the operators that run CteNode and CteScanNode.
void registerCteOperators();
} // namespace velox4j
