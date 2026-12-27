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

#include "velox4j/cte/Cte.h"

#include <velox/exec/Driver.h>
#include <velox/exec/Operator.h>
#include <velox/exec/Task.h>
#include "velox4j/cte/CteBridge.h"

namespace velox4j {

using namespace facebook::velox;

namespace {
// Calls 'visit' on each node of the tree under 'node', 'node' included.
void forEachNode(
    const core::PlanNodePtr& node,
    const std::function<void(const core::PlanNode&)>& visit) {
  visit(*node);
  for (const auto& source : node->sources()) {
    forEachNode(source, visit);
  }
}

std::shared_ptr<CteBridge> cteBridge(
    exec::OperatorCtx& ctx,
    const core::PlanNodeId& cteId) {
  auto bridge = std::dynamic_pointer_cast<CteBridge>(
      ctx.task()->getCustomJoinBridge(ctx.driverCtx()->splitGroupId, cteId));
  VELOX_CHECK_NOT_NULL(bridge, "Plan node {} is not a CteNode", cteId);
  return bridge;
}

// Returns the rows of a CteNode's body unchanged, and records the spills of the
// CTE as the node's.
class CteBody : public exec::Operator {
 public:
  CteBody(
      int32_t operatorId,
      exec::DriverCtx* driverCtx,
      const std::shared_ptr<const CteNode>& node)
      : Operator(driverCtx, node->outputType(), operatorId, node->id(), "Cte") {
  }

  void initialize() override {
    Operator::initialize();
    bridge_ = cteBridge(*operatorCtx_, planNodeId());
  }

  bool needsInput() const override {
    return !noMoreInput_ && input_ == nullptr;
  }

  void addInput(RowVectorPtr input) override {
    input_ = std::move(input);
  }

  RowVectorPtr getOutput() override {
    return std::move(input_);
  }

  exec::BlockingReason isBlocked(ContinueFuture* /* future */) override {
    return exec::BlockingReason::kNotBlocked;
  }

  bool isFinished() override {
    return noMoreInput_ && input_ == nullptr;
  }

  void close() override {
    if (bridge_ != nullptr) {
      *spillStats_ += bridge_->takeSpillStats();
      bridge_ = nullptr;
    }
    Operator::close();
  }

 private:
  std::shared_ptr<CteBridge> bridge_;
};

// Ends the pipeline of a CteNode's definition: stores its rows in the bridge,
// and the last of its drivers to end marks them complete.
class CteWriter : public exec::Operator {
 public:
  CteWriter(
      int32_t operatorId,
      exec::DriverCtx* driverCtx,
      const std::shared_ptr<const CteNode>& node)
      : Operator(driverCtx, nullptr, operatorId, node->id(), "CteWriter") {}

  void initialize() override {
    Operator::initialize();
    bridge_ = cteBridge(*operatorCtx_, planNodeId());
    if (auto config = operatorCtx_->driverCtx()->makeSpillConfig(
            operatorId(), operatorType())) {
      bridge_->enableSpill(
          operatorCtx_->task().get(), pool()->parent(), std::move(*config));
    }
  }

  bool needsInput() const override {
    return !noMoreInput_;
  }

  void addInput(RowVectorPtr input) override {
    // Loads lazy columns, so that the readers don't load them from the
    // definition's scan after it has ended. Loading allocates, so it must not
    // run under the bridge's lock.
    input->loadedVector();
    bridge_->append(std::move(input));
  }

  RowVectorPtr getOutput() override {
    return nullptr;
  }

  void noMoreInput() override {
    Operator::noMoreInput();
    std::vector<ContinuePromise> promises;
    std::vector<std::shared_ptr<exec::Operator>> peers;
    if (!operatorCtx_->allPeersArrived(&future_, promises, peers)) {
      return;
    }
    peers.clear();
    for (auto& promise : promises) {
      promise.setValue();
    }
    bridge_->complete();
  }

  exec::BlockingReason isBlocked(ContinueFuture* future) override {
    if (!future_.valid()) {
      return exec::BlockingReason::kNotBlocked;
    }
    *future = std::move(future_);
    return exec::BlockingReason::kWaitForJoinBuild;
  }

  bool isFinished() override {
    return noMoreInput_ && !future_.valid();
  }

 private:
  std::shared_ptr<CteBridge> bridge_;
  ContinueFuture future_{ContinueFuture::makeEmpty()};
};

// Returns the rows of a CTE once they are complete, under its node's column
// names. The drivers of one CteScanNode return each row once between them.
class CteScan : public exec::SourceOperator {
 public:
  CteScan(
      int32_t operatorId,
      exec::DriverCtx* driverCtx,
      const std::shared_ptr<const CteScanNode>& node)
      : SourceOperator(
            driverCtx,
            node->outputType(),
            operatorId,
            node->id(),
            "CteScan"),
        cteId_(node->cteId()) {}

  void initialize() override {
    Operator::initialize();
    bridge_ = cteBridge(*operatorCtx_, cteId_);
  }

  exec::BlockingReason isBlocked(ContinueFuture* future) override {
    return bridge_->isComplete(future)
        ? exec::BlockingReason::kNotBlocked
        : exec::BlockingReason::kWaitForJoinBuild;
  }

  RowVectorPtr getOutput() override {
    RowVectorPtr batch;
    while (reader_ == nullptr || (batch = reader_->next()) == nullptr) {
      reader_ = bridge_->nextSegment(planNodeId(), pool(), spillStats_.get());
      if (reader_ == nullptr) {
        finished_ = true;
        return nullptr;
      }
    }
    return std::make_shared<RowVector>(
        pool(), outputType_, batch->nulls(), batch->size(), batch->children());
  }

  bool isFinished() override {
    return finished_;
  }

  void close() override {
    reader_ = nullptr;
    if (bridge_ != nullptr) {
      bridge_->close(
          planNodeId(),
          operatorCtx_->task()->numDrivers(operatorCtx_->driver()));
      bridge_ = nullptr;
    }
    SourceOperator::close();
  }

 private:
  const core::PlanNodeId cteId_;
  std::shared_ptr<CteBridge> bridge_;
  // Reads the segment this driver has taken.
  std::unique_ptr<CteSegmentReader> reader_;
  bool finished_{false};
};

// Turns CteNode and CteScanNode into operators, with one CteBridge per CteNode,
// which CteWriter writes and the CteScans read:
//
//   plan                      pipelines
//   -- Project                0: CteScan -> HashProbe -> CteBody -> Project
//      -- Cte[c]              1: CteScan -> HashBuild
//         -- HashJoin         2: TableScan -> CteWriter
//            -- CteScan[c]
//            -- CteScan[c]
//         -- TableScan
class CteTranslator : public exec::Operator::PlanNodeTranslator {
 public:
  using PlanNodeTranslator::toOperator;

  std::unique_ptr<exec::Operator> toOperator(
      exec::DriverCtx* ctx,
      int32_t id,
      const core::PlanNodePtr& node) override {
    if (auto cte = std::dynamic_pointer_cast<const CteNode>(node)) {
      return std::make_unique<CteBody>(id, ctx, cte);
    }
    if (auto scan = std::dynamic_pointer_cast<const CteScanNode>(node)) {
      return std::make_unique<CteScan>(id, ctx, scan);
    }
    return nullptr;
  }

  std::unique_ptr<exec::JoinBridge> toJoinBridge(
      const core::PlanNodePtr& node) override {
    if (auto cte = std::dynamic_pointer_cast<const CteNode>(node)) {
      std::vector<core::PlanNodeId> scanIds;
      forEachNode(cte->sources()[0], [&](const core::PlanNode& source) {
        if (auto scan = dynamic_cast<const CteScanNode*>(&source);
            scan != nullptr && scan->cteId() == cte->id()) {
          scanIds.push_back(scan->id());
        }
      });
      return std::make_unique<CteBridge>(scanIds);
    }
    return nullptr;
  }

  exec::OperatorSupplier toOperatorSupplier(
      const core::PlanNodePtr& node) override {
    if (auto cte = std::dynamic_pointer_cast<const CteNode>(node)) {
      return [cte](int32_t operatorId, exec::DriverCtx* ctx) {
        return std::make_unique<CteWriter>(operatorId, ctx, cte);
      };
    }
    return nullptr;
  }
};
} // namespace

CteNode::CteNode(
    const core::PlanNodeId& id,
    core::PlanNodePtr body,
    core::PlanNodePtr definition)
    : PlanNode(id), sources_{std::move(body), std::move(definition)} {
  const auto& definitionType = sources_[1]->outputType();
  forEachNode(sources_[0], [&](const core::PlanNode& node) {
    if (auto scan = dynamic_cast<const CteScanNode*>(&node);
        scan != nullptr && scan->cteId() == id) {
      VELOX_USER_CHECK(
          scan->outputType()->equivalent(*definitionType),
          "CteScanNode {} has types {}, but the definition of CTE {} has {}",
          scan->id(),
          scan->outputType()->toString(),
          id,
          definitionType->toString());
    }
  });
  forEachNode(sources_[1], [&](const core::PlanNode& node) {
    if (auto scan = dynamic_cast<const CteScanNode*>(&node)) {
      VELOX_USER_CHECK_NE(
          scan->cteId(), id, "The definition of CTE {} reads itself", id);
    }
  });
}

core::PlanNodePtr CteNode::create(const folly::dynamic& obj, void* context) {
  auto sources = ISerializable::deserialize<std::vector<core::PlanNode>>(
      obj["sources"], context);
  VELOX_USER_CHECK_EQ(sources.size(), 2, "CteNode has a body and a definition");
  return std::make_shared<CteNode>(
      obj["id"].asString(), std::move(sources[0]), std::move(sources[1]));
}

void CteNode::registerSerDe() {
  DeserializationWithContextRegistryForSharedPtr().Register(
      "CteNode", CteNode::create);
}

CteScanNode::CteScanNode(
    const core::PlanNodeId& id,
    core::PlanNodeId cteId,
    RowTypePtr outputType)
    : PlanNode(id),
      cteId_(std::move(cteId)),
      outputType_(std::move(outputType)) {}

folly::dynamic CteScanNode::serialize() const {
  auto obj = PlanNode::serialize();
  obj["cteId"] = cteId_;
  obj["outputType"] = outputType_->serialize();
  return obj;
}

core::PlanNodePtr CteScanNode::create(
    const folly::dynamic& obj,
    void* /* context */) {
  return std::make_shared<CteScanNode>(
      obj["id"].asString(),
      obj["cteId"].asString(),
      asRowType(ISerializable::deserialize<Type>(obj["outputType"])));
}

void CteScanNode::registerSerDe() {
  DeserializationWithContextRegistryForSharedPtr().Register(
      "CteScanNode", CteScanNode::create);
}

void registerCteOperators() {
  exec::Operator::registerOperator(std::make_unique<CteTranslator>());
}
} // namespace velox4j
