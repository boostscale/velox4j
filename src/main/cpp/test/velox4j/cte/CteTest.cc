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
#include <gtest/gtest.h>
#include <filesystem>
#include <velox/common/base/tests/GTestUtils.h>
#include <velox/common/memory/MemoryArbitrator.h>
#include <velox/common/testutil/TempDirectoryPath.h>
#include <velox/exec/MemoryReclaimer.h>
#include <velox/exec/PlanNodeStats.h>
#include <velox/exec/Task.h>
#include <velox/exec/tests/utils/AssertQueryBuilder.h>
#include <velox/exec/tests/utils/PlanBuilder.h>
#include <velox/vector/tests/utils/VectorTestBase.h>
#include "velox4j/test/Init.h"

namespace velox4j {
using namespace facebook::velox;
using namespace facebook::velox::exec::test;

class CteTest : public testing::Test, public test::VectorTestBase {
 protected:
  static void SetUpTestCase() {
    testingEnsureInitializedForSpark();
  }

  // Returns 'numBatches' batches of 10 distinct BIGINT values in column c0.
  std::vector<RowVectorPtr> makeBatches(int32_t numBatches) {
    std::vector<RowVectorPtr> batches;
    for (int32_t i = 0; i < numBatches; ++i) {
      batches.push_back(makeRowVector({makeFlatVector<int64_t>(
          10, [i](vector_size_t row) { return i * 10 + row; })}));
    }
    return batches;
  }

  // Runs two readers of a CTE of about 250 MB, so of several segments, and
  // reclaims 'targetBytes' after their first batch, or all if 0. The task runs
  // in serial mode, so no driver runs between two of its outputs. Checks that
  // the readers get every row, and returns the statistics by plan node, where
  // the CteNode is "cte".
  std::unordered_map<core::PlanNodeId, exec::PlanNodeStats> readWithReclaim(
      uint64_t targetBytes) {
    std::vector<RowVectorPtr> batches;
    for (int32_t i = 0; i < 250; ++i) {
      batches.push_back(makeRowVector({
          makeFlatVector<int64_t>(
              1'000, [i](vector_size_t row) { return i * 1'000 + row; }),
          makeFlatVector<std::string>(
              1'000,
              [](vector_size_t /* row */) { return std::string(1'000, 'x'); }),
      }));
    }
    const auto rowType = asRowType(batches[0]->type());
    auto idGenerator = std::make_shared<core::PlanNodeIdGenerator>();
    const auto definition = PlanBuilder(idGenerator).values(batches).planNode();
    const auto body =
        PlanBuilder(idGenerator)
            .localPartition(
                {},
                {std::make_shared<CteScanNode>("scan1", "cte", rowType),
                 std::make_shared<CteScanNode>("scan2", "cte", rowType)})
            .project({"c0"})
            .planNode();
    const auto plan = std::make_shared<CteNode>("cte", body, definition);

    const auto spillDirectory = common::testutil::TempDirectoryPath::create();
    auto queryCtx = core::QueryCtx::create(
        nullptr,
        core::QueryConfig{{{core::QueryConfig::kSpillEnabled, "true"}}},
        {},
        nullptr,
        memory::memoryManager()->addRootPool(
            "spillsWhileReading",
            memory::kMaxMemory,
            exec::MemoryReclaimer::create()));
    auto task = exec::Task::create(
        "spillsWhileReading",
        core::PlanFragment{plan},
        0,
        std::move(queryCtx),
        exec::Task::ExecutionMode::kSerial,
        exec::Consumer{},
        0,
        common::SpillDiskOptions{spillDirectory->getPath()});

    std::vector<RowVectorPtr> results{task->next()};
    {
      memory::ScopedMemoryArbitrationContext arbitration{};
      memory::MemoryReclaimer::Stats reclaimStats;
      task->pool()->reclaim(targetBytes, 1'000, reclaimStats);
    }
    const auto countSpillFiles = [&]() {
      const std::filesystem::directory_iterator files(
          spillDirectory->getPath());
      return std::distance(begin(files), end(files));
    };
    const auto numSpilled = countSpillFiles();
    auto numLeft = numSpilled;
    while (auto batch = task->next()) {
      results.push_back(std::move(batch));
      numLeft = countSpillFiles();
    }
    // A file is deleted once both readers have read it. The last one may still
    // be open when its last batch is returned.
    EXPECT_LE(numLeft, 1);

    // Each value of c0 once per reader.
    std::vector<int64_t> values;
    for (const auto& result : results) {
      const auto* c0 = result->childAt(0)->as<SimpleVector<int64_t>>();
      for (vector_size_t row = 0; row < result->size(); ++row) {
        values.push_back(c0->valueAt(row));
      }
    }
    std::sort(values.begin(), values.end());
    std::vector<int64_t> expected;
    for (int64_t value = 0; value < 250'000; ++value) {
      expected.push_back(value);
      expected.push_back(value);
    }
    EXPECT_EQ(values.size(), expected.size());
    EXPECT_TRUE(values == expected);
    auto stats = exec::toPlanStats(task->taskStats());
    EXPECT_EQ(stats.at("cte").spilledFiles, numSpilled);
    return stats;
  }
};

TEST_F(CteTest, readsEveryRowOncePerReader) {
  // Each of the two readers runs on 4 drivers, and between them, its drivers
  // return each of the 100 batches once.
  const auto batches = makeBatches(100);
  const auto rowType = asRowType(batches[0]->type());
  auto idGenerator = std::make_shared<core::PlanNodeIdGenerator>();
  const auto definition = PlanBuilder(idGenerator).values(batches).planNode();
  const auto body =
      PlanBuilder(idGenerator)
          .localPartition(
              {},
              {std::make_shared<CteScanNode>("scan1", "cte", rowType),
               std::make_shared<CteScanNode>("scan2", "cte", rowType)})
          .planNode();
  const auto plan = std::make_shared<CteNode>("cte", body, definition);

  std::vector<RowVectorPtr> expected = batches;
  expected.insert(expected.end(), batches.begin(), batches.end());
  AssertQueryBuilder(plan).maxDrivers(4).assertResults(expected);
}

TEST_F(CteTest, spillsWhileReading) {
  const auto stats = readWithReclaim(0);
  ASSERT_GT(stats.at("cte").spilledFiles, 1);
}

TEST_F(CteTest, spillsOnlyTheLastSegment) {
  const auto stats = readWithReclaim(1);
  const auto& cteStats = stats.at("cte");
  ASSERT_EQ(cteStats.spilledFiles, 1);
  // Only the last segment is smaller than 8 MB.
  ASSERT_GT(cteStats.spilledInputBytes, 0);
  ASSERT_LT(cteStats.spilledInputBytes, 8 << 20);
}

TEST_F(CteTest, rejectsDefinitionThatReadsItself) {
  const auto rowType = ROW({"c0"}, {BIGINT()});
  const auto body = std::make_shared<CteScanNode>("scan1", "cte", rowType);
  const auto definition =
      std::make_shared<CteScanNode>("scan2", "cte", rowType);
  VELOX_ASSERT_USER_THROW(
      std::make_shared<CteNode>("cte", body, definition),
      "The definition of CTE cte reads itself");
}

TEST_F(CteTest, rejectsReaderOfOtherTypes) {
  const auto definition = PlanBuilder().values(makeBatches(1)).planNode();
  const auto body =
      std::make_shared<CteScanNode>("scan1", "cte", ROW({"c0"}, {VARCHAR()}));
  VELOX_ASSERT_USER_THROW(
      std::make_shared<CteNode>("cte", body, definition),
      "CteScanNode scan1 has types ROW<c0:VARCHAR>, but the definition of "
      "CTE cte has ROW<c0:BIGINT>");
}
} // namespace velox4j
