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
#include <velox/common/base/tests/GTestUtils.h>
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
