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
package org.boostscale.velox4j.query;

import java.io.File;
import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

import com.google.common.collect.ImmutableMap;
import org.junit.*;

import org.boostscale.velox4j.collection.Streams;
import org.boostscale.velox4j.config.ConnectorConfig;
import org.boostscale.velox4j.connector.*;
import org.boostscale.velox4j.data.RowVector;
import org.boostscale.velox4j.exception.VeloxException;
import org.boostscale.velox4j.iterator.*;
import org.boostscale.velox4j.jni.JniWorkspace;
import org.boostscale.velox4j.plan.*;
import org.boostscale.velox4j.test.*;
import org.boostscale.velox4j.type.*;

/**
 * Runs the query tests in SERIAL execution mode, the default, and the tests that only hold in it.
 */
public class SerialQueryTest extends QueryTest {
  @Override
  protected Map<String, String> modeConfig() {
    return Collections.emptyMap();
  }

  @Override
  protected int numDrivers() {
    return 1;
  }

  // Serial only: PARALLEL mode copies each batch, which loads its lazy vectors, so loading them
  // last succeeds there.
  @Test
  public void testTableScanCollectMultipleRowVectorsLoadLast() {
    final File file = NATION_FILE.file();
    final RowType outputType = NATION_FILE.schema();
    final TableScanNode scanNode = newSampleTableScanNode("id-1", outputType);
    final ConnectorSplit split = newSampleSplit(file);
    final int maxOutputBatchRows = 7;
    final Query query =
        new Query(
            scanNode,
            queryConfig(
                ImmutableMap.of("max_output_batch_rows", String.format("%d", maxOutputBatchRows))),
            ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    task.addSplit(scanNode.getId(), split);
    task.noMoreSplits(scanNode.getId());
    final List<RowVector> allRvs =
        Streams.fromIterator(ExportIterators.asJavaIterator(task)).collect(Collectors.toList());
    Assert.assertTrue(allRvs.size() > 1);
    for (int i = 0; i < allRvs.size(); i++) {
      final RowVector rv = allRvs.get(i);
      Assert.assertTrue(rv.getSize() <= maxOutputBatchRows);
      if (i != allRvs.size() - 1) {
        // Vectors except the last one should throw when loading.
        Assert.assertThrows(VeloxException.class, rv::flattenedVector);
      } else {
        // The last vector can be loaded without errors.
        rv.flattenedVector();
      }
    }
  }

  // Serial only: the plan writes one named file, which several writer drivers cannot share.
  @Test
  public void testTableWrite() throws IOException {
    final File folder = JniWorkspace.getDefault().getSubDir("test");
    final String fileName = String.format("test-write-%s.tmp", UUID.randomUUID());
    final File file = NATION_FILE.file();
    final RowType schema = NATION_FILE.schema();
    final TableScanNode scanNode = newSampleTableScanNode("id-1", schema);
    final ConnectorSplit split = newSampleSplit(file);
    final TableWriteNode tableWriteNode =
        newSampleTableWriteNode("id-2", schema, folder, fileName, scanNode);
    final Query query = new Query(tableWriteNode, queryConfig(), ConnectorConfig.empty());
    final QueryTask task = session.queryOps().execute(query);
    task.addSplit(scanNode.getId(), split);
    task.noMoreSplits(scanNode.getId());
    ExportIteratorTests.assertIterator(task)
        .assertNumRowVectors(1)
        .assertRowVectorTypeJson(
            0, ResourceTests.readResourceAsString("query-output-type/tpch-table-write-1.json"))
        .run();
  }

  // Serial only: the plan writes one named file, which several writer drivers cannot share.
  @Test
  public void testTableWriteRoundTrip() throws IOException {
    final File folder = JniWorkspace.getDefault().getSubDir("test");
    final String fileName = String.format("test-write-%s.tmp", UUID.randomUUID());
    final RowType schema = NATION_FILE.schema();

    // Read the sample nation file.
    final File file = NATION_FILE.file();
    final TableScanNode scanNode1 = newSampleTableScanNode("id-1", schema);
    final ConnectorSplit split1 = newSampleSplit(file);
    final TableWriteNode tableWriteNode =
        newSampleTableWriteNode("id-2", schema, folder, fileName, scanNode1);
    final Query query1 = new Query(tableWriteNode, queryConfig(), ConnectorConfig.empty());
    final QueryTask task1 = session.queryOps().execute(query1);
    task1.addSplit(scanNode1.getId(), split1);
    task1.noMoreSplits(scanNode1.getId());
    ExportIteratorTests.assertIterator(task1)
        .assertNumRowVectors(1)
        .assertRowVectorTypeJson(
            0, ResourceTests.readResourceAsString("query-output-type/tpch-table-write-1.json"))
        .run();

    // Read the file we just wrote.
    final File writtenFile = folder.toPath().resolve(fileName).toFile();
    ;
    final TableScanNode scanNode2 = newSampleTableScanNode("id-1", schema);
    final ConnectorSplit splits2 = newSampleSplit(writtenFile);
    final Query query2 = new Query(scanNode2, queryConfig(), ConnectorConfig.empty());
    final QueryTask task2 = session.queryOps().execute(query2);
    task2.addSplit(scanNode2.getId(), splits2);
    task2.noMoreSplits(scanNode2.getId());
    ExportIteratorTests.assertIterator(task2)
        .assertNumRowVectors(1)
        .assertRowVectorToString(
            0, ResourceTests.readResourceAsString("query-output/tpch-table-scan-nation.tsv"))
        .run();
  }
}
