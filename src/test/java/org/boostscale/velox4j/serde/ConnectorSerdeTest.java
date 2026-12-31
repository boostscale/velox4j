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
package org.boostscale.velox4j.serde;

import java.util.Collections;
import java.util.Map;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import org.boostscale.velox4j.connector.*;
import org.boostscale.velox4j.filter.AlwaysTrue;
import org.boostscale.velox4j.test.Velox4jTests;
import org.boostscale.velox4j.type.IntegerType;

public class ConnectorSerdeTest {
  @BeforeClass
  public static void beforeClass() {
    Velox4jTests.ensureInitialized();
  }

  @Test
  public void testFileFormat() {
    final FileFormat in = FileFormat.DWRF;
    final String json = SerdeTests.testJavaBeanRoundTrip(in).getJson();
    Assert.assertEquals("\"dwrf\"", json);
  }

  @Test
  public void testFileFormats() {
    for (FileFormat format : FileFormat.values()) {
      SerdeTests.testISerializableRoundTrip(
          new HiveConnectorSplit(
              "connector-1",
              0,
              true,
              "path/to/file",
              format,
              0,
              100,
              ImmutableMap.of(),
              null,
              null,
              ImmutableMap.of(),
              null,
              ImmutableMap.of(),
              ImmutableMap.of(),
              null,
              null));
    }
  }

  @Test
  public void testProperties() {
    final FileProperties in =
        new FileProperties(100L, 50L, 4096L, "extra", ImmutableMap.of("k", "v"));
    SerdeTests.testJavaBeanRoundTrip(in);
  }

  @Test
  public void testPropertiesWithMissingFields() {
    final FileProperties in = new FileProperties(100L, null, null, null, null);
    SerdeTests.testJavaBeanRoundTrip(in);
  }

  @Test
  public void testSubfieldFilter() {
    final SubfieldFilter in = new SubfieldFilter("complex_type[1][\"foo\"].id", new AlwaysTrue());
    SerdeTests.testJavaBeanRoundTrip(in);
  }

  @Test
  public void testAssignment() {
    final Assignment assignment = new Assignment("foo", SerdeTests.newSampleHiveColumnHandle());
    SerdeTests.testJavaBeanRoundTrip(assignment);
  }

  @Test
  public void testRowIdProperties() {
    final RowIdProperties in = new RowIdProperties(5, 10, "UUID-100");
    SerdeTests.testJavaBeanRoundTrip(in);
  }

  @Test
  public void testHiveColumnHandle() {
    final ColumnHandle handle = SerdeTests.newSampleHiveColumnHandle();
    SerdeTests.testISerializableRoundTrip(handle);
  }

  @Test
  public void testColumnTypes() {
    for (ColumnType type : ColumnType.values()) {
      SerdeTests.testISerializableRoundTrip(
          new HiveColumnHandle(
              "foo", type, new IntegerType(), new IntegerType(), ImmutableList.of()));
    }
  }

  @Test
  public void testHiveConnectorSplit() {
    final ConnectorSplit split = SerdeTests.newSampleHiveSplit();
    SerdeTests.testISerializableRoundTrip(split);
  }

  @Test
  public void testHiveConnectorSplitWithMissingFields() {
    final ConnectorSplit split = SerdeTests.newSampleHiveSplitWithMissingFields();
    SerdeTests.testISerializableRoundTrip(split);
  }

  @Test
  public void testHiveConnectorSplitWithNullPartitionValue() {
    final Map<String, String> partitionKeys = Collections.singletonMap("day", null);
    final HiveConnectorSplit split =
        new HiveConnectorSplit(
            "connector-1",
            0,
            true,
            "path/to/file",
            FileFormat.PARQUET,
            0,
            100,
            partitionKeys,
            null,
            null,
            ImmutableMap.of(),
            null,
            ImmutableMap.of(),
            ImmutableMap.of(),
            null,
            null);
    final HiveConnectorSplit result =
        (HiveConnectorSplit) SerdeTests.testISerializableRoundTrip(split).getObj();
    Assert.assertEquals(partitionKeys, result.getPartitionKeys());
  }

  @Test
  public void testHiveTableHandle() {
    final ConnectorTableHandle handle =
        SerdeTests.newSampleHiveTableHandle(SerdeTests.newSampleOutputType());
    SerdeTests.testISerializableRoundTrip(handle);
  }

  @Test
  public void testHiveTableHandleWithMissingFields() {
    SerdeTests.testISerializableRoundTrip(
        new HiveTableHandle(
            "connector-1", "tab-1", ImmutableList.of(), null, null, ImmutableMap.of()));
  }

  @Test
  public void testExternalStreamConnectorSplit() {
    final ConnectorSplit split = new ExternalStreamConnectorSplit("id-1", 100);
    SerdeTests.testISerializableRoundTrip(split);
  }

  @Test
  public void testExternalStreamTableHandle() {
    final ExternalStreamTableHandle handle = new ExternalStreamTableHandle("id-1");
    SerdeTests.testISerializableRoundTrip(handle);
  }

  @Test
  public void testLocationHandle() {
    final LocationHandle handle = SerdeTests.newSampleLocationHandle();
    SerdeTests.testISerializableRoundTrip(handle);
  }

  @Test
  public void testTableTypes() {
    for (LocationHandle.TableType type : LocationHandle.TableType.values()) {
      SerdeTests.testISerializableRoundTrip(
          new LocationHandle("/tmp/target-path", "/tmp/write-path", type, "target-file-name"));
    }
  }

  @Test
  public void testHiveBucketProperty() {
    final HiveBucketProperty hiveBucketProperty = SerdeTests.newSampleHiveBucketProperty();
    Assert.assertEquals(0, hiveBucketProperty.getNumUniqueKeyColumns());
    SerdeTests.testISerializableRoundTrip(hiveBucketProperty);
  }

  @Test
  public void testHiveBucketPropertyKinds() {
    final HiveBucketProperty sample = SerdeTests.newSampleHiveBucketProperty();
    for (HiveBucketProperty.Kind kind : HiveBucketProperty.Kind.values()) {
      SerdeTests.testISerializableRoundTrip(
          new HiveBucketProperty(
              kind,
              sample.getBucketCount(),
              sample.getBucketedBy(),
              sample.getBucketedTypes(),
              sample.getSortedBy()));
    }
  }

  @Test
  public void testHiveBucketPropertyWithUniqueKeyColumns() {
    final HiveBucketProperty sample = SerdeTests.newSampleHiveBucketProperty();
    final HiveBucketProperty property =
        new HiveBucketProperty(
            sample.getKind(),
            sample.getBucketCount(),
            sample.getBucketedBy(),
            sample.getBucketedTypes(),
            sample.getSortedBy(),
            1);
    final HiveBucketProperty result =
        (HiveBucketProperty) SerdeTests.testISerializableRoundTrip(property).getObj();
    Assert.assertEquals(1, result.getNumUniqueKeyColumns());
  }

  @Test
  public void testHiveBucketPropertyWithoutUniqueKeyColumns() {
    final String json = Serde.toJson(SerdeTests.newSampleHiveBucketProperty());
    final String legacyJson = json.replace(",\"numUniqueKeyColumns\":0", "");
    Assert.assertNotEquals(json, legacyJson);
    final HiveBucketProperty property = Serde.fromJson(legacyJson, HiveBucketProperty.class);
    Assert.assertEquals(0, property.getNumUniqueKeyColumns());
  }

  @Test
  public void testHiveInsertTableHandle() {
    final HiveInsertTableHandle hiveInsertTableHandle = SerdeTests.newSampleHiveInsertTableHandle();
    SerdeTests.testISerializableRoundTrip(hiveInsertTableHandle);
  }

  @Test
  public void testHiveInsertTableHandleWithMissingFields() {
    SerdeTests.testISerializableRoundTrip(newHiveInsertTableHandle(null));
  }

  @Test
  public void testCompressionKinds() {
    for (CompressionKind kind : CompressionKind.values()) {
      SerdeTests.testISerializableRoundTrip(newHiveInsertTableHandle(kind));
    }
  }

  private static HiveInsertTableHandle newHiveInsertTableHandle(CompressionKind compressionKind) {
    return new HiveInsertTableHandle(
        ImmutableList.of(SerdeTests.newSampleHiveColumnHandle()),
        SerdeTests.newSampleLocationHandle(),
        FileFormat.PARQUET,
        null,
        compressionKind,
        ImmutableMap.of(),
        true,
        new HiveInsertFileNameGenerator(),
        ImmutableMap.of());
  }

  @Test
  public void testHiveInsertFileNameGenerator() {
    final HiveInsertFileNameGenerator fileNameGenerator = new HiveInsertFileNameGenerator();
    SerdeTests.testISerializableRoundTrip(fileNameGenerator);
  }
}
