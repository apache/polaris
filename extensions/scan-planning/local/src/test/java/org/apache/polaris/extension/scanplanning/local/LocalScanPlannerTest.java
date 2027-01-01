/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.polaris.extension.scanplanning.local;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.rest.PlanStatus;
import org.apache.iceberg.rest.RESTSerializers;
import org.apache.iceberg.rest.requests.PlanTableScanRequest;
import org.apache.iceberg.rest.responses.PlanTableScanResponse;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.apache.polaris.extension.scanplanning.spi.ScanPlanner.ScanPlan;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class LocalScanPlannerTest {

  private static final Namespace NAMESPACE = Namespace.of("ns");
  private static final TableIdentifier TABLE = TableIdentifier.of(NAMESPACE, "tbl");
  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.optional(1, "id", Types.IntegerType.get()),
          Types.NestedField.optional(2, "Data", Types.IntegerType.get()));
  private static final ObjectMapper MAPPER = new ObjectMapper();

  static {
    RESTSerializers.registerAll(MAPPER);
  }

  private final LocalScanPlanner planner = new LocalScanPlanner();
  private InMemoryCatalog catalog;

  @BeforeEach
  void setUp() {
    catalog = new InMemoryCatalog();
    catalog.initialize("test", Map.of());
    catalog.createNamespace(NAMESPACE);
  }

  @AfterEach
  void tearDown() throws IOException {
    catalog.close();
  }

  @Test
  void plansCurrentSnapshotByDefault() {
    Table table = catalog.createTable(TABLE, SCHEMA);
    append(table, dataFile(table, "f1", 1, 10));
    append(table, dataFile(table, "f2", 11, 20));

    assertThat(plannedFiles(table, request().build())).containsExactlyInAnyOrder("f1", "f2");
  }

  @Test
  void plansNothingForTableWithoutSnapshots() {
    Table table = catalog.createTable(TABLE, SCHEMA);

    assertThat(plannedFiles(table, request().build())).isEmpty();
  }

  @Test
  void plansRequestedSnapshot() {
    Table table = catalog.createTable(TABLE, SCHEMA);
    long first = append(table, dataFile(table, "f1", 1, 10));
    append(table, dataFile(table, "f2", 11, 20));

    assertThat(plannedFiles(table, request().withSnapshotId(first).build())).containsExactly("f1");
  }

  @ParameterizedTest
  @CsvSource({"true, id", "false, ID"})
  void filterSkipsFiles(boolean caseSensitive, String column) {
    Table table = catalog.createTable(TABLE, SCHEMA);
    append(table, dataFile(table, "f1", 1, 10));
    append(table, dataFile(table, "f2", 11, 20));

    assertThat(
            plannedFiles(
                table,
                request()
                    .withCaseSensitive(caseSensitive)
                    .withFilter(Expressions.equal(column, 15))
                    .build()))
        .containsExactly("f2");
  }

  @Test
  void includesDeleteFiles() {
    Table table = catalog.createTable(TABLE, SCHEMA);
    append(table, dataFile(table, "f1", 1, 10));
    DeleteFile deletes =
        FileMetadata.deleteFileBuilder(table.spec())
            .ofPositionDeletes()
            .withPath("d1")
            .withFormat(FileFormat.PARQUET)
            .withFileSizeInBytes(10)
            .withRecordCount(1)
            .build();
    table.newRowDelta().addDeletes(deletes).commit();

    assertThat(plan(table, request().build()))
        .singleElement()
        .satisfies(task ->
            assertThat(task.deletes()).extracting(DeleteFile::location).containsExactly("d1"));
  }

  /**
   * A branch is read with the table schema: a filter on a column that was dropped and added again
   * must not be evaluated against the old column of the snapshot schema.
   */
  @ParameterizedTest
  @CsvSource({"false, false, f1", "false, true, f1", "true, false, ''", "true, true, ''"})
  void bindsFilterToRequestedSchema(
      boolean useSnapshotSchema, boolean currentSnapshot, String expected) {
    Table table = catalog.createTable(TABLE, SCHEMA);
    long snapshot = append(table, dataFile(table, "f1", 1, 10));
    table.updateSchema().deleteColumn("id").commit();
    table.updateSchema().addColumn("id", Types.IntegerType.get()).commit();
    if (!currentSnapshot) {
      append(table, dataFile(table, "f2", 1, 10));
    }

    // 100 is out of the bounds of the old "id". The new "id" is null in f1, so it has no bounds.
    assertThat(
            plannedFiles(
                table,
                request()
                    .withSnapshotId(snapshot)
                    .withUseSnapshotSchema(useSnapshotSchema)
                    .withFilter(Expressions.equal("id", 100))
                    .build()))
        .isEqualTo(expected.isEmpty() ? List.of() : List.of(expected));
  }

  @Test
  void acceptsSelectWithFilterOnOtherColumn() {
    Table table = catalog.createTable(TABLE, SCHEMA);
    long snapshot = append(table, dataFile(table, "f1", 1, 10));
    table.updateSchema().addColumn("added", Types.IntegerType.get()).commit();

    assertThat(
            plannedFiles(
                table,
                request()
                    .withSnapshotId(snapshot)
                    .withSelect(List.of("id"))
                    .withFilter(Expressions.isNull("added"))
                    .build()))
        .containsExactly("f1");
  }

  @ParameterizedTest
  @CsvSource({"true, Data", "false, data"})
  void returnsStatsOnlyForRequestedFields(boolean caseSensitive, String field) {
    Table table = catalog.createTable(TABLE, SCHEMA);
    append(table, dataFile(table, "f1", 1, 10));

    assertThat(plan(table, request().build()))
        .singleElement()
        .satisfies(task -> assertThat(task.file().lowerBounds()).isNull());
    assertThat(
            plan(
                table,
                request().withCaseSensitive(caseSensitive).withStatsFields(List.of(field)).build()))
        .singleElement()
        .satisfies(task -> assertThat(task.file().lowerBounds()).containsOnlyKeys(2));
  }

  @Test
  void rejectsUnknownStatsField() {
    Table table = catalog.createTable(TABLE, SCHEMA);
    append(table, dataFile(table, "f1", 1, 10));

    assertThatThrownBy(
            () -> plan(table, request().withStatsFields(List.of("id", "missing")).build()))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("missing");
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void rejectsUnknownFilterColumn(boolean hasSnapshot) {
    Table table = catalog.createTable(TABLE, SCHEMA);
    if (hasSnapshot) {
      append(table, dataFile(table, "f1", 1, 10));
    }

    assertThatThrownBy(
            () -> plan(table, request().withFilter(Expressions.equal("missing", 1)).build()))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("missing");
  }

  @ParameterizedTest
  @MethodSource
  void rejectsInvalidFilter(Expression filter, String message) {
    Table table =
        catalog.createTable(
            TABLE,
            new Schema(
                Types.NestedField.optional(1, "day", Types.DateType.get()),
                Types.NestedField.optional(2, "nanos", Types.TimestampNanoType.withoutZone()),
                Types.NestedField.optional(
                    3, "numbers", Types.ListType.ofOptional(4, Types.IntegerType.get()))),
            PartitionSpec.unpartitioned(),
            Map.of(TableProperties.FORMAT_VERSION, "3"));

    assertThatThrownBy(() -> plan(table, request().withFilter(filter).build()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(message);
  }

  static Stream<Arguments> rejectsInvalidFilter() {
    return Stream.of(
        Arguments.of(Expressions.equal("day", "2026-02-30"), "2026-02-30"),
        // Nanosecond timestamps end in 2262.
        Arguments.of(Expressions.lessThan("nanos", "9999-12-31T00:00:00"), "long overflow"),
        Arguments.of(
            Expressions.isNull(Expressions.transform("day", Transforms.fromString("missing"))),
            "missing"),
        // Iceberg fails with a NullPointerException while it builds the error message.
        Arguments.of(Expressions.startsWith("numbers.element", "1"), "Invalid filter"));
  }

  @Test
  void rejectsUnknownSnapshot() {
    Table table = catalog.createTable(TABLE, SCHEMA);

    assertThatThrownBy(() -> plan(table, request().withSnapshotId(42L).build()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("42");
  }

  /** The specs in the plan must match the types of the partition values read by the scan. */
  @ParameterizedTest
  @CsvSource({"true, true", "true, false", "false, true", "false, false"})
  void planIsSerializableAfterPartitionColumnPromotion(
      boolean useSnapshotSchema, boolean olderSnapshot) throws IOException {
    Table table =
        catalog.createTable(
            TABLE, SCHEMA, PartitionSpec.builderFor(SCHEMA).identity("Data").build());
    long snapshot = append(table, partitionedFile(table, "f1", 7));
    table.updateSchema().updateColumn("Data", Types.LongType.get()).commit();
    if (olderSnapshot) {
      append(table, partitionedFile(table, "f2", 8L));
    }

    PlanTableScanRequest request =
        request().withSnapshotId(snapshot).withUseSnapshotSchema(useSnapshotSchema).build();
    assertThat(serializedPlan(table, request)).contains("\"f1\"");
  }

  private static PlanTableScanRequest.Builder request() {
    return PlanTableScanRequest.builder();
  }

  private List<FileScanTask> plan(Table table, PlanTableScanRequest request) {
    try (CloseableIterable<FileScanTask> tasks =
        planner.planTableScan(table, request).fileScanTasks()) {
      return StreamSupport.stream(tasks.spliterator(), false).toList();
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private List<String> plannedFiles(Table table, PlanTableScanRequest request) {
    return plan(table, request).stream().map(task -> task.file().location()).toList();
  }

  private String serializedPlan(Table table, PlanTableScanRequest request) throws IOException {
    ScanPlan plan = planner.planTableScan(table, request);
    try (CloseableIterable<FileScanTask> tasks = plan.fileScanTasks()) {
      return MAPPER.writeValueAsString(
          PlanTableScanResponse.builder(plan.specsById())
              .withPlanStatus(PlanStatus.COMPLETED)
              .withPlanId("plan")
              .withFileScanTasks(StreamSupport.stream(tasks.spliterator(), false).toList())
              .build());
    }
  }

  private static long append(Table table, DataFile file) {
    table.newAppend().appendFile(file).commit();
    return table.currentSnapshot().snapshotId();
  }

  /** A data file with the same bounds for both columns of {@link #SCHEMA}. */
  private static DataFile dataFile(Table table, String path, int lower, int upper) {
    Map<Integer, Long> counts = Map.of(1, 10L, 2, 10L);
    Map<Integer, Long> nulls = Map.of(1, 0L, 2, 0L);
    return DataFiles.builder(table.spec())
        .withPath(path)
        .withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(10)
        .withMetrics(new Metrics(10L, null, counts, nulls, null, bounds(lower), bounds(upper)))
        .build();
  }

  private static Map<Integer, ByteBuffer> bounds(int value) {
    return Map.of(
        1, Conversions.toByteBuffer(Types.IntegerType.get(), value),
        2, Conversions.toByteBuffer(Types.IntegerType.get(), value));
  }

  private static DataFile partitionedFile(Table table, String path, Object partitionValue) {
    return DataFiles.builder(table.spec())
        .withPath(path)
        .withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(10)
        .withRecordCount(1)
        .withPartition(new SingleValue(partitionValue))
        .build();
  }

  private record SingleValue(Object value) implements StructLike {
    @Override
    public int size() {
      return 1;
    }

    @Override
    public <T> T get(int pos, Class<T> javaClass) {
      return javaClass.cast(value);
    }

    @Override
    public <T> void set(int pos, T newValue) {
      throw new UnsupportedOperationException();
    }
  }
}
