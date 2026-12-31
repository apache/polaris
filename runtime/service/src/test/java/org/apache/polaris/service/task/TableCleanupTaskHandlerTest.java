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
package org.apache.polaris.service.task;

import static org.apache.polaris.service.task.TaskTestUtils.TASK_LOCATION;
import static org.apache.polaris.service.task.TaskTestUtils.addTaskLocation;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.quarkus.test.InjectMock;
import io.quarkus.test.junit.QuarkusMock;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import java.io.IOException;
import java.time.Clock;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.PartitionStatisticsFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotParser;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.polaris.core.config.FeatureConfiguration;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.context.CallContext;
import org.apache.polaris.core.context.RealmContext;
import org.apache.polaris.core.entity.AsyncTaskType;
import org.apache.polaris.core.entity.PolarisBaseEntity;
import org.apache.polaris.core.entity.PolarisEntitySubType;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.entity.PolarisTaskConstants;
import org.apache.polaris.core.entity.TaskEntity;
import org.apache.polaris.core.entity.table.IcebergTableLikeEntity;
import org.apache.polaris.core.persistence.MetaStoreManagerFactory;
import org.apache.polaris.core.persistence.PolarisMetaStoreManager;
import org.apache.polaris.core.persistence.pagination.PageToken;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.slf4j.LoggerFactory;

@QuarkusTest
class TableCleanupTaskHandlerTest {
  @Inject Clock clock;
  @Inject MetaStoreManagerFactory metaStoreManagerFactory;
  @Inject PolarisMetaStoreManager metaStoreManager;
  @Inject CallContext callContext;
  @InjectMock TaskFileIOSupplier taskFileIOSupplier;

  private final RealmContext realmContext = () -> "realmName";

  private TableCleanupTaskHandler newTableCleanupTaskHandler(FileIO fileIO) {
    Mockito.when(taskFileIOSupplier.apply(Mockito.any(), Mockito.any())).thenReturn(fileIO);
    return new TableCleanupTaskHandler(
        Mockito.mock(), clock, metaStoreManagerFactory, taskFileIOSupplier);
  }

  @BeforeEach
  void setup() {
    QuarkusMock.installMockForType(realmContext, RealmContext.class);
  }

  @Test
  public void testTableCleanup() throws IOException {
    FileIO fileIO = new InMemoryFileIO();
    TableIdentifier tableIdentifier = TableIdentifier.of(Namespace.of("db1", "schema1"), "table1");
    TableCleanupTaskHandler handler = newTableCleanupTaskHandler(fileIO);
    long snapshotId = 100L;
    ManifestFile manifestFile =
        TaskTestUtils.manifestFile(
            fileIO,
            TASK_LOCATION + "manifest1.avro",
            snapshotId,
            "dataFile1.parquet",
            "dataFile2.parquet");
    TestSnapshot snapshot =
        TaskTestUtils.newSnapshot(
            fileIO, TASK_LOCATION + "manifestList.avro", 1, snapshotId, 99L, manifestFile);
    String metadataFile = "v1-49494949.metadata.json";
    StatisticsFile statisticsFile =
        TaskTestUtils.writeStatsFile(
            snapshot.snapshotId(),
            snapshot.sequenceNumber(),
            "/metadata/" + UUID.randomUUID() + ".stats",
            fileIO);
    TaskTestUtils.writeTableMetadata(fileIO, metadataFile, List.of(statisticsFile), snapshot);

    TaskEntity task =
        new TaskEntity.Builder()
            .setName("cleanup_" + tableIdentifier)
            .withTaskType(AsyncTaskType.ENTITY_CLEANUP_SCHEDULER)
            .withData(
                new IcebergTableLikeEntity.Builder(
                        PolarisEntitySubType.ICEBERG_TABLE, tableIdentifier, metadataFile)
                    .setName("table1")
                    .setCatalogId(1)
                    .setCreateTimestamp(100)
                    .build())
            .addInternalProperty(PolarisTaskConstants.CATALOG_NAME, "my_catalog")
            .build();
    task = addTaskLocation(task);
    Assertions.assertThatPredicate(handler::canHandleTask).accepts(task);

    handler.handleTask(task, callContext);

    assertThat(
            metaStoreManager
                .loadTasks(callContext.getPolarisCallContext(), "test", PageToken.fromLimit(2))
                .getEntities())
        .hasSize(2)
        .satisfiesExactlyInAnyOrder(
            taskEntity ->
                assertThat(taskEntity)
                    .returns(PolarisEntityType.TASK.getCode(), PolarisBaseEntity::getTypeCode)
                    .extracting(TaskEntity::of)
                    .returns(
                        "my_catalog",
                        entity ->
                            entity
                                .getInternalPropertiesAsMap()
                                .get(PolarisTaskConstants.CATALOG_NAME))
                    .returns(AsyncTaskType.MANIFEST_FILE_CLEANUP, TaskEntity::getTaskType)
                    .returns(
                        ManifestFileCleanupTaskHandler.ManifestCleanupTask.buildFrom(
                            tableIdentifier, manifestFile),
                        entity ->
                            entity.readData(
                                ManifestFileCleanupTaskHandler.ManifestCleanupTask.class)),
            taskEntity ->
                assertThat(taskEntity)
                    .returns(PolarisEntityType.TASK.getCode(), PolarisBaseEntity::getTypeCode)
                    .extracting(TaskEntity::of)
                    .returns(
                        "my_catalog",
                        entity ->
                            entity
                                .getInternalPropertiesAsMap()
                                .get(PolarisTaskConstants.CATALOG_NAME))
                    .returns(AsyncTaskType.BATCH_FILE_CLEANUP, TaskEntity::getTaskType)
                    .returns(
                        new BatchFileCleanupTaskHandler.BatchFileCleanupTask(
                            tableIdentifier,
                            List.of(snapshot.manifestListLocation(), statisticsFile.path()),
                            BatchFileCleanupTaskHandler.BatchFileType.TABLE_METADATA),
                        entity ->
                            entity.readData(
                                BatchFileCleanupTaskHandler.BatchFileCleanupTask.class)));
  }

  @Test
  @Timeout(60)
  public void testTableCleanupClampsNonPositiveBatchSize() throws IOException {
    FileIO fileIO = new InMemoryFileIO();
    TableIdentifier tableIdentifier = TableIdentifier.of(Namespace.of("db1", "schema1"), "table1");
    TableCleanupTaskHandler handler = newTableCleanupTaskHandler(fileIO);
    long snapshotId = 100L;
    ManifestFile manifestFile =
        TaskTestUtils.manifestFile(
            fileIO,
            TASK_LOCATION + "manifest1.avro",
            snapshotId,
            "dataFile1.parquet",
            "dataFile2.parquet");
    TestSnapshot snapshot =
        TaskTestUtils.newSnapshot(
            fileIO, TASK_LOCATION + "manifestList.avro", 1, snapshotId, 99L, manifestFile);
    String metadataFile = "v1-49494949.metadata.json";
    StatisticsFile statisticsFile =
        TaskTestUtils.writeStatsFile(
            snapshot.snapshotId(),
            snapshot.sequenceNumber(),
            "/metadata/" + UUID.randomUUID() + ".stats",
            fileIO);
    TaskTestUtils.writeTableMetadata(fileIO, metadataFile, List.of(statisticsFile), snapshot);

    TaskEntity task =
        new TaskEntity.Builder()
            .setName("cleanup_" + tableIdentifier)
            .withTaskType(AsyncTaskType.ENTITY_CLEANUP_SCHEDULER)
            .withData(
                new IcebergTableLikeEntity.Builder(
                        PolarisEntitySubType.ICEBERG_TABLE, tableIdentifier, metadataFile)
                    .setName("table1")
                    .setCatalogId(1)
                    .setCreateTimestamp(100)
                    .build())
            .build();
    task = addTaskLocation(task);
    Assertions.assertThatPredicate(handler::canHandleTask).accepts(task);

    RealmConfig realmConfig = Mockito.mock(RealmConfig.class);
    CallContext mockCallContext = Mockito.mock(CallContext.class);
    Mockito.when(mockCallContext.getRealmConfig()).thenReturn(realmConfig);
    Mockito.when(mockCallContext.getRealmContext()).thenReturn(realmContext);
    Mockito.when(mockCallContext.getPolarisCallContext())
        .thenReturn(callContext.getPolarisCallContext());
    Mockito.when(realmConfig.getConfig(FeatureConfiguration.TABLE_METADATA_CLEANUP_BATCH_SIZE))
        .thenReturn(0);

    handler.handleTask(task, mockCallContext);

    // batchSize=0 is clamped to 1, so the two metadata files (manifest list + stats file)
    // are split into two BATCH_FILE_CLEANUP tasks, plus one MANIFEST_FILE_CLEANUP task.
    assertThat(
            metaStoreManager
                .loadTasks(callContext.getPolarisCallContext(), "test", PageToken.fromLimit(5))
                .getEntities())
        .hasSize(3);
  }

  @Test
  public void testTableCleanupHandlesAlreadyDeletedMetadata() throws IOException {
    FileIO fileIO =
        new InMemoryFileIO() {
          @Override
          public void close() {
            // no-op
          }
        };
    TableIdentifier tableIdentifier = TableIdentifier.of(Namespace.of("db1", "schema1"), "table1");
    TableCleanupTaskHandler handler = newTableCleanupTaskHandler(fileIO);
    long snapshotId = 100L;
    ManifestFile manifestFile =
        TaskTestUtils.manifestFile(
            fileIO,
            TASK_LOCATION + "manifest1.avro",
            snapshotId,
            "dataFile1.parquet",
            "dataFile2.parquet");
    TestSnapshot snapshot =
        TaskTestUtils.newSnapshot(
            fileIO, TASK_LOCATION + "manifestList.avro", 1, snapshotId, 99L, manifestFile);
    String metadataFile = "v1-49494949.metadata.json";
    TaskTestUtils.writeTableMetadata(fileIO, metadataFile, snapshot);

    IcebergTableLikeEntity icebergTableLikeEntity =
        new IcebergTableLikeEntity.Builder(
                PolarisEntitySubType.ICEBERG_TABLE, tableIdentifier, metadataFile)
            .setName("table1")
            .setCatalogId(1)
            .setCreateTimestamp(100)
            .build();
    TaskEntity task =
        new TaskEntity.Builder()
            .setName("cleanup_" + tableIdentifier)
            .withTaskType(AsyncTaskType.ENTITY_CLEANUP_SCHEDULER)
            .withData(icebergTableLikeEntity)
            .build();
    task = addTaskLocation(task);
    Assertions.assertThatPredicate(handler::canHandleTask).accepts(task);

    // handle the same task twice
    // the first one should successfully delete the metadata
    handler.handleTask(task, callContext);
    handler.handleTask(task, callContext);

    // both tasks successfully executed, but only one should queue subtasks
    assertThat(
            metaStoreManager
                .loadTasks(callContext.getPolarisCallContext(), "test", PageToken.fromLimit(5))
                .getEntities())
        .hasSize(2);
  }

  @Test
  public void testTableCleanupDuplicatesTasksIfFileStillExists() throws IOException {
    FileIO fileIO =
        new InMemoryFileIO() {
          @Override
          public void deleteFile(String location) {
            LoggerFactory.getLogger(TableCleanupTaskHandler.class)
                .info(
                    "Not deleting file at location {} to simulate concurrent tasks runs", location);
            // don't do anything
          }

          @Override
          public void close() {
            // no-op
          }
        };
    TableIdentifier tableIdentifier = TableIdentifier.of(Namespace.of("db1", "schema1"), "table1");
    TableCleanupTaskHandler handler = newTableCleanupTaskHandler(fileIO);
    long snapshotId = 100L;
    ManifestFile manifestFile =
        TaskTestUtils.manifestFile(
            fileIO,
            TASK_LOCATION + "manifest1.avro",
            snapshotId,
            "dataFile1.parquet",
            "dataFile2.parquet");
    TestSnapshot snapshot =
        TaskTestUtils.newSnapshot(
            fileIO, TASK_LOCATION + "manifestList.avro", 1, snapshotId, 99L, manifestFile);
    String metadataFile = "v1-49494949.metadata.json";
    TaskTestUtils.writeTableMetadata(fileIO, metadataFile, snapshot);

    TaskEntity task =
        new TaskEntity.Builder()
            .setName("cleanup_" + tableIdentifier)
            .withTaskType(AsyncTaskType.ENTITY_CLEANUP_SCHEDULER)
            .withData(
                new IcebergTableLikeEntity.Builder(
                        PolarisEntitySubType.ICEBERG_TABLE, tableIdentifier, metadataFile)
                    .setName("table1")
                    .setCatalogId(1)
                    .setCreateTimestamp(100)
                    .build())
            .build();
    task = addTaskLocation(task);
    Assertions.assertThatPredicate(handler::canHandleTask).accepts(task);

    // handle the same task twice
    // the first one should successfully delete the metadata
    handler.handleTask(task, callContext);
    handler.handleTask(task, callContext);

    // both tasks successfully executed, but only one should queue subtasks
    assertThat(
            metaStoreManager
                .loadTasks(callContext.getPolarisCallContext(), "test", PageToken.fromLimit(5))
                .getEntities())
        .hasSize(4)
        .satisfiesExactlyInAnyOrder(
            taskEntity ->
                assertThat(taskEntity)
                    .returns(PolarisEntityType.TASK.getCode(), PolarisBaseEntity::getTypeCode)
                    .extracting(TaskEntity::of)
                    .returns(AsyncTaskType.BATCH_FILE_CLEANUP, TaskEntity::getTaskType)
                    .returns(
                        new BatchFileCleanupTaskHandler.BatchFileCleanupTask(
                            tableIdentifier,
                            List.of(snapshot.manifestListLocation()),
                            BatchFileCleanupTaskHandler.BatchFileType.TABLE_METADATA),
                        entity ->
                            entity.readData(
                                BatchFileCleanupTaskHandler.BatchFileCleanupTask.class)),
            taskEntity ->
                assertThat(taskEntity)
                    .returns(PolarisEntityType.TASK.getCode(), PolarisBaseEntity::getTypeCode)
                    .extracting(TaskEntity::of)
                    .returns(AsyncTaskType.BATCH_FILE_CLEANUP, TaskEntity::getTaskType)
                    .returns(
                        new BatchFileCleanupTaskHandler.BatchFileCleanupTask(
                            tableIdentifier,
                            List.of(snapshot.manifestListLocation()),
                            BatchFileCleanupTaskHandler.BatchFileType.TABLE_METADATA),
                        entity ->
                            entity.readData(
                                BatchFileCleanupTaskHandler.BatchFileCleanupTask.class)),
            taskEntity ->
                assertThat(taskEntity)
                    .returns(PolarisEntityType.TASK.getCode(), PolarisBaseEntity::getTypeCode)
                    .extracting(TaskEntity::of)
                    .returns(AsyncTaskType.MANIFEST_FILE_CLEANUP, TaskEntity::getTaskType)
                    .returns(
                        ManifestFileCleanupTaskHandler.ManifestCleanupTask.buildFrom(
                            tableIdentifier, manifestFile),
                        entity ->
                            entity.readData(
                                ManifestFileCleanupTaskHandler.ManifestCleanupTask.class)),
            taskEntity ->
                assertThat(taskEntity)
                    .returns(PolarisEntityType.TASK.getCode(), PolarisBaseEntity::getTypeCode)
                    .extracting(TaskEntity::of)
                    .returns(AsyncTaskType.MANIFEST_FILE_CLEANUP, TaskEntity::getTaskType)
                    .returns(
                        ManifestFileCleanupTaskHandler.ManifestCleanupTask.buildFrom(
                            tableIdentifier, manifestFile),
                        entity ->
                            entity.readData(
                                ManifestFileCleanupTaskHandler.ManifestCleanupTask.class)));
  }

  @Test
  public void testTableCleanupMultipleSnapshots() throws IOException {
    FileIO fileIO = new InMemoryFileIO();
    TableIdentifier tableIdentifier = TableIdentifier.of(Namespace.of("db1", "schema1"), "table1");
    TableCleanupTaskHandler handler = newTableCleanupTaskHandler(fileIO);
    long snapshotId1 = 100L;
    ManifestFile manifestFile1 =
        TaskTestUtils.manifestFile(
            fileIO,
            TASK_LOCATION + "manifest1.avro",
            snapshotId1,
            "dataFile1.parquet",
            "dataFile2.parquet");
    ManifestFile manifestFile2 =
        TaskTestUtils.manifestFile(
            fileIO,
            TASK_LOCATION + "manifest2.avro",
            snapshotId1,
            "dataFile3.parquet",
            "dataFile4.parquet");
    Snapshot snapshot =
        TaskTestUtils.newSnapshot(
            fileIO,
            TASK_LOCATION + "manifestList.avro",
            1,
            snapshotId1,
            99L,
            manifestFile1,
            manifestFile2);
    ManifestFile manifestFile3 =
        TaskTestUtils.manifestFile(
            fileIO,
            TASK_LOCATION + "manifest3.avro",
            snapshot.snapshotId() + 1,
            "dataFile5.parquet");
    Snapshot snapshot2 =
        TaskTestUtils.newSnapshot(
            fileIO,
            TASK_LOCATION + "manifestList2.avro",
            snapshot.sequenceNumber() + 1,
            snapshot.snapshotId() + 1,
            snapshot.snapshotId(),
            manifestFile1,
            manifestFile3); // exclude manifest2 from the new snapshot
    String metadataFile = "v1-295495059.metadata.json";
    StatisticsFile statisticsFile1 =
        TaskTestUtils.writeStatsFile(
            snapshot.snapshotId(),
            snapshot.sequenceNumber(),
            "/metadata/" + UUID.randomUUID() + ".stats",
            fileIO);
    StatisticsFile statisticsFile2 =
        TaskTestUtils.writeStatsFile(
            snapshot2.snapshotId(),
            snapshot2.sequenceNumber(),
            "/metadata/" + UUID.randomUUID() + ".stats",
            fileIO);
    TaskTestUtils.writeTableMetadata(
        fileIO, metadataFile, List.of(statisticsFile1, statisticsFile2), snapshot, snapshot2);

    TaskEntity task =
        new TaskEntity.Builder()
            .setName("cleanup_" + tableIdentifier)
            .withTaskType(AsyncTaskType.ENTITY_CLEANUP_SCHEDULER)
            .withData(
                new IcebergTableLikeEntity.Builder(
                        PolarisEntitySubType.ICEBERG_TABLE, tableIdentifier, metadataFile)
                    .setName("table1")
                    .setCatalogId(1)
                    .setCreateTimestamp(100)
                    .build())
            .build();
    task = addTaskLocation(task);
    Assertions.assertThatPredicate(handler::canHandleTask).accepts(task);

    handler.handleTask(task, callContext);

    List<PolarisBaseEntity> entities =
        metaStoreManager
            .loadTasks(callContext.getPolarisCallContext(), "test", PageToken.fromLimit(5))
            .getEntities();

    List<PolarisBaseEntity> manifestCleanupTasks =
        entities.stream()
            .filter(entity -> {
              AsyncTaskType taskType = TaskEntity.of(entity).getTaskType();
              return taskType == AsyncTaskType.MANIFEST_FILE_CLEANUP;
            })
            .toList();
    List<PolarisBaseEntity> metadataCleanupTasks =
        entities.stream()
            .filter(entity -> {
              AsyncTaskType taskType = TaskEntity.of(entity).getTaskType();
              return taskType == AsyncTaskType.BATCH_FILE_CLEANUP;
            })
            .toList();

    assertThat(metadataCleanupTasks)
        .hasSize(1)
        .satisfiesExactlyInAnyOrder(taskEntity ->
            assertThat(taskEntity)
                .returns(PolarisEntityType.TASK.getCode(), PolarisBaseEntity::getTypeCode)
                .extracting(TaskEntity::of)
                .returns(
                    new BatchFileCleanupTaskHandler.BatchFileCleanupTask(
                        tableIdentifier,
                        List.of(
                            snapshot.manifestListLocation(),
                            snapshot2.manifestListLocation(),
                            statisticsFile1.path(),
                            statisticsFile2.path()),
                        BatchFileCleanupTaskHandler.BatchFileType.TABLE_METADATA),
                    entity ->
                        entity.readData(BatchFileCleanupTaskHandler.BatchFileCleanupTask.class)));

    assertThat(manifestCleanupTasks)
        // all three manifests should be present, even though one is excluded from the latest
        // snapshot
        .hasSize(3)
        .satisfiesExactlyInAnyOrder(
            taskEntity ->
                assertThat(taskEntity)
                    .returns(PolarisEntityType.TASK.getCode(), PolarisBaseEntity::getTypeCode)
                    .extracting(TaskEntity::of)
                    .returns(
                        ManifestFileCleanupTaskHandler.ManifestCleanupTask.buildFrom(
                            tableIdentifier, manifestFile1),
                        entity ->
                            entity.readData(
                                ManifestFileCleanupTaskHandler.ManifestCleanupTask.class)),
            taskEntity ->
                assertThat(taskEntity)
                    .returns(PolarisEntityType.TASK.getCode(), PolarisBaseEntity::getTypeCode)
                    .extracting(TaskEntity::of)
                    .returns(
                        ManifestFileCleanupTaskHandler.ManifestCleanupTask.buildFrom(
                            tableIdentifier, manifestFile2),
                        entity ->
                            entity.readData(
                                ManifestFileCleanupTaskHandler.ManifestCleanupTask.class)),
            taskEntity ->
                assertThat(taskEntity)
                    .returns(PolarisEntityType.TASK.getCode(), PolarisBaseEntity::getTypeCode)
                    .extracting(TaskEntity::of)
                    .returns(
                        ManifestFileCleanupTaskHandler.ManifestCleanupTask.buildFrom(
                            tableIdentifier, manifestFile3),
                        entity ->
                            entity.readData(
                                ManifestFileCleanupTaskHandler.ManifestCleanupTask.class)));
  }

  @Test
  public void testTableCleanupMultipleMetadata() throws IOException {
    FileIO fileIO = new InMemoryFileIO();
    TableIdentifier tableIdentifier = TableIdentifier.of(Namespace.of("db1", "schema1"), "table1");
    TableCleanupTaskHandler handler = newTableCleanupTaskHandler(fileIO);
    long snapshotId1 = 100L;
    ManifestFile manifestFile1 =
        TaskTestUtils.manifestFile(
            fileIO,
            TASK_LOCATION + "manifest1.avro",
            snapshotId1,
            "dataFile1.parquet",
            "dataFile2.parquet");
    ManifestFile manifestFile2 =
        TaskTestUtils.manifestFile(
            fileIO,
            TASK_LOCATION + "manifest2.avro",
            snapshotId1,
            "dataFile3.parquet",
            "dataFile4.parquet");
    Snapshot snapshot =
        TaskTestUtils.newSnapshot(
            fileIO,
            TASK_LOCATION + "manifestList.avro",
            1,
            snapshotId1,
            99L,
            manifestFile1,
            manifestFile2);
    StatisticsFile statisticsFile1 =
        TaskTestUtils.writeStatsFile(
            snapshot.snapshotId(),
            snapshot.sequenceNumber(),
            "/metadata/" + UUID.randomUUID() + ".stats",
            fileIO);
    PartitionStatisticsFile partitionStatisticsFile1 =
        TaskTestUtils.writePartitionStatsFile(
            snapshot.snapshotId(),
            "/metadata/" + "partition-stats-" + UUID.randomUUID() + ".parquet",
            fileIO);
    String firstMetadataFile = "v1-295495059.metadata.json";
    TableMetadata firstMetadata =
        TaskTestUtils.writeTableMetadata(
            fileIO,
            firstMetadataFile,
            List.of(statisticsFile1),
            List.of(partitionStatisticsFile1),
            snapshot);
    assertThat(TaskUtils.exists(firstMetadataFile, fileIO)).isTrue();

    ManifestFile manifestFile3 =
        TaskTestUtils.manifestFile(
            fileIO,
            TASK_LOCATION + "manifest3.avro",
            snapshot.snapshotId() + 1,
            "dataFile5.parquet");
    Snapshot snapshot2 =
        TaskTestUtils.newSnapshot(
            fileIO,
            TASK_LOCATION + "manifestList2.avro",
            snapshot.sequenceNumber() + 1,
            snapshot.snapshotId() + 1,
            snapshot.snapshotId(),
            manifestFile1,
            manifestFile3); // exclude manifest2 from the new snapshot
    StatisticsFile statisticsFile2 =
        TaskTestUtils.writeStatsFile(
            snapshot2.snapshotId(),
            snapshot2.sequenceNumber(),
            "/metadata/" + UUID.randomUUID() + ".stats",
            fileIO);
    PartitionStatisticsFile partitionStatisticsFile2 =
        TaskTestUtils.writePartitionStatsFile(
            snapshot2.snapshotId(),
            "/metadata/" + "partition-stats-" + UUID.randomUUID() + ".parquet",
            fileIO);
    String secondMetadataFile = "v1-295495060.metadata.json";
    TaskTestUtils.writeTableMetadata(
        fileIO,
        secondMetadataFile,
        firstMetadata,
        firstMetadataFile,
        List.of(statisticsFile2),
        List.of(partitionStatisticsFile2),
        snapshot2);
    assertThat(TaskUtils.exists(firstMetadataFile, fileIO)).isTrue();
    assertThat(TaskUtils.exists(secondMetadataFile, fileIO)).isTrue();

    TaskEntity task =
        new TaskEntity.Builder()
            .setName("cleanup_" + tableIdentifier)
            .withTaskType(AsyncTaskType.ENTITY_CLEANUP_SCHEDULER)
            .withData(
                new IcebergTableLikeEntity.Builder(
                        PolarisEntitySubType.ICEBERG_TABLE, tableIdentifier, secondMetadataFile)
                    .setName("table1")
                    .setCatalogId(1)
                    .setCreateTimestamp(100)
                    .build())
            .build();
    task = addTaskLocation(task);

    Assertions.assertThatPredicate(handler::canHandleTask).accepts(task);

    handler.handleTask(task, callContext);

    List<PolarisBaseEntity> entities =
        metaStoreManager
            .loadTasks(callContext.getPolarisCallContext(), "test", PageToken.fromLimit(6))
            .getEntities();

    List<PolarisBaseEntity> manifestCleanupTasks =
        entities.stream()
            .filter(entity -> {
              AsyncTaskType taskType = TaskEntity.of(entity).getTaskType();
              return taskType == AsyncTaskType.MANIFEST_FILE_CLEANUP;
            })
            .toList();
    List<PolarisBaseEntity> metadataCleanupTasks =
        entities.stream()
            .filter(entity -> {
              AsyncTaskType taskType = TaskEntity.of(entity).getTaskType();
              return taskType == AsyncTaskType.BATCH_FILE_CLEANUP;
            })
            .toList();

    assertThat(metadataCleanupTasks)
        .hasSize(1)
        .satisfiesExactlyInAnyOrder(taskEntity ->
            assertThat(taskEntity)
                .returns(PolarisEntityType.TASK.getCode(), PolarisBaseEntity::getTypeCode)
                .extracting(TaskEntity::of)
                .returns(
                    new BatchFileCleanupTaskHandler.BatchFileCleanupTask(
                        tableIdentifier,
                        List.of(
                            firstMetadataFile,
                            snapshot.manifestListLocation(),
                            snapshot2.manifestListLocation(),
                            statisticsFile1.path(),
                            statisticsFile2.path(),
                            partitionStatisticsFile1.path(),
                            partitionStatisticsFile2.path()),
                        BatchFileCleanupTaskHandler.BatchFileType.TABLE_METADATA),
                    entity ->
                        entity.readData(BatchFileCleanupTaskHandler.BatchFileCleanupTask.class)));

    assertThat(manifestCleanupTasks)
        .hasSize(3)
        .satisfiesExactlyInAnyOrder(
            taskEntity ->
                assertThat(taskEntity)
                    .returns(PolarisEntityType.TASK.getCode(), PolarisBaseEntity::getTypeCode)
                    .extracting(TaskEntity::of)
                    .returns(
                        ManifestFileCleanupTaskHandler.ManifestCleanupTask.buildFrom(
                            tableIdentifier, manifestFile1),
                        entity ->
                            entity.readData(
                                ManifestFileCleanupTaskHandler.ManifestCleanupTask.class)),
            taskEntity ->
                assertThat(taskEntity)
                    .returns(PolarisEntityType.TASK.getCode(), PolarisBaseEntity::getTypeCode)
                    .extracting(TaskEntity::of)
                    .returns(
                        ManifestFileCleanupTaskHandler.ManifestCleanupTask.buildFrom(
                            tableIdentifier, manifestFile2),
                        entity ->
                            entity.readData(
                                ManifestFileCleanupTaskHandler.ManifestCleanupTask.class)),
            taskEntity ->
                assertThat(taskEntity)
                    .returns(PolarisEntityType.TASK.getCode(), PolarisBaseEntity::getTypeCode)
                    .extracting(TaskEntity::of)
                    .returns(
                        ManifestFileCleanupTaskHandler.ManifestCleanupTask.buildFrom(
                            tableIdentifier, manifestFile3),
                        entity ->
                            entity.readData(
                                ManifestFileCleanupTaskHandler.ManifestCleanupTask.class)));
  }

  @Test
  public void testTableCleanupRetryAfterManifestListAlreadyDeleted() throws IOException {
    String metadataFile = "v1-" + UUID.randomUUID() + ".metadata.json";
    AtomicBoolean failMetadataDelete = new AtomicBoolean(true);
    InMemoryFileIO fileIO =
        new InMemoryFileIO() {
          @Override
          public void deleteFile(String path) {
            if (path.equals(metadataFile) && failMetadataDelete.getAndSet(false)) {
              throw new RuntimeException("Failed to delete " + path);
            }
            super.deleteFile(path);
          }

          @Override
          public void close() {
            // Keep the files readable by the second attempt, which gets the same FileIO.
          }
        };
    Mockito.when(taskFileIOSupplier.apply(Mockito.any(), Mockito.any())).thenReturn(fileIO);
    TaskExecutor taskExecutor = Mockito.mock();
    TableCleanupTaskHandler handler =
        new TableCleanupTaskHandler(
            taskExecutor, clock, metaStoreManagerFactory, taskFileIOSupplier);
    TableIdentifier tableIdentifier = TableIdentifier.of(Namespace.of("db1", "schema1"), "table1");
    ManifestFile manifestFile1 =
        TaskTestUtils.manifestFile(
            fileIO, TASK_LOCATION + "manifest1.avro", 100L, "dataFile1.parquet");
    TestSnapshot snapshot1 =
        TaskTestUtils.newSnapshot(
            fileIO, TASK_LOCATION + "manifestList1.avro", 1, 100L, 99L, manifestFile1);
    ManifestFile manifestFile2 =
        TaskTestUtils.manifestFile(
            fileIO, TASK_LOCATION + "manifest2.avro", 101L, "dataFile2.parquet");
    TestSnapshot snapshot2 =
        TaskTestUtils.newSnapshot(
            fileIO, TASK_LOCATION + "manifestList2.avro", 2, 101L, 100L, manifestFile2);
    TaskTestUtils.writeTableMetadata(fileIO, metadataFile, snapshot1, snapshot2);

    TaskEntity task =
        addTaskLocation(
            new TaskEntity.Builder()
                .setName("cleanup_" + tableIdentifier)
                .withTaskType(AsyncTaskType.ENTITY_CLEANUP_SCHEDULER)
                .withData(
                    new IcebergTableLikeEntity.Builder(
                            PolarisEntitySubType.ICEBERG_TABLE, tableIdentifier, metadataFile)
                        .setName("table1")
                        .setCatalogId(1)
                        .setCreateTimestamp(100)
                        .build())
                .build());

    // The first attempt queues the cleanup of both manifests, then fails to delete the metadata
    // file.
    assertThatThrownBy(() -> handler.handleTask(task, callContext))
        .hasMessage("Failed to delete " + metadataFile);
    assertThat(takeQueuedManifestCleanups(taskExecutor))
        .containsExactlyInAnyOrder(
            ManifestFileCleanupTaskHandler.ManifestCleanupTask.buildFrom(
                tableIdentifier, manifestFile1),
            ManifestFileCleanupTaskHandler.ManifestCleanupTask.buildFrom(
                tableIdentifier, manifestFile2));

    // A batch cleanup task queued by the first attempt deletes the first snapshot's manifest list.
    fileIO.deleteFile(snapshot1.manifestListLocation());

    // The retry skips only that snapshot, then deletes the metadata file.
    assertThatCode(() -> handler.handleTask(task, callContext)).doesNotThrowAnyException();
    assertThat(takeQueuedManifestCleanups(taskExecutor))
        .containsExactly(
            ManifestFileCleanupTaskHandler.ManifestCleanupTask.buildFrom(
                tableIdentifier, manifestFile2));
    assertThat(fileIO.fileExists(metadataFile)).isFalse();
  }

  @Test
  public void testTableCleanupSkipsEmbeddedManifestOutsideTableLocation() throws IOException {
    // Use a separate realm, because the tasks queued here would be seen by the other tests.
    RealmContext separateRealm = () -> "embedded-manifests";
    QuarkusMock.installMockForType(separateRealm, RealmContext.class);
    FileIO fileIO = new InMemoryFileIO();
    Mockito.when(taskFileIOSupplier.apply(Mockito.any(), Mockito.any())).thenReturn(fileIO);
    TaskExecutor taskExecutor = Mockito.mock();
    TableCleanupTaskHandler handler =
        new TableCleanupTaskHandler(
            taskExecutor, clock, metaStoreManagerFactory, taskFileIOSupplier);
    TableIdentifier tableIdentifier = TableIdentifier.of(Namespace.of("db1", "schema1"), "table1");
    String manifest = TASK_LOCATION + "manifest.avro";
    String outsideManifest = "file:///old/manifest.avro";
    TaskTestUtils.manifestFile(fileIO, manifest, 100L, "dataFile1.parquet");
    TaskTestUtils.manifestFile(fileIO, outsideManifest, 100L, "dataFile2.parquet");
    // Snapshots of v1 tables may embed their manifests instead of having a manifest list.
    Snapshot snapshot =
        SnapshotParser.fromJson(
            """
            {"snapshot-id": 100, "timestamp-ms": 1, "manifests": ["%s", "%s"]}
            """
                .formatted(manifest, outsideManifest));
    assertThat(snapshot.manifestListLocation()).isNull();
    String metadataFile = "v1-" + UUID.randomUUID() + ".metadata.json";
    TaskTestUtils.writeTableMetadata(fileIO, metadataFile, snapshot);

    TaskEntity task =
        addTaskLocation(
            new TaskEntity.Builder()
                .setName("cleanup_" + tableIdentifier)
                .withTaskType(AsyncTaskType.ENTITY_CLEANUP_SCHEDULER)
                .withData(
                    new IcebergTableLikeEntity.Builder(
                            PolarisEntitySubType.ICEBERG_TABLE, tableIdentifier, metadataFile)
                        .setName("table1")
                        .setCatalogId(1)
                        .setCreateTimestamp(100)
                        .build())
                .build());

    assertThatCode(() -> handler.handleTask(task, callContext)).doesNotThrowAnyException();
    assertThat(takeQueuedManifestCleanups(taskExecutor))
        .map(queued -> TaskUtils.decodeManifestFileData(queued.manifestFileData()).path())
        .containsExactly(manifest);
  }

  /** Returns the manifest cleanup tasks queued on {@code taskExecutor} since the last call. */
  private List<ManifestFileCleanupTaskHandler.ManifestCleanupTask> takeQueuedManifestCleanups(
      TaskExecutor taskExecutor) {
    ArgumentCaptor<Long> queuedTaskIds = ArgumentCaptor.forClass(Long.class);
    Mockito.verify(taskExecutor, Mockito.atLeastOnce())
        .addTaskHandlerContext(queuedTaskIds.capture(), Mockito.any());
    Mockito.clearInvocations(taskExecutor);
    return queuedTaskIds.getAllValues().stream()
        .map(id ->
            TaskEntity.of(
                metaStoreManager
                    .loadEntity(callContext.getPolarisCallContext(), 0L, id, PolarisEntityType.TASK)
                    .getEntity()))
        .filter(queued -> queued.getTaskType() == AsyncTaskType.MANIFEST_FILE_CLEANUP)
        .map(queued -> queued.readData(ManifestFileCleanupTaskHandler.ManifestCleanupTask.class))
        .toList();
  }
}
