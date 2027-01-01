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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.polaris.service.task.TaskTestUtils.TASK_LOCATION;
import static org.apache.polaris.service.task.TaskTestUtils.addTaskLocation;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatPredicate;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.quarkus.test.InjectMock;
import io.quarkus.test.junit.QuarkusMock;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.StreamSupport;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.BulkDeletionFailureException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.io.SupportsBulkOperations;
import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.context.CallContext;
import org.apache.polaris.core.context.RealmContext;
import org.apache.polaris.core.entity.AsyncTaskType;
import org.apache.polaris.core.entity.TaskEntity;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

@QuarkusTest
class ManifestFileCleanupTaskHandlerTest {
  @Inject CallContext callContext;
  @InjectMock TaskFileIOSupplier taskFileIOSupplier;

  private final RealmContext realmContext = () -> "realmName";
  private PolarisCallContext polarisCallContext;
  private ExecutorService executor;

  @BeforeEach
  public void beforeEach() {
    QuarkusMock.installMockForType(realmContext, RealmContext.class);
    polarisCallContext = callContext.getPolarisCallContext();
    executor = Executors.newSingleThreadExecutor();
  }

  @AfterEach
  public void afterEach() {
    executor.close();
  }

  private ManifestFileCleanupTaskHandler newManifestFileCleanupTaskHandler(FileIO fileIO) {
    Mockito.when(taskFileIOSupplier.apply(Mockito.any(), Mockito.any())).thenReturn(fileIO);
    return new ManifestFileCleanupTaskHandler(taskFileIOSupplier, executor, Duration.ofMinutes(5));
  }

  @Test
  public void testCleanupFileNotExists() throws IOException {
    FileIO fileIO = new InMemoryFileIO();
    TableIdentifier tableIdentifier = TableIdentifier.of(Namespace.of("db1", "schema1"), "table1");

    ManifestFileCleanupTaskHandler handler = newManifestFileCleanupTaskHandler(fileIO);
    ManifestFile manifestFile =
        TaskTestUtils.manifestFile(
            fileIO,
            TASK_LOCATION + "manifest1.avro",
            1L,
            TASK_LOCATION + "dataFile1.parquet",
            TASK_LOCATION + "dataFile2.parquet");
    fileIO.deleteFile(manifestFile.path());
    TaskEntity task =
        new TaskEntity.Builder()
            .withTaskType(AsyncTaskType.MANIFEST_FILE_CLEANUP)
            .withData(
                ManifestFileCleanupTaskHandler.ManifestCleanupTask.buildFrom(
                    tableIdentifier, manifestFile))
            .setName(UUID.randomUUID().toString())
            .build();
    task = addTaskLocation(task);
    assertThatPredicate(handler::canHandleTask).accepts(task);
    handler.handleTask(task, polarisCallContext);
  }

  @Test
  public void testCleanupFileManifestExistsDataFilesDontExist() throws IOException {
    FileIO fileIO = new InMemoryFileIO();
    TableIdentifier tableIdentifier = TableIdentifier.of(Namespace.of("db1", "schema1"), "table1");
    ManifestFileCleanupTaskHandler handler = newManifestFileCleanupTaskHandler(fileIO);
    ManifestFile manifestFile =
        TaskTestUtils.manifestFile(
            fileIO,
            TASK_LOCATION + "manifest1.avro",
            100L,
            TASK_LOCATION + "dataFile1.parquet",
            TASK_LOCATION + "dataFile2.parquet");
    TaskEntity task =
        new TaskEntity.Builder()
            .withTaskType(AsyncTaskType.MANIFEST_FILE_CLEANUP)
            .withData(
                ManifestFileCleanupTaskHandler.ManifestCleanupTask.buildFrom(
                    tableIdentifier, manifestFile))
            .setName(UUID.randomUUID().toString())
            .build();
    task = addTaskLocation(task);
    assertThatPredicate(handler::canHandleTask).accepts(task);
    handler.handleTask(task, polarisCallContext);
  }

  @Test
  public void testCleanupFiles() throws IOException {
    FileIO fileIO =
        new InMemoryFileIO() {
          @Override
          public void close() {
            // no-op
          }
        };
    TableIdentifier tableIdentifier = TableIdentifier.of(Namespace.of("db1", "schema1"), "table1");
    ManifestFileCleanupTaskHandler handler = newManifestFileCleanupTaskHandler(fileIO);
    String dataFile1Path = TASK_LOCATION + "dataFile1.parquet";
    OutputFile dataFile1 = fileIO.newOutputFile(dataFile1Path);
    PositionOutputStream out1 = dataFile1.createOrOverwrite();
    out1.write("the data".getBytes(UTF_8));
    out1.close();
    String dataFile2Path = TASK_LOCATION + "dataFile2.parquet";
    OutputFile dataFile2 = fileIO.newOutputFile(dataFile2Path);
    PositionOutputStream out2 = dataFile2.createOrOverwrite();
    out2.write("the data".getBytes(UTF_8));
    out2.close();
    ManifestFile manifestFile =
        TaskTestUtils.manifestFile(
            fileIO, TASK_LOCATION + "manifest1.avro", 100L, dataFile1Path, dataFile2Path);
    TaskEntity task =
        new TaskEntity.Builder()
            .withTaskType(AsyncTaskType.MANIFEST_FILE_CLEANUP)
            .withData(
                ManifestFileCleanupTaskHandler.ManifestCleanupTask.buildFrom(
                    tableIdentifier, manifestFile))
            .setName(UUID.randomUUID().toString())
            .build();
    task = addTaskLocation(task);
    assertThatPredicate(handler::canHandleTask).accepts(task);
    handler.handleTask(task, polarisCallContext);
    assertThatPredicate((String f) -> TaskUtils.exists(f, fileIO)).rejects(dataFile1Path);
    assertThatPredicate((String f) -> TaskUtils.exists(f, fileIO)).rejects(dataFile2Path);
  }

  @Test
  public void testCleanupDeleteManifest() throws IOException {
    FileIO fileIO =
        new InMemoryFileIO() {
          @Override
          public void close() {
            // no-op
          }
        };
    TableIdentifier tableIdentifier = TableIdentifier.of(Namespace.of("db1", "schema1"), "table1");
    ManifestFileCleanupTaskHandler handler = newManifestFileCleanupTaskHandler(fileIO);
    String deleteFile1Path = TASK_LOCATION + "deleteFile1.parquet";
    OutputFile deleteFile1 = fileIO.newOutputFile(deleteFile1Path);
    PositionOutputStream out1 = deleteFile1.createOrOverwrite();
    out1.write("position deletes".getBytes(UTF_8));
    out1.close();
    String deleteFile2Path = TASK_LOCATION + "deleteFile2.parquet";
    OutputFile deleteFile2 = fileIO.newOutputFile(deleteFile2Path);
    PositionOutputStream out2 = deleteFile2.createOrOverwrite();
    out2.write("position deletes".getBytes(UTF_8));
    out2.close();
    ManifestFile manifestFile =
        TaskTestUtils.deleteManifestFile(
            fileIO, TASK_LOCATION + "deleteManifest1.avro", 100L, deleteFile1Path, deleteFile2Path);
    TaskEntity task =
        new TaskEntity.Builder()
            .withTaskType(AsyncTaskType.MANIFEST_FILE_CLEANUP)
            .withData(
                ManifestFileCleanupTaskHandler.ManifestCleanupTask.buildFrom(
                    tableIdentifier, manifestFile))
            .setName(UUID.randomUUID().toString())
            .build();
    task = addTaskLocation(task);
    assertThatPredicate(handler::canHandleTask).accepts(task);
    handler.handleTask(task, polarisCallContext);
    assertThatPredicate((String f) -> TaskUtils.exists(f, fileIO)).rejects(deleteFile1Path);
    assertThatPredicate((String f) -> TaskUtils.exists(f, fileIO)).rejects(deleteFile2Path);
    assertThatPredicate((String f) -> TaskUtils.exists(f, fileIO)).rejects(manifestFile.path());
  }

  @Test
  public void testCleanupFilesWithRetries() throws IOException {
    Map<String, AtomicInteger> retryCounter = new HashMap<>();
    FileIO fileIO =
        new InMemoryFileIO() {
          @Override
          public void close() {
            // no-op
          }

          @Override
          public void deleteFile(String location) {
            int attempts =
                retryCounter.computeIfAbsent(location, k -> new AtomicInteger(0)).incrementAndGet();
            if (attempts < 3) {
              throw new RuntimeException("I'm failing to test retries");
            } else {
              // succeed on the third attempt
              super.deleteFile(location);
            }
          }
        };

    TableIdentifier tableIdentifier = TableIdentifier.of(Namespace.of("db1", "schema1"), "table1");
    ManifestFileCleanupTaskHandler handler = newManifestFileCleanupTaskHandler(fileIO);
    String dataFile1Path = TASK_LOCATION + "dataFile1.parquet";
    OutputFile dataFile1 = fileIO.newOutputFile(dataFile1Path);
    PositionOutputStream out1 = dataFile1.createOrOverwrite();
    out1.write("the data".getBytes(UTF_8));
    out1.close();
    String dataFile2Path = TASK_LOCATION + "dataFile2.parquet";
    OutputFile dataFile2 = fileIO.newOutputFile(dataFile2Path);
    PositionOutputStream out2 = dataFile2.createOrOverwrite();
    out2.write("the data".getBytes(UTF_8));
    out2.close();
    ManifestFile manifestFile =
        TaskTestUtils.manifestFile(
            fileIO, TASK_LOCATION + "manifest1.avro", 100L, dataFile1Path, dataFile2Path);
    TaskEntity task =
        new TaskEntity.Builder()
            .withTaskType(AsyncTaskType.MANIFEST_FILE_CLEANUP)
            .withData(
                ManifestFileCleanupTaskHandler.ManifestCleanupTask.buildFrom(
                    tableIdentifier, manifestFile))
            .setName(UUID.randomUUID().toString())
            .build();
    task = addTaskLocation(task);
    assertThatPredicate(handler::canHandleTask).accepts(task);
    handler.handleTask(task, polarisCallContext);
    assertThatPredicate((String f) -> TaskUtils.exists(f, fileIO)).rejects(dataFile1Path);
    assertThatPredicate((String f) -> TaskUtils.exists(f, fileIO)).rejects(dataFile2Path);
  }

  @Test
  public void testDataFileOutsideTableLocationIsNotDeleted() throws IOException {
    InMemoryFileIO fileIO =
        new InMemoryFileIO() {
          @Override
          public void close() {
            // no-op
          }
        };
    TableIdentifier tableIdentifier = TableIdentifier.of(Namespace.of("db1", "schema1"), "table1");
    ManifestFileCleanupTaskHandler handler = newManifestFileCleanupTaskHandler(fileIO);
    String insideFile = TASK_LOCATION + "data/dataFile1.parquet";
    String outsideFile = "file:///other-table/data/dataFile2.parquet";
    fileIO.addFile(insideFile, "the data".getBytes(UTF_8));
    fileIO.addFile(outsideFile, "the data".getBytes(UTF_8));
    ManifestFile manifestFile =
        TaskTestUtils.manifestFile(
            fileIO, TASK_LOCATION + "metadata/manifest1.avro", 100L, insideFile, outsideFile);
    TaskEntity task =
        addTaskLocation(
            new TaskEntity.Builder()
                .withTaskType(AsyncTaskType.MANIFEST_FILE_CLEANUP)
                .withData(
                    ManifestFileCleanupTaskHandler.ManifestCleanupTask.buildFrom(
                        tableIdentifier, manifestFile))
                .setName(UUID.randomUUID().toString())
                .build());

    handler.handleTask(task, polarisCallContext);

    assertThatPredicate((String f) -> TaskUtils.exists(f, fileIO)).rejects(insideFile);
    assertThatPredicate((String f) -> TaskUtils.exists(f, fileIO)).accepts(outsideFile);
  }

  @Test
  public void testCleanupFilesWithBulkOperations() throws IOException {
    BulkInMemoryFileIO fileIO = new BulkInMemoryFileIO();
    TableIdentifier tableIdentifier = TableIdentifier.of(Namespace.of("db1", "schema1"), "table1");
    ManifestFileCleanupTaskHandler handler = newManifestFileCleanupTaskHandler(fileIO);

    String dataFile1Path = TASK_LOCATION + "dataFile1.parquet";
    String dataFile2Path = TASK_LOCATION + "dataFile2.parquet";
    fileIO.addFile(dataFile1Path, "data1".getBytes(UTF_8));
    fileIO.addFile(dataFile2Path, "data2".getBytes(UTF_8));

    ManifestFile manifestFile =
        TaskTestUtils.manifestFile(
            fileIO, TASK_LOCATION + "manifest1.avro", 100L, dataFile1Path, dataFile2Path);

    TaskEntity task = manifestCleanupTask(tableIdentifier, manifestFile);

    assertThatPredicate(handler::canHandleTask).accepts(task);
    handler.handleTask(task, polarisCallContext);

    // Verify bulk deleteFiles was called with the content files
    assertThat(fileIO.getBulkDeleteCalls()).hasSize(1);
    assertThat(fileIO.getBulkDeleteCalls().get(0))
        .containsExactlyInAnyOrder(dataFile1Path, dataFile2Path);

    // Verify content files and manifest file are deleted
    assertThatPredicate((String f) -> TaskUtils.exists(f, fileIO)).rejects(dataFile1Path);
    assertThatPredicate((String f) -> TaskUtils.exists(f, fileIO)).rejects(dataFile2Path);
    assertThatPredicate((String f) -> TaskUtils.exists(f, fileIO)).rejects(manifestFile.path());
  }

  @Test
  public void testCleanupDeleteManifestWithBulkOperations() throws IOException {
    BulkInMemoryFileIO fileIO = new BulkInMemoryFileIO();
    TableIdentifier tableIdentifier = TableIdentifier.of(Namespace.of("db1", "schema1"), "table1");
    ManifestFileCleanupTaskHandler handler = newManifestFileCleanupTaskHandler(fileIO);

    String deleteFile1Path = TASK_LOCATION + "deleteFile1.parquet";
    String deleteFile2Path = TASK_LOCATION + "deleteFile2.parquet";
    fileIO.addFile(deleteFile1Path, "delete1".getBytes(UTF_8));
    fileIO.addFile(deleteFile2Path, "delete2".getBytes(UTF_8));

    ManifestFile manifestFile =
        TaskTestUtils.deleteManifestFile(
            fileIO, TASK_LOCATION + "deleteManifest1.avro", 100L, deleteFile1Path, deleteFile2Path);

    TaskEntity task = manifestCleanupTask(tableIdentifier, manifestFile);

    assertThatPredicate(handler::canHandleTask).accepts(task);
    handler.handleTask(task, polarisCallContext);

    assertThat(fileIO.getBulkDeleteCalls()).hasSize(1);
    assertThat(fileIO.getBulkDeleteCalls().get(0))
        .containsExactlyInAnyOrder(deleteFile1Path, deleteFile2Path);

    assertThatPredicate((String f) -> TaskUtils.exists(f, fileIO)).rejects(deleteFile1Path);
    assertThatPredicate((String f) -> TaskUtils.exists(f, fileIO)).rejects(deleteFile2Path);
    assertThatPredicate((String f) -> TaskUtils.exists(f, fileIO)).rejects(manifestFile.path());
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2})
  public void testCleanupFilesWithBulkOperationsRetries(int failures) throws IOException {
    BulkInMemoryFileIO fileIO = new BulkInMemoryFileIO();
    fileIO.setMaxFailures(failures);
    TableIdentifier tableIdentifier = TableIdentifier.of(Namespace.of("db1", "schema1"), "table1");
    ManifestFileCleanupTaskHandler handler = newManifestFileCleanupTaskHandler(fileIO);

    String dataFile1Path = TASK_LOCATION + "dataFile1.parquet";
    String dataFile2Path = TASK_LOCATION + "dataFile2.parquet";
    fileIO.addFile(dataFile1Path, "data1".getBytes(UTF_8));
    fileIO.addFile(dataFile2Path, "data2".getBytes(UTF_8));

    ManifestFile manifestFile =
        TaskTestUtils.manifestFile(
            fileIO, TASK_LOCATION + "manifest1.avro", 100L, dataFile1Path, dataFile2Path);

    TaskEntity task = manifestCleanupTask(tableIdentifier, manifestFile);

    handler.handleTask(task, polarisCallContext);

    // Verify bulk deleteFiles was retried (failures + 1 times)
    assertThat(fileIO.getBulkDeleteCalls()).hasSize(failures + 1);

    // Verify content files and manifest file are deleted
    assertThatPredicate((String f) -> TaskUtils.exists(f, fileIO)).rejects(dataFile1Path);
    assertThatPredicate((String f) -> TaskUtils.exists(f, fileIO)).rejects(dataFile2Path);
    assertThatPredicate((String f) -> TaskUtils.exists(f, fileIO)).rejects(manifestFile.path());
  }

  @Test
  public void testCleanupFilesWithBulkOperationsExceedsRetries() throws IOException {
    BulkInMemoryFileIO fileIO = new BulkInMemoryFileIO();
    fileIO.setMaxFailures(FileCleanupTaskHandler.MAX_ATTEMPTS);
    TableIdentifier tableIdentifier = TableIdentifier.of(Namespace.of("db1", "schema1"), "table1");
    ManifestFileCleanupTaskHandler handler = newManifestFileCleanupTaskHandler(fileIO);

    String dataFile1Path = TASK_LOCATION + "dataFile1.parquet";
    fileIO.addFile(dataFile1Path, "data1".getBytes(UTF_8));

    ManifestFile manifestFile =
        TaskTestUtils.manifestFile(fileIO, TASK_LOCATION + "manifest1.avro", 100L, dataFile1Path);

    TaskEntity task = manifestCleanupTask(tableIdentifier, manifestFile);

    assertThatThrownBy(() -> handler.handleTask(task, polarisCallContext))
        .hasRootCauseInstanceOf(BulkDeletionFailureException.class);

    // Manifest should NOT be deleted if content files failed to delete
    assertThatPredicate((String f) -> TaskUtils.exists(f, fileIO)).accepts(manifestFile.path());
  }

  @Test
  public void testCleanupManifestWithAllFilesOutsideTableLocation() throws IOException {
    BulkInMemoryFileIO fileIO = new BulkInMemoryFileIO();
    TableIdentifier tableIdentifier = TableIdentifier.of(Namespace.of("db1", "schema1"), "table1");
    ManifestFileCleanupTaskHandler handler = newManifestFileCleanupTaskHandler(fileIO);

    String outsideFile1 = "file:///other-table/data/dataFile1.parquet";
    String outsideFile2 = "file:///other-table/data/dataFile2.parquet";
    fileIO.addFile(outsideFile1, "outside1".getBytes(UTF_8));
    fileIO.addFile(outsideFile2, "outside2".getBytes(UTF_8));

    ManifestFile manifestFile =
        TaskTestUtils.manifestFile(
            fileIO, TASK_LOCATION + "manifest1.avro", 100L, outsideFile1, outsideFile2);

    TaskEntity task = manifestCleanupTask(tableIdentifier, manifestFile);

    handler.handleTask(task, polarisCallContext);

    // Bulk delete should NOT be called since no valid content files
    assertThat(fileIO.getBulkDeleteCalls()).isEmpty();

    // Outside files remain untouched
    assertThatPredicate((String f) -> TaskUtils.exists(f, fileIO)).accepts(outsideFile1);
    assertThatPredicate((String f) -> TaskUtils.exists(f, fileIO)).accepts(outsideFile2);

    // Manifest itself is deleted
    assertThatPredicate((String f) -> TaskUtils.exists(f, fileIO)).rejects(manifestFile.path());
  }

  @Test
  public void testCleanupFilesWithBulkOperationsChunksLargeManifestAndDeletesManifestLast()
      throws IOException {
    BulkInMemoryFileIO fileIO = new BulkInMemoryFileIO();
    TableIdentifier tableIdentifier = TableIdentifier.of(Namespace.of("db1", "schema1"), "table1");
    ManifestFileCleanupTaskHandler handler = newManifestFileCleanupTaskHandler(fileIO);

    int totalFiles = ManifestFileCleanupTaskHandler.CONTENT_FILE_DELETE_BATCH_SIZE * 2 + 5;
    List<String> dataFilePaths = createBulkDataFiles(fileIO, totalFiles);

    ManifestFile manifestFile =
        TaskTestUtils.manifestFile(
            fileIO,
            TASK_LOCATION + "manifest-large.avro",
            100L,
            dataFilePaths.toArray(String[]::new));

    TaskEntity task = manifestCleanupTask(tableIdentifier, manifestFile);

    handler.handleTask(task, polarisCallContext);

    assertThat(fileIO.getBulkDeleteCalls())
        .hasSize(3)
        .satisfies(calls -> {
          assertThat(calls.get(0))
              .hasSize(ManifestFileCleanupTaskHandler.CONTENT_FILE_DELETE_BATCH_SIZE);
          assertThat(calls.get(1))
              .hasSize(ManifestFileCleanupTaskHandler.CONTENT_FILE_DELETE_BATCH_SIZE);
          assertThat(calls.get(2)).hasSize(5);
        });
    assertThat(fileIO.getBulkDeleteCalls().stream().flatMap(List::stream))
        .containsExactlyInAnyOrderElementsOf(dataFilePaths);
    assertThat(fileIO.getDeleteEvents())
        .containsExactly(
            "bulk:" + ManifestFileCleanupTaskHandler.CONTENT_FILE_DELETE_BATCH_SIZE,
            "bulk:" + ManifestFileCleanupTaskHandler.CONTENT_FILE_DELETE_BATCH_SIZE,
            "bulk:5",
            "single:" + manifestFile.path());

    assertThatPredicate((String f) -> TaskUtils.exists(f, fileIO)).rejects(manifestFile.path());
    assertThat(dataFilePaths).noneMatch(path -> TaskUtils.exists(path, fileIO));
  }

  @Test
  public void testCleanupFilesContinuesAfterFailedChunkAndKeepsManifest() throws IOException {
    BulkInMemoryFileIO fileIO = new BulkInMemoryFileIO();
    TableIdentifier tableIdentifier = TableIdentifier.of(Namespace.of("db1", "schema1"), "table1");
    ManifestFileCleanupTaskHandler handler = newManifestFileCleanupTaskHandler(fileIO);

    int chunkSize = ManifestFileCleanupTaskHandler.CONTENT_FILE_DELETE_BATCH_SIZE;
    List<String> dataFilePaths = createBulkDataFiles(fileIO, chunkSize * 2 + 5);
    fileIO.addFailingPath(dataFilePaths.getFirst());

    ManifestFile manifestFile =
        TaskTestUtils.manifestFile(
            fileIO,
            TASK_LOCATION + "manifest-partial-fail.avro",
            100L,
            dataFilePaths.toArray(String[]::new));

    TaskEntity task = manifestCleanupTask(tableIdentifier, manifestFile);

    assertThatThrownBy(() -> handler.handleTask(task, polarisCallContext))
        .hasRootCauseInstanceOf(BulkDeletionFailureException.class)
        .hasStackTraceContaining("Failed to delete 1 chunk(s) of manifest");

    // Chunk 1 retries MAX_ATTEMPTS times; chunks 2 and 3 still run and succeed once each.
    assertThat(fileIO.getBulkDeleteCalls()).hasSize(FileCleanupTaskHandler.MAX_ATTEMPTS + 2);
    assertThat(fileIO.getDeleteEvents()).doesNotContain("single:" + manifestFile.path());

    assertThatPredicate((String f) -> TaskUtils.exists(f, fileIO)).accepts(manifestFile.path());
    assertThat(dataFilePaths.subList(0, chunkSize))
        .allMatch(path -> TaskUtils.exists(path, fileIO));
    assertThat(dataFilePaths.subList(chunkSize, dataFilePaths.size()))
        .noneMatch(path -> TaskUtils.exists(path, fileIO));
  }

  @Test
  public void testCleanupFilesStopsAfterMaxFailedChunks() throws IOException {
    BulkInMemoryFileIO fileIO = new BulkInMemoryFileIO();
    fileIO.setMaxFailures(Integer.MAX_VALUE);
    TableIdentifier tableIdentifier = TableIdentifier.of(Namespace.of("db1", "schema1"), "table1");
    ManifestFileCleanupTaskHandler handler = newManifestFileCleanupTaskHandler(fileIO);

    int totalChunks = ManifestFileCleanupTaskHandler.MAX_FAILED_CHUNKS + 2;
    List<String> dataFilePaths =
        createBulkDataFiles(
            fileIO, ManifestFileCleanupTaskHandler.CONTENT_FILE_DELETE_BATCH_SIZE * totalChunks);

    ManifestFile manifestFile =
        TaskTestUtils.manifestFile(
            fileIO,
            TASK_LOCATION + "manifest-outage.avro",
            100L,
            dataFilePaths.toArray(String[]::new));

    TaskEntity task = manifestCleanupTask(tableIdentifier, manifestFile);

    assertThatThrownBy(() -> handler.handleTask(task, polarisCallContext))
        .hasRootCauseInstanceOf(BulkDeletionFailureException.class)
        .hasStackTraceContaining(
            "Failed to delete "
                + ManifestFileCleanupTaskHandler.MAX_FAILED_CHUNKS
                + " chunk(s) of manifest")
        .satisfies(thrown -> {
          Throwable chunkFailure = thrown.getCause().getCause();
          assertThat(chunkFailure.getSuppressed())
              .hasSize(ManifestFileCleanupTaskHandler.MAX_FAILED_CHUNKS - 1)
              .allSatisfy(suppressed ->
                  assertThat(suppressed).isInstanceOf(BulkDeletionFailureException.class));
        });

    assertThat(fileIO.getBulkDeleteCalls())
        .hasSize(
            ManifestFileCleanupTaskHandler.MAX_FAILED_CHUNKS * FileCleanupTaskHandler.MAX_ATTEMPTS);
    assertThatPredicate((String f) -> TaskUtils.exists(f, fileIO)).accepts(manifestFile.path());
  }

  @Test
  public void testCleanupFilesStopsNewChunksAfterTimeout()
      throws IOException, InterruptedException {
    CountDownLatch firstChunkStarted = new CountDownLatch(1);
    CountDownLatch releaseFirstChunk = new CountDownLatch(1);
    BulkInMemoryFileIO fileIO = new BulkInMemoryFileIO();
    fileIO.setBlockFirstDeleteCall(firstChunkStarted, releaseFirstChunk);
    Mockito.when(taskFileIOSupplier.apply(Mockito.any(), Mockito.any())).thenReturn(fileIO);
    ManifestFileCleanupTaskHandler handler =
        new ManifestFileCleanupTaskHandler(taskFileIOSupplier, executor, Duration.ofMillis(200));

    TableIdentifier tableIdentifier = TableIdentifier.of(Namespace.of("db1", "schema1"), "table1");
    int chunkSize = ManifestFileCleanupTaskHandler.CONTENT_FILE_DELETE_BATCH_SIZE;
    List<String> dataFilePaths = createBulkDataFiles(fileIO, chunkSize * 2);

    ManifestFile manifestFile =
        TaskTestUtils.manifestFile(
            fileIO,
            TASK_LOCATION + "manifest-timeout.avro",
            100L,
            dataFilePaths.toArray(String[]::new));

    TaskEntity task = manifestCleanupTask(tableIdentifier, manifestFile);

    assertThatThrownBy(() -> handler.handleTask(task, polarisCallContext))
        .isInstanceOf(FileDeletionTimeoutException.class);
    assertThat(firstChunkStarted.await(5, TimeUnit.SECONDS)).isTrue();

    // Release chunk 1 and wait for the executor to drain any chained stages.
    releaseFirstChunk.countDown();
    executor.shutdown();
    assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();

    assertThat(fileIO.getBulkDeleteCalls()).hasSize(1);
    assertThat(fileIO.getDeleteEvents()).doesNotContain("single:" + manifestFile.path());
    assertThatPredicate((String f) -> TaskUtils.exists(f, fileIO)).accepts(manifestFile.path());
  }

  private static List<String> createBulkDataFiles(BulkInMemoryFileIO fileIO, int totalFiles) {
    List<String> dataFilePaths = new ArrayList<>(totalFiles);
    for (int i = 0; i < totalFiles; i++) {
      String path = TASK_LOCATION + "dataFile" + i + ".parquet";
      fileIO.addFile(path, new byte[0]);
      dataFilePaths.add(path);
    }
    return dataFilePaths;
  }

  private TaskEntity manifestCleanupTask(TableIdentifier tableId, ManifestFile manifestFile) {
    return addTaskLocation(
        new TaskEntity.Builder()
            .withTaskType(AsyncTaskType.MANIFEST_FILE_CLEANUP)
            .withData(
                ManifestFileCleanupTaskHandler.ManifestCleanupTask.buildFrom(tableId, manifestFile))
            .setName(UUID.randomUUID().toString())
            .build());
  }

  private static class BulkInMemoryFileIO extends InMemoryFileIO implements SupportsBulkOperations {
    private final List<List<String>> bulkDeleteCalls = new CopyOnWriteArrayList<>();
    private final List<String> deleteEvents = new CopyOnWriteArrayList<>();
    private final Set<String> failingPaths = new HashSet<>();
    private final AtomicInteger failureCount = new AtomicInteger(0);
    private int maxFailures = 0;
    private CountDownLatch firstDeleteStarted;
    private CountDownLatch releaseFirstDelete;

    public void setMaxFailures(int maxFailures) {
      this.maxFailures = maxFailures;
    }

    public void setBlockFirstDeleteCall(CountDownLatch started, CountDownLatch release) {
      this.firstDeleteStarted = started;
      this.releaseFirstDelete = release;
    }

    public void addFailingPath(String path) {
      this.failingPaths.add(path);
    }

    public List<List<String>> getBulkDeleteCalls() {
      return bulkDeleteCalls;
    }

    public List<String> getDeleteEvents() {
      return deleteEvents;
    }

    @Override
    public void deleteFile(String location) {
      deleteEvents.add("single:" + location);
      super.deleteFile(location);
    }

    @Override
    public void deleteFiles(Iterable<String> pathsToDelete) throws BulkDeletionFailureException {
      List<String> paths = StreamSupport.stream(pathsToDelete.spliterator(), false).toList();
      bulkDeleteCalls.add(paths);
      deleteEvents.add("bulk:" + paths.size());
      if (bulkDeleteCalls.size() == 1 && firstDeleteStarted != null && releaseFirstDelete != null) {
        firstDeleteStarted.countDown();
        try {
          releaseFirstDelete.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new RuntimeException(e);
        }
      }
      if (failureCount.incrementAndGet() <= maxFailures
          || paths.stream().anyMatch(failingPaths::contains)) {
        throw new BulkDeletionFailureException(1);
      }
      for (String path : paths) {
        super.deleteFile(path);
      }
    }

    @Override
    public void close() {
      // no-op
    }
  }
}
