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
package org.apache.polaris.storage.files.impl;

import static java.lang.String.format;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.groups.Tuple.tuple;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.iceberg.GenericStatisticsFile;
import org.apache.iceberg.ImmutableGenericPartitionStatisticsFile;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.polaris.storage.files.api.FileFilter;
import org.apache.polaris.storage.files.api.FileSpec;
import org.apache.polaris.storage.files.api.FileType;
import org.apache.polaris.storage.files.api.IdentificationFailure;
import org.apache.polaris.storage.files.api.PurgeFailure;
import org.apache.polaris.storage.files.api.PurgeSpec;
import org.apache.polaris.storage.files.api.PurgeStats;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

public class TestFileOperationsImpl extends BaseFileOperationsImpl {

  @Override
  protected String prefix() {
    return "s3://bucket/";
  }

  @ParameterizedTest
  @MethodSource
  public void purgeIcebergTable(
      int numSnapshots, int numManifestFiles, int numDataFiles, int deleteBatchSize) {
    var fileIO = new SyntheticFileIO();
    var fixtures = new IcebergFixtures(prefix(), numSnapshots, numManifestFiles, numDataFiles);
    var expected = populate(fileIO, fixtures);

    var purgeStats =
        new FileOperationsImpl(fileIO)
            .purgeIcebergTable(
                tableMetadataLocation(fixtures),
                PurgeSpec.DEFAULT_INSTANCE.withDeleteBatchSize(deleteBatchSize));

    soft.assertThat(purgeStats)
        .extracting(
            PurgeStats::purgeFileRequests,
            PurgeStats::failedFilePurges,
            PurgeStats::failedIdentifications)
        .containsExactly((long) expected.size(), 0L, 0L);
    soft.assertThat(fileIO.deletedLocations()).containsExactlyInAnyOrderElementsOf(expected);
    soft.assertThat(fileIO.locations()).isEmpty();
    var maxBatchSize =
        Math.min(
            deleteBatchSize,
            FileOperationsImpl.implSpecificDeleteBatchLimit(new SyntheticFileIO()));
    soft.assertThat(fileIO.bulkDeleteSizes()).allMatch(s -> s >= 1 && s <= maxBatchSize);
  }

  static Stream<Arguments> purgeIcebergTable() {
    return Stream.of(
        // one snapshot, three manifest files, 5 data files per manifest file
        Arguments.of(1, 3, 5, 10),
        // five snapshots, 7 manifest files per snapshot, 13 data files per manifest file
        Arguments.of(5, 7, 13, 10),
        // batch size larger than the FileIO specific limit
        Arguments.of(5, 7, 1_000, 500));
  }

  @Test
  public void purgeIcebergTableUnreadableMetadata() {
    var fileIO = new SyntheticFileIO();
    var fixtures = new IcebergFixtures(prefix(), 2, 2, 2);
    var expected = populate(fileIO, fixtures);
    fileIO.failReads(tableMetadataLocation(fixtures)::equals);

    var purgeStats =
        new FileOperationsImpl(fileIO)
            .purgeIcebergTable(tableMetadataLocation(fixtures), PurgeSpec.DEFAULT_INSTANCE);

    soft.assertThat(purgeStats)
        .extracting(
            PurgeStats::purgeFileRequests,
            PurgeStats::failedFilePurges,
            PurgeStats::failedIdentifications)
        .containsExactly(0L, 0L, 1L);
    soft.assertThat(fileIO.locations()).containsExactlyInAnyOrderElementsOf(expected);
  }

  /**
   * An unreadable manifest list, the files referenced by it and the table metadata are retained, so
   * a later purge can delete them.
   */
  @Test
  public void purgeIcebergTableUnreadableManifestList() {
    var fileIO = new SyntheticFileIO();
    var fixtures = new IcebergFixtures(prefix(), 3, 2, 2);
    populate(fileIO, fixtures);
    var manifestList = fixtures.manifestListPath(2);
    fileIO.failReads(manifestList::equals);
    var fileOps = new FileOperationsImpl(fileIO);

    var purgeStats =
        fileOps.purgeIcebergTable(tableMetadataLocation(fixtures), PurgeSpec.DEFAULT_INSTANCE);

    soft.assertThat(purgeStats)
        .extracting(PurgeStats::failedFilePurges, PurgeStats::failedIdentifications)
        .containsExactly(0L, 1L);
    soft.assertThat(fileIO.locations())
        .contains(manifestList, tableMetadataLocation(fixtures))
        .containsAll(snapshotManifestsAndDataFiles(fixtures, 2))
        .doesNotContainAnyElementsOf(dataFiles(fixtures, 1))
        .doesNotContainAnyElementsOf(dataFiles(fixtures, 3));

    fileIO.failReads(location -> false);
    soft.assertThat(
            fileOps.purgeIcebergTable(tableMetadataLocation(fixtures), PurgeSpec.DEFAULT_INSTANCE))
        .extracting(PurgeStats::failedFilePurges, PurgeStats::failedIdentifications)
        .containsExactly(0L, 0L);
    soft.assertThat(fileIO.locations()).isEmpty();
  }

  /**
   * An unreadable manifest is retained with the files it references, so a later purge can delete
   * them. A manifest that does not exist is no failure, the files it references cannot be
   * identified by a later purge either.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void purgeIcebergTableUnreadableManifest(boolean missing) {
    var fileIO = new SyntheticFileIO();
    var fixtures = new IcebergFixtures(prefix(), 3, 2, 2);
    populate(fileIO, fixtures);
    var manifest = fixtures.manifestFilePath(2, 1);
    if (missing) {
      fileIO.deleteFile(manifest);
    } else {
      fileIO.failReads(manifest::equals);
    }
    var fileOps = new FileOperationsImpl(fileIO);

    var purgeStats =
        fileOps.purgeIcebergTable(tableMetadataLocation(fixtures), PurgeSpec.DEFAULT_INSTANCE);

    var notIdentified = Set.of(fixtures.dataFilePath(2, 1, 0), fixtures.dataFilePath(2, 1, 1));
    if (missing) {
      soft.assertThat(purgeStats)
          .extracting(PurgeStats::failedFilePurges, PurgeStats::failedIdentifications)
          .containsExactly(0L, 0L);
      soft.assertThat(fileIO.locations()).containsExactlyInAnyOrderElementsOf(notIdentified);
    } else {
      soft.assertThat(purgeStats)
          .extracting(PurgeStats::failedFilePurges, PurgeStats::failedIdentifications)
          .containsExactly(0L, 1L);
      soft.assertThat(fileIO.locations())
          .contains(manifest, tableMetadataLocation(fixtures))
          .containsAll(notIdentified);
      soft.assertThat(purgeStats.retainedFiles()).isPositive();
      soft.assertThat(purgeStats.failures())
          .extracting(PurgeFailure::location, PurgeFailure::fileType, PurgeFailure::kind)
          .containsExactly(
              tuple(manifest, FileType.ICEBERG_MANIFEST_FILE, PurgeFailure.Kind.IDENTIFICATION));

      fileIO.failReads(location -> false);
      fileOps.purgeIcebergTable(tableMetadataLocation(fixtures), PurgeSpec.DEFAULT_INSTANCE);
      soft.assertThat(fileIO.locations()).isEmpty();
    }
  }

  /**
   * When the deletion of a file fails, the files that reference it, directly or indirectly, are
   * retained, so that a later purge can still identify and delete it.
   */
  @ParameterizedTest
  @MethodSource
  public void purgeIcebergTableRetainsContainersOfFailedDeletes(
      String failingFile, int deleteBatchSize) {
    var fileIO = new SyntheticFileIO();
    var fixtures = new IcebergFixtures(prefix(), 3, 2, 2);
    populate(fileIO, fixtures);
    var failing = failingFile.replace("{prefix}", prefix());
    fileIO.failDeletes(failing::equals);
    var fileOps = new FileOperationsImpl(fileIO);
    var purgeSpec = PurgeSpec.DEFAULT_INSTANCE.withDeleteBatchSize(deleteBatchSize);

    var purgeStats = fileOps.purgeIcebergTable(tableMetadataLocation(fixtures), purgeSpec);

    soft.assertThat(purgeStats.failedFilePurges()).isEqualTo(1L);
    soft.assertThat(purgeStats.retainedFiles()).isPositive();
    soft.assertThat(purgeStats.failures())
        .extracting(PurgeFailure::location, PurgeFailure::kind)
        .containsExactly(tuple(failing, PurgeFailure.Kind.DELETION));
    soft.assertThat(fileIO.locations()).contains(failing, tableMetadataLocation(fixtures));

    fileIO.failDeletes(location -> false);
    soft.assertThat(fileOps.purgeIcebergTable(tableMetadataLocation(fixtures), purgeSpec))
        .extracting(PurgeStats::failedFilePurges, PurgeStats::failedIdentifications)
        .containsExactly(0L, 0L);
    soft.assertThat(fileIO.locations()).isEmpty();
  }

  static Stream<Arguments> purgeIcebergTableRetainsContainersOfFailedDeletes() {
    var fixtures = new IcebergFixtures("{prefix}", 3, 2, 2);
    return Stream.of(
            fixtures.dataFilePath(3, 0, 0),
            fixtures.dataFilePath(2, 1, 1),
            fixtures.dataFilePath(1, 0, 1),
            fixtures.manifestFilePath(3, 1),
            fixtures.manifestFilePath(1, 0),
            fixtures.manifestListPath(2))
        .flatMap(failing -> Stream.of(Arguments.of(failing, 1), Arguments.of(failing, 250)));
  }

  /**
   * A permanently unreadable manifest prevents a purge with {@link
   * PurgeSpec.FailureHandling#RETAIN_ON_FAILURE} from ever completing. A purge with {@link
   * PurgeSpec.FailureHandling#DELETE_REGARDLESS} deletes everything but the files only referenced
   * by that manifest.
   */
  @Test
  public void purgeIcebergTableDeleteRegardlessOfUnreadableManifest() {
    var fileIO = new SyntheticFileIO();
    var fixtures = new IcebergFixtures(prefix(), 3, 2, 2);
    populate(fileIO, fixtures);
    var manifest = fixtures.manifestFilePath(2, 1);
    fileIO.failReads(manifest::equals);
    var fileOps = new FileOperationsImpl(fileIO);

    fileOps.purgeIcebergTable(tableMetadataLocation(fixtures), PurgeSpec.DEFAULT_INSTANCE);
    var afterFirstPurge = fileIO.locations();
    var rerunStats =
        fileOps.purgeIcebergTable(tableMetadataLocation(fixtures), PurgeSpec.DEFAULT_INSTANCE);
    soft.assertThat(rerunStats.failedIdentifications()).isEqualTo(1L);
    soft.assertThat(fileIO.locations()).isEqualTo(afterFirstPurge).contains(manifest);

    var purgeStats =
        fileOps.purgeIcebergTable(
            tableMetadataLocation(fixtures),
            PurgeSpec.DEFAULT_INSTANCE.withFailureHandling(
                PurgeSpec.FailureHandling.DELETE_REGARDLESS));

    soft.assertThat(purgeStats)
        .extracting(
            PurgeStats::failedFilePurges,
            PurgeStats::failedIdentifications,
            PurgeStats::retainedFiles)
        .containsExactly(0L, 1L, 0L);
    soft.assertThat(purgeStats.failures())
        .extracting(PurgeFailure::location, PurgeFailure::kind)
        .containsExactly(tuple(manifest, PurgeFailure.Kind.IDENTIFICATION));
    soft.assertThat(fileIO.locations())
        .containsExactlyInAnyOrder(fixtures.dataFilePath(2, 1, 0), fixtures.dataFilePath(2, 1, 1));
  }

  /**
   * With {@link PurgeSpec.FailureHandling#DELETE_REGARDLESS}, a failed deletion does not prevent
   * the deletion of the files that reference it.
   */
  @Test
  public void purgeIcebergTableDeleteRegardlessOfFailedDelete() {
    var fileIO = new SyntheticFileIO();
    var fixtures = new IcebergFixtures(prefix(), 3, 2, 2);
    populate(fileIO, fixtures);
    var failing = fixtures.dataFilePath(2, 0, 1);
    fileIO.failDeletes(failing::equals);

    var purgeStats =
        new FileOperationsImpl(fileIO)
            .purgeIcebergTable(
                tableMetadataLocation(fixtures),
                PurgeSpec.DEFAULT_INSTANCE.withFailureHandling(
                    PurgeSpec.FailureHandling.DELETE_REGARDLESS));

    soft.assertThat(purgeStats)
        .extracting(
            PurgeStats::failedFilePurges,
            PurgeStats::failedIdentifications,
            PurgeStats::retainedFiles)
        .containsExactly(1L, 0L, 0L);
    soft.assertThat(purgeStats.failures())
        .extracting(PurgeFailure::location, PurgeFailure::kind)
        .containsExactly(tuple(failing, PurgeFailure.Kind.DELETION));
    soft.assertThat(fileIO.locations()).containsExactly(failing);
  }

  /**
   * Format version 3 tables store the deletion vectors of many data files in the same Puffin file,
   * which is referenced by an entry per deletion vector, but identified and purged only once.
   */
  @ParameterizedTest
  @CsvSource({"false, 1", "false, 250", "true, 1", "true, 250"})
  public void purgeIcebergTableWithDeletionVectors(boolean appendHistory, int deleteBatchSize) {
    var fileIO = new SyntheticFileIO();
    var fixtures = new IcebergFixtures(prefix(), 3, 2, 3, appendHistory, 0, true);
    soft.assertThat(fixtures.tableMetadata.formatVersion()).isEqualTo(3);
    var expected = populate(fileIO, fixtures);
    var fileOps = new FileOperationsImpl(fileIO);

    var identified = fileOps.identifyIcebergTableFiles(tableMetadataLocation(fixtures)).toList();
    soft.assertThat(identified)
        .filteredOn(fileSpec -> fileSpec.location().endsWith(".puffin"))
        .extracting(FileSpec::location, fileSpec -> fileSpec.fileType().orElseThrow())
        .containsExactlyInAnyOrder(
            tuple(fixtures.deletionVectorsPath(1), FileType.ICEBERG_DELETE_FILE),
            tuple(fixtures.deletionVectorsPath(2), FileType.ICEBERG_DELETE_FILE),
            tuple(fixtures.deletionVectorsPath(3), FileType.ICEBERG_DELETE_FILE));
    soft.assertThat(identified)
        .extracting(FileSpec::location)
        .containsExactlyInAnyOrderElementsOf(expected);

    var purgeStats =
        fileOps.purgeIcebergTable(
            tableMetadataLocation(fixtures),
            PurgeSpec.DEFAULT_INSTANCE.withDeleteBatchSize(deleteBatchSize));

    soft.assertThat(purgeStats)
        .extracting(
            PurgeStats::purgeFileRequests,
            PurgeStats::failedFilePurges,
            PurgeStats::failedIdentifications)
        .containsExactly((long) expected.size(), 0L, 0L);
    soft.assertThat(fileIO.locations()).isEmpty();
  }

  /**
   * Some {@code FileIO} implementations, like {@code ADLSFileIO}, list locations relative to the
   * root of the bucket or container, not to the listed prefix. Found files have absolute locations
   * nevertheless, so they can be purged.
   */
  @ParameterizedTest
  @ValueSource(strings = {"s3://bucket/", "abfs://container@account.dfs.core.windows.net/"})
  public void findFilesResolvesRelativeListings(String root) {
    var fileIO = new SyntheticFileIO();
    fileIO.relativeListings(true);
    var tableFiles = List.of(root + "table/a", root + "table/sub/b");
    tableFiles.forEach(location -> fileIO.put(location, new byte[1]));
    var otherFile = root + "other/c";
    fileIO.put(otherFile, new byte[1]);
    var fileOps = new FileOperationsImpl(fileIO);

    soft.assertThat(fileOps.findFiles(root + "table/", FileFilter.alwaysTrue()))
        .extracting(FileSpec::location)
        .containsExactlyInAnyOrderElementsOf(tableFiles);

    var purgeStats =
        fileOps.purge(
            fileOps.findFiles(root + "table/", FileFilter.alwaysTrue()),
            PurgeSpec.DEFAULT_INSTANCE);

    soft.assertThat(purgeStats.purgeFileRequests()).isEqualTo(2L);
    soft.assertThat(fileIO.locations()).containsExactly(otherFile);
  }

  /**
   * Manifest lists also reference the manifest files added by previous snapshots, including
   * snapshots that are no longer in the table metadata. Each manifest file is read only once, via
   * the manifest list of the snapshot that added it, or via another manifest list if that snapshot
   * expired.
   */
  @ParameterizedTest
  @CsvSource({
    "false, 0, 1, 1",
    "true, 0, 1, 1",
    "true, 2, 3, 1",
    "false, 0, 5, 3",
    "true, 0, 5, 3",
    "true, 3, 5, 3",
    // More manifest files than the best-effort deduplicator considers
    "true, 0, 2, 5001",
    "true, 1, 2, 5001",
  })
  public void purgeIcebergTableReadsManifestFilesOnce(
      boolean appendHistory, int numExpiredSnapshots, int numSnapshots, int numManifestFiles) {
    var fileIO = new SyntheticFileIO();
    var fixtures =
        new IcebergFixtures(
            prefix(), numSnapshots, numManifestFiles, 1, appendHistory, numExpiredSnapshots, false);
    var expected = populate(fileIO, fixtures);

    var purgeStats =
        new FileOperationsImpl(fileIO)
            .purgeIcebergTable(tableMetadataLocation(fixtures), PurgeSpec.DEFAULT_INSTANCE);

    soft.assertThat(purgeStats)
        .extracting(
            PurgeStats::purgeFileRequests,
            PurgeStats::failedFilePurges,
            PurgeStats::failedIdentifications)
        .containsExactly((long) expected.size(), 0L, 0L);
    soft.assertThat(fileIO.locations()).isEmpty();
    // table metadata + manifest lists + manifest files, also counts reads of already deleted files
    soft.assertThat(fileIO.readAttempts())
        .isEqualTo(
            1L + numSnapshots - numExpiredSnapshots + (long) numSnapshots * numManifestFiles);
  }

  /**
   * A purge that is run again reads manifest lists that reference manifest files deleted by the
   * previous run. Reading those can fail with an error other than "not found", for example S3
   * answers 403 instead of 404 if the credentials only allow listing specific prefixes. Listing the
   * location confirms that the manifest file does not exist, so the purge completes.
   */
  @Test
  public void purgeIcebergTableIgnoresUnreadableMissingManifest() {
    var fileIO = new SyntheticFileIO();
    var fixtures = new IcebergFixtures(prefix(), 3, 2, 2);
    populate(fileIO, fixtures);
    var manifest = fixtures.manifestFilePath(2, 1);
    fileIO.deleteFile(manifest);
    fileIO.deleteFile(fixtures.dataFilePath(2, 1, 0));
    fileIO.deleteFile(fixtures.dataFilePath(2, 1, 1));
    fileIO.failReads(manifest::equals);

    var purgeStats =
        new FileOperationsImpl(fileIO)
            .purgeIcebergTable(tableMetadataLocation(fixtures), PurgeSpec.DEFAULT_INSTANCE);

    soft.assertThat(purgeStats)
        .extracting(
            PurgeStats::failedFilePurges,
            PurgeStats::failedIdentifications,
            PurgeStats::retainedFiles)
        .containsExactly(0L, 0L, 0L);
    soft.assertThat(fileIO.locations()).isEmpty();
  }

  /** Existence checks after a failed bulk delete are rate-limited like file deletes. */
  @Test
  public void purgeRateLimitsExistenceChecks() {
    var fileIO = new SyntheticFileIO();
    var locations =
        IntStream.range(0, 5).mapToObj(i -> prefix() + "file-" + i).collect(Collectors.toList());
    locations.forEach(location -> fileIO.put(location, new byte[1]));
    fileIO.failDeletes(location -> true);

    var purgeStats =
        new FileOperationsImpl(fileIO)
            .purge(
                locations.stream().map(BaseFileOperationsImpl::fileSpecFromLocation),
                PurgeSpec.DEFAULT_INSTANCE.withFileDeletesPerSecond(10d));

    soft.assertThat(fileIO.existsChecks()).isEqualTo(5L);
    soft.assertThat(purgeStats.failedFilePurges()).isEqualTo(5L);
    // 5 file deletes plus 5 existence checks at 10 per second, the first permit is immediate
    soft.assertThat(purgeStats.duration()).isGreaterThanOrEqualTo(Duration.ofMillis(800));
  }

  /** The reported failure details are bounded, the totals are not. */
  @Test
  public void purgeReportsBoundedFailures() {
    var fileIO = new SyntheticFileIO();
    var locations =
        IntStream.range(0, 150).mapToObj(i -> prefix() + "file-" + i).collect(Collectors.toList());
    locations.forEach(location -> fileIO.put(location, new byte[1]));
    fileIO.failDeletes(location -> true);

    var purgeStats =
        new FileOperationsImpl(fileIO)
            .purge(
                locations.stream().map(BaseFileOperationsImpl::fileSpecFromLocation),
                PurgeSpec.DEFAULT_INSTANCE);

    soft.assertThat(purgeStats.failedFilePurges()).isEqualTo(150L);
    soft.assertThat(purgeStats.failures())
        .hasSize(PurgeStats.MAX_REPORTED_FAILURES)
        .allMatch(failure -> failure.kind() == PurgeFailure.Kind.DELETION);
  }

  /**
   * Some {@code FileIO} implementations report files that do not exist as failed deletions, those
   * must not count as failures, for example when a purge is run again. Existence checks of missing
   * files can fail as well, for example S3 answers 403 instead of 404 if the credentials only allow
   * listing specific prefixes, listing the location then confirms that the file does not exist.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void purgeIcebergTableIgnoresFailedDeletesOfMissingFiles(boolean existsFails) {
    var fileIO = new SyntheticFileIO();
    var fixtures = new IcebergFixtures(prefix(), 3, 2, 2);
    populate(fileIO, fixtures);
    var missing = fixtures.dataFilePath(2, 0, 1);
    fileIO.deleteFile(missing);
    fileIO.failDeletes(missing::equals);
    if (existsFails) {
      fileIO.failReads(missing::equals);
    }

    var purgeStats =
        new FileOperationsImpl(fileIO)
            .purgeIcebergTable(tableMetadataLocation(fixtures), PurgeSpec.DEFAULT_INSTANCE);

    soft.assertThat(purgeStats)
        .extracting(PurgeStats::failedFilePurges, PurgeStats::failedIdentifications)
        .containsExactly(0L, 0L);
    soft.assertThat(fileIO.locations()).isEmpty();
  }

  /**
   * A cancelled purge retains all files that reference files that have not been deleted, so a later
   * purge deletes all remaining files.
   */
  @ParameterizedTest
  @ValueSource(ints = {0, 1, 7, 12, 17, 20, 21})
  public void purgeIcebergTableCancelled(int cancelAfterIssuedDeletes) {
    var fileIO = new SyntheticFileIO();
    var fixtures = new IcebergFixtures(prefix(), 3, 2, 2);
    var expected = populate(fileIO, fixtures);
    var fileOps = new FileOperationsImpl(fileIO);
    var issued = new AtomicLong();

    var purgeStats =
        fileOps.purgeIcebergTable(
            tableMetadataLocation(fixtures),
            PurgeSpec.DEFAULT_INSTANCE
                .withDeleteBatchSize(3)
                .withPurgeIssuedCallback(location -> issued.incrementAndGet())
                .withCancellationRequested(() -> issued.get() >= cancelAfterIssuedDeletes));

    soft.assertThat(purgeStats.cancelled()).isTrue();
    soft.assertThat(fileIO.locations()).contains(tableMetadataLocation(fixtures));
    soft.assertThat(fileIO.deletedLocations()).hasSizeLessThan(expected.size());

    var rerunStats =
        fileOps.purgeIcebergTable(tableMetadataLocation(fixtures), PurgeSpec.DEFAULT_INSTANCE);
    soft.assertThat(rerunStats.cancelled()).isFalse();
    soft.assertThat(fileIO.locations()).isEmpty();
  }

  /** Cancellation must not wait for a rate limit permit. */
  @Test
  public void purgeCancelledWhileRateLimited() {
    var fileIO = new SyntheticFileIO();
    var locations =
        IntStream.range(0, 10).mapToObj(i -> prefix() + "file-" + i).collect(Collectors.toList());
    locations.forEach(location -> fileIO.put(location, new byte[1]));
    var cancelAt = System.nanoTime() + 200_000_000L;

    var purgeStats =
        new FileOperationsImpl(fileIO)
            .purge(
                locations.stream().map(BaseFileOperationsImpl::fileSpecFromLocation),
                PurgeSpec.DEFAULT_INSTANCE
                    .withFileDeletesPerSecond(0.1d)
                    .withCancellationRequested(() -> System.nanoTime() >= cancelAt));

    soft.assertThat(purgeStats.cancelled()).isTrue();
    soft.assertThat(purgeStats.duration()).isLessThan(Duration.ofSeconds(5));
    soft.assertThat(fileIO.locations()).hasSize(10);
  }

  @Test
  public void identifyIcebergTableFilesReportsFailures() {
    var fileIO = new SyntheticFileIO();
    var fixtures = new IcebergFixtures(prefix(), 3, 2, 2);
    var expected = populate(fileIO, fixtures);
    var manifestList = fixtures.manifestListPath(1);
    var manifest = fixtures.manifestFilePath(3, 0);
    fileIO.failReads(location -> location.equals(manifestList) || location.equals(manifest));
    var fileOps = new FileOperationsImpl(fileIO);

    var failures = new ArrayList<IdentificationFailure>();
    var identified =
        fileOps.identifyIcebergTableFiles(tableMetadataLocation(fixtures), failures::add).toList();

    soft.assertThat(failures)
        .extracting(IdentificationFailure::location, IdentificationFailure::fileType)
        .containsExactlyInAnyOrder(
            tuple(manifestList, FileType.ICEBERG_MANIFEST_LIST),
            tuple(manifest, FileType.ICEBERG_MANIFEST_FILE));
    soft.assertThat(failures)
        .extracting(IdentificationFailure::failure)
        .allMatch(RuntimeIOException.class::isInstance);
    // Neither the unreadable files nor the files referenced by those are identified.
    soft.assertThat(identified)
        .extracting(FileSpec::location)
        .doesNotContain(
            manifestList, manifest, fixtures.dataFilePath(1, 0, 0), fixtures.dataFilePath(3, 0, 0))
        .hasSize(expected.size() - 1 - 2 * 3 - 1 - 2);

    failures.clear();
    soft.assertThat(
            fileOps.identifyIcebergTableFiles(prefix() + "missing.metadata.json", failures::add))
        .isEmpty();
    soft.assertThat(failures)
        .extracting(IdentificationFailure::location, IdentificationFailure::fileType)
        .containsExactly(tuple(prefix() + "missing.metadata.json", FileType.ICEBERG_METADATA));
  }

  @Test
  public void purgeIcebergTableStatisticsFiles() {
    var fileIO = new SyntheticFileIO();
    var fixtures = new IcebergFixtures(prefix(), 2, 1, 1);
    var expected = new HashSet<>(populate(fileIO, fixtures));

    var snapshotId = fixtures.tableMetadata.snapshots().getLast().snapshotId();
    var statisticsFile = prefix() + "metadata/stats.puffin";
    var partitionStatisticsFile = prefix() + "metadata/partition-stats.parquet";
    var tableMetadata =
        TableMetadata.buildFrom(fixtures.tableMetadata)
            .setStatistics(new GenericStatisticsFile(snapshotId, statisticsFile, 1L, 1L, List.of()))
            .setPartitionStatistics(
                ImmutableGenericPartitionStatisticsFile.builder()
                    .snapshotId(snapshotId)
                    .path(partitionStatisticsFile)
                    .fileSizeInBytes(1L)
                    .build())
            .build();
    fileIO.put(
        tableMetadataLocation(fixtures), TableMetadataParser.toJson(tableMetadata).getBytes(UTF_8));
    fileIO.put(statisticsFile, new byte[1]);
    fileIO.put(partitionStatisticsFile, new byte[1]);
    expected.add(statisticsFile);
    expected.add(partitionStatisticsFile);

    var purgeStats =
        new FileOperationsImpl(fileIO)
            .purgeIcebergTable(tableMetadataLocation(fixtures), PurgeSpec.DEFAULT_INSTANCE);

    soft.assertThat(purgeStats.purgeFileRequests()).isEqualTo(expected.size());
    soft.assertThat(fileIO.deletedLocations()).containsExactlyInAnyOrderElementsOf(expected);
    soft.assertThat(fileIO.locations()).isEmpty();
  }

  /**
   * Purging must consume the identified files lazily: when the first batch is deleted, only the
   * table metadata, one manifest list and one manifest file may have been read, not all manifest
   * files of a snapshot.
   */
  @Test
  public void purgeIcebergTableIsLazy() {
    var readsAtFirstDelete = new AtomicLong(-1L);
    var fileIO =
        new SyntheticFileIO() {
          @Override
          public void deleteFiles(Iterable<String> pathsToDelete) {
            readsAtFirstDelete.compareAndSet(-1L, inputStreamsOpened());
            super.deleteFiles(pathsToDelete);
          }
        };
    var fixtures = new IcebergFixtures(prefix(), 3, 10, 20);
    var expected = populate(fileIO, fixtures);

    var purgeStats =
        new FileOperationsImpl(fileIO)
            .purgeIcebergTable(
                tableMetadataLocation(fixtures),
                PurgeSpec.DEFAULT_INSTANCE.withDeleteBatchSize(10));

    soft.assertThat(purgeStats.purgeFileRequests()).isEqualTo(expected.size());
    soft.assertThat(readsAtFirstDelete).hasValue(3L);
  }

  @Test
  public void purgeContinuesAfterDeleteFailure() {
    var calls = new AtomicLong();
    var fileIO =
        new SyntheticFileIO() {
          @Override
          public void deleteFiles(Iterable<String> pathsToDelete) {
            if (calls.incrementAndGet() == 2) {
              throw new RuntimeIOException("Injected bulk delete failure");
            }
            super.deleteFiles(pathsToDelete);
          }
        };
    var locations =
        IntStream.range(0, 20).mapToObj(i -> prefix() + "file-" + i).collect(Collectors.toList());
    locations.forEach(location -> fileIO.put(location, new byte[1]));

    var purgeStats =
        new FileOperationsImpl(fileIO)
            .purge(
                locations.stream().map(BaseFileOperationsImpl::fileSpecFromLocation),
                PurgeSpec.DEFAULT_INSTANCE.withDeleteBatchSize(5));

    soft.assertThat(calls).hasValue(4L);
    soft.assertThat(purgeStats)
        .extracting(PurgeStats::purgeFileRequests, PurgeStats::failedFilePurges)
        .containsExactly(15L, 5L);
    soft.assertThat(fileIO.locations()).hasSize(5);
    // A failed bulk delete without details, for example because of throttling, must not cause
    // existence checks.
    soft.assertThat(fileIO.existsChecks()).isZero();
  }

  @Test
  public void findFilesAndPurge() {
    var fileIO = new SyntheticFileIO();
    var numFiles = 500;
    for (int i = 0; i < numFiles; i++) {
      fileIO.put(format("%spath/%d/%d", prefix(), i % 100, i), new byte[i % 7]);
    }
    // Must not be found, shares the prefix as a string, but not as a "directory"
    fileIO.put(prefix() + "path2/foo", new byte[1]);

    var fileOps = new FileOperationsImpl(fileIO);

    soft.assertThat(fileOps.findFiles(prefix() + "path/", FileFilter.alwaysTrue()))
        .hasSize(numFiles)
        .allMatch(fileSpec -> fileSpec.createdAtMillis().equals(OptionalLong.of(1L)));
    soft.assertThat(
            fileOps.findFiles(prefix() + "path/", fileSpec -> fileSpec.location().endsWith("/42")))
        .extracting(FileSpec::location)
        .containsExactly(prefix() + "path/42/42");

    var deletes = numFiles / 10;
    soft.assertThat(
            fileOps.purge(
                IntStream.range(0, deletes)
                    .mapToObj(i -> format("%spath/%d/%d", prefix(), i % 100, i))
                    .map(BaseFileOperationsImpl::fileSpecFromLocation),
                PurgeSpec.DEFAULT_INSTANCE))
        .extracting(PurgeStats::purgeFileRequests, PurgeStats::failedFilePurges)
        .containsExactly((long) deletes, 0L);

    soft.assertThat(fileOps.findFiles(prefix() + "path/", FileFilter.alwaysTrue()))
        .hasSize(numFiles - deletes);
    soft.assertThat(fileIO.exists(prefix() + "path2/foo")).isTrue();
  }

  @Test
  public void findFilesIsLazy() {
    var fileIO = new SyntheticFileIO();
    var numFiles = 50_000;
    for (int i = 0; i < numFiles; i++) {
      fileIO.put(format("%sdata/%010d", prefix(), i), new byte[0]);
    }

    var fileOps = new FileOperationsImpl(fileIO);

    try (var files = fileOps.findFiles(prefix(), FileFilter.alwaysTrue())) {
      soft.assertThat(files.limit(10)).hasSize(10);
    }
    soft.assertThat(fileIO.listedFiles()).isLessThan(100L);

    try (var files = fileOps.findFiles(prefix(), FileFilter.alwaysTrue())) {
      soft.assertThat(files.count()).isEqualTo(numFiles);
    }
  }

  @Test
  public void purgeDeduplicatesWithinBatch() {
    var fileIO = new SyntheticFileIO();
    var issued = new ArrayList<String>();

    var purgeStats =
        new FileOperationsImpl(fileIO)
            .purge(
                Stream.of("a", "b", "a", "c", "b", "a")
                    .map(name -> prefix() + name)
                    .map(BaseFileOperationsImpl::fileSpecFromLocation),
                PurgeSpec.DEFAULT_INSTANCE.withPurgeIssuedCallback(issued::add));

    soft.assertThat(purgeStats.purgeFileRequests()).isEqualTo(3L);
    soft.assertThat(fileIO.bulkDeleteSizes()).containsExactly(3);
    soft.assertThat(issued)
        .containsExactlyInAnyOrder(prefix() + "a", prefix() + "b", prefix() + "c");
  }

  @Test
  public void purgeReportsFailedDeletes() {
    var fileIO = new SyntheticFileIO();
    var locations = new HashSet<String>();
    for (int i = 0; i < 20; i++) {
      var location = prefix() + "file-" + i;
      fileIO.put(location, new byte[1]);
      locations.add(location);
    }
    Set<String> failing = Set.of(prefix() + "file-3", prefix() + "file-17");
    fileIO.failDeletes(failing::contains);

    var purgeStats =
        new FileOperationsImpl(fileIO)
            .purge(
                locations.stream().map(BaseFileOperationsImpl::fileSpecFromLocation),
                PurgeSpec.DEFAULT_INSTANCE.withDeleteBatchSize(5));

    soft.assertThat(purgeStats)
        .extracting(PurgeStats::purgeFileRequests, PurgeStats::failedFilePurges)
        .containsExactly(18L, 2L);
    soft.assertThat(fileIO.bulkDeleteSizes()).hasSize(4);
    soft.assertThat(fileIO.locations()).containsExactlyInAnyOrderElementsOf(failing);
  }

  @Test
  public void icebergIntegration() throws Exception {
    icebergIntegration(new SyntheticFileIO(), Map.of());
  }

  private static Set<String> snapshotManifestsAndDataFiles(IcebergFixtures fixtures, int snapshot) {
    var locations = new HashSet<String>();
    for (var manifest = 0; manifest < fixtures.numManifestFiles; manifest++) {
      locations.add(fixtures.manifestFilePath(snapshot, manifest));
      for (var dataFile = 0; dataFile < fixtures.numDataFiles; dataFile++) {
        locations.add(fixtures.dataFilePath(snapshot, manifest, dataFile));
      }
    }
    return locations;
  }

  private static Set<String> dataFiles(IcebergFixtures fixtures, int snapshot) {
    var locations = new HashSet<String>();
    for (var manifest = 0; manifest < fixtures.numManifestFiles; manifest++) {
      for (var dataFile = 0; dataFile < fixtures.numDataFiles; dataFile++) {
        locations.add(fixtures.dataFilePath(snapshot, manifest, dataFile));
      }
    }
    return locations;
  }

  private static String tableMetadataLocation(IcebergFixtures fixtures) {
    return fixtures.prefix + "foo.metadata.json";
  }

  /**
   * Populates the given file-IO with generated contents for the given fixtures, returns all
   * locations referenced by the table metadata, including the table metadata itself.
   */
  private static Set<String> populate(SyntheticFileIO fileIO, IcebergFixtures fixtures) {
    var locations = ConcurrentHashMap.<String>newKeySet();

    var metadataLocation = tableMetadataLocation(fixtures);
    fileIO.put(metadataLocation, fixtures.tableMetadataBytes);
    locations.add(metadataLocation);

    for (var snapshotId = 1; snapshotId <= fixtures.numSnapshots; snapshotId++) {
      var snapshot = snapshotId;
      if (snapshot > fixtures.numExpiredSnapshots) {
        var manifestListPath = fixtures.manifestListPath(snapshot);
        fileIO.putGenerated(manifestListPath, 1L, () -> fixtures.serializedManifestList(snapshot));
        locations.add(manifestListPath);
      }

      if (fixtures.deletionVectors) {
        var deleteManifestPath = fixtures.deleteManifestFilePath(snapshot);
        fileIO.putGenerated(
            deleteManifestPath,
            1L,
            () -> fixtures.serializedDeleteManifestFile(snapshot, deleteManifestPath));
        locations.add(deleteManifestPath);
        var dvsPath = fixtures.deletionVectorsPath(snapshot);
        fileIO.put(dvsPath, new byte[0]);
        locations.add(dvsPath);
      }

      for (var mf = 0; mf < fixtures.numManifestFiles; mf++) {
        var manifest = mf;
        var manifestFilePath = fixtures.manifestFilePath(snapshot, manifest);
        fileIO.putGenerated(
            manifestFilePath,
            1L,
            () -> fixtures.serializedManifestFile(snapshot, manifest, manifestFilePath));
        locations.add(manifestFilePath);

        for (var df = 0; df < fixtures.numDataFiles; df++) {
          var dataFilePath = fixtures.dataFilePath(snapshot, manifest, df);
          fileIO.put(dataFilePath, new byte[0]);
          locations.add(dataFilePath);
        }
      }
    }
    return locations;
  }
}
