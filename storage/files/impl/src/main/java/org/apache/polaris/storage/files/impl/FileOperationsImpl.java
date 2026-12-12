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

import com.google.common.base.Throwables;
import com.google.common.collect.Iterators;
import com.google.common.collect.Streams;
import com.google.common.util.concurrent.RateLimiter;
import jakarta.annotation.Nonnull;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Stream;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotParser;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.io.BulkDeletionFailureException;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.SupportsBulkOperations;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.apache.iceberg.view.ViewMetadata;
import org.apache.iceberg.view.ViewMetadataParser;
import org.apache.polaris.storage.files.api.FileFilter;
import org.apache.polaris.storage.files.api.FileOperations;
import org.apache.polaris.storage.files.api.FileSpec;
import org.apache.polaris.storage.files.api.FileType;
import org.apache.polaris.storage.files.api.IdentificationFailure;
import org.apache.polaris.storage.files.api.ImmutablePurgeStats;
import org.apache.polaris.storage.files.api.PurgeFailure;
import org.apache.polaris.storage.files.api.PurgeSpec;
import org.apache.polaris.storage.files.api.PurgeStats;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * @param fileIO the {@link FileIO} instance to use. The given instance must implement both {@link
 *     org.apache.iceberg.io.SupportsBulkOperations} and {@link
 *     org.apache.iceberg.io.SupportsPrefixOperations}.
 */
record FileOperationsImpl(@Nonnull FileIO fileIO) implements FileOperations {
  private static final Logger LOGGER = LoggerFactory.getLogger(FileOperationsImpl.class);

  @Override
  public Stream<FileSpec> findFiles(@Nonnull String prefix, @Nonnull FileFilter filter) {
    var prefixUri = StorageUri.of(prefix).resolve("/");
    if (fileIO instanceof SupportsPrefixOperations prefixOps) {
      return Streams.stream(prefixOps.listPrefix(prefix).iterator())
          .filter(Objects::nonNull)
          .map(fileInfo -> {
            var location = StorageUri.of(fileInfo.location());
            if (!location.isAbsolute()) {
              // ADLSFileIO does _not_ include the prefix, but GCSFileIO and S3FileIO do.
              location = prefixUri.resolve(location);
            }
            return FileSpec.builder()
                .location(location.toString())
                .size(fileInfo.size())
                .createdAtMillis(fileInfo.createdAtMillis())
                .build();
          })
          .filter(filter);
    }

    throw new IllegalStateException(
        format(
            "An Iceberg FileIO supporting prefix operations is required, but the given %s does not",
            fileIO.getClass().getName()));
  }

  @Override
  public Stream<FileSpec> identifyIcebergTableFiles(
      @Nonnull String tableMetadataLocation,
      @Nonnull Consumer<IdentificationFailure> failureConsumer) {
    var optionalTableMetadata = readTableMetadataFailsafe(tableMetadataLocation, failureConsumer);
    if (optionalTableMetadata.isEmpty()) {
      return Stream.empty();
    }
    var metadata = optionalTableMetadata.get();

    // Extract the information needed from 'metadata' up front, so that the returned stream does
    // not reference 'metadata' and GC is able to collect it as soon as possible.

    var statisticsFiles = new ArrayList<FileSpec>();
    for (var statisticsFile : nullToEmpty(metadata.statisticsFiles())) {
      statisticsFiles.add(
          FileSpec.fromLocationAndSize(statisticsFile.path(), statisticsFile.fileSizeInBytes())
              .fileType(FileType.ICEBERG_STATISTICS)
              .build());
    }
    for (var statisticsFile : nullToEmpty(metadata.partitionStatisticsFiles())) {
      statisticsFiles.add(
          FileSpec.fromLocationAndSize(statisticsFile.path(), statisticsFile.fileSizeInBytes())
              .fileType(FileType.ICEBERG_STATISTICS)
              .build());
    }

    var metadataFiles = new ArrayList<FileSpec>();
    metadataFiles.add(
        FileSpec.fromLocation(tableMetadataLocation).fileType(FileType.ICEBERG_METADATA).build());
    for (var metadataLogEntry : nullToEmpty(metadata.previousFiles())) {
      if (metadataLogEntry.file() != null && !metadataLogEntry.file().isEmpty()) {
        metadataFiles.add(
            FileSpec.fromLocation(metadataLogEntry.file())
                .fileType(FileType.ICEBERG_METADATA)
                .build());
      }
    }

    var specsById = metadata.specsById();
    var deduplicator = bestEffortDeduplicator();
    var readSnapshotIds = new HashSet<Long>();

    var snapshots =
        metadata.snapshots().stream()
            // Oldest snapshots first, so a manifest file is usually read via the manifest list of
            // the snapshot that added it, see identifyIcebergSnapshotFiles()
            .sorted(
                Comparator.comparingLong(Snapshot::sequenceNumber)
                    .thenComparingLong(Snapshot::timestampMillis))
            .toList();

    // Lazy iterators are used instead of Stream.flatMap(), because consuming a flat-mapped stream
    // via Stream.iterator(), as purge() does, buffers the whole inner stream, which would be all
    // files referenced by a snapshot.
    //
    // Return "dependencies" before the "metadata" itself, so the probability of being able to
    // resume a failed/aborted purge is higher.
    var files =
        Iterators.concat(
            Iterators.concat(
                Iterators.transform(
                    snapshots.iterator(),
                    snapshot ->
                        identifyIcebergSnapshotFiles(
                            snapshot, specsById, readSnapshotIds, deduplicator, failureConsumer))),
            statisticsFiles.iterator(),
            metadataFiles.iterator());
    return Streams.stream(files);
  }

  /**
   * Identifies the files of a snapshot.
   *
   * <p>The manifest list of a snapshot also references the manifest files that previous snapshots
   * added. Each manifest file entry in a manifest list contains the ID of the snapshot that added
   * it, and that snapshot's manifest list references it as well. A manifest file is therefore read
   * only via the manifest list of the snapshot that added it. Manifest files that were added by a
   * snapshot that is no longer in the table metadata, for example an expired one, or by a snapshot
   * whose manifest list has not been read (yet), are read via the best-effort deduplicator.
   *
   * @param readSnapshotIds IDs of the snapshots whose manifest lists have been read, updated by
   *     this function
   */
  private Iterator<FileSpec> identifyIcebergSnapshotFiles(
      Snapshot snapshot,
      Map<Integer, PartitionSpec> specsById,
      Set<Long> readSnapshotIds,
      Predicate<ManifestFile> deduplicator,
      Consumer<IdentificationFailure> failureConsumer) {
    var manifestListLocation = snapshot.manifestListLocation();
    var manifestListFileSpecs =
        manifestListLocation != null && !manifestListLocation.isEmpty()
            ? List.of(
                FileSpec.fromLocation(manifestListLocation)
                    .fileType(FileType.ICEBERG_MANIFEST_LIST)
                    .build())
            : List.<FileSpec>of();

    List<ManifestFile> manifests;
    try {
      manifests = readManifests(snapshot);
    } catch (Exception e) {
      LOGGER.warn("Failure reading manifest list file {}", manifestListLocation, e);
      failureConsumer.accept(
          new IdentificationFailure(
              String.valueOf(manifestListLocation), FileType.ICEBERG_MANIFEST_LIST, e));
      // Not returning the manifest list itself, so it is retained and a purge can be run again.
      return Collections.emptyIterator();
    }
    var snapshotId = snapshot.snapshotId();
    readSnapshotIds.add(snapshotId);
    Predicate<ManifestFile> readManifestFile =
        manifestFile -> {
          var addedSnapshotId = manifestFile.snapshotId();
          if (addedSnapshotId != null) {
            if (addedSnapshotId == snapshotId) {
              return true;
            }
            if (readSnapshotIds.contains(addedSnapshotId)) {
              return false;
            }
          }
          return deduplicator.test(manifestFile);
        };

    // Return "dependencies" before the "metadata" itself, so a failed/aborted purge can be
    // resumed.
    return Iterators.concat(
        Iterators.concat(
            Iterators.transform(
                Iterators.filter(manifests.iterator(), readManifestFile::test),
                manifestFile ->
                    identifyIcebergManifestFiles(manifestFile, specsById, failureConsumer))),
        manifestListFileSpecs.iterator());
  }

  /**
   * Reads the manifests of the given snapshot.
   *
   * <p>{@link Snapshot#allManifests(FileIO)} caches the manifests in the snapshot instance. Reading
   * the manifests from a copy of the snapshot prevents the snapshot instances referenced by the
   * table metadata from retaining the manifests of all snapshots.
   *
   * <p>Iceberg does not offer a public API to read a manifest list iteratively, independent of the
   * manifest list's file format. The manifests of a single snapshot are therefore held on heap.
   */
  private List<ManifestFile> readManifests(Snapshot snapshot) {
    return SnapshotParser.fromJson(SnapshotParser.toJson(snapshot)).allManifests(fileIO);
  }

  /**
   * Deduplicates manifest files that cannot be attributed to a snapshot whose manifest list has
   * been read, see {@link #identifyIcebergSnapshotFiles}. Considers the most recently seen manifest
   * file paths, so a manifest file can still be read more than once, which is safe, but costs
   * additional reads.
   */
  private Predicate<ManifestFile> bestEffortDeduplicator() {
    var set = new LinkedHashSet<String>();
    return manifestFile -> {
      synchronized (set) {
        if (set.size() > 10_000) {
          // limit the heap pressure of the deduplication set to 10,000 manifest files
          set.removeFirst();
        }
        var path = manifestFile.path();
        return set.add(path);
      }
    };
  }

  @SuppressWarnings("UnnecessaryDefault")
  private Iterator<FileSpec> identifyIcebergManifestFiles(
      ManifestFile manifestFile,
      Map<Integer, PartitionSpec> specsById,
      Consumer<IdentificationFailure> failureConsumer) {

    // The manifest-file reader needs to be closed, so the referenced files are collected eagerly,
    // which limits the heap usage to the files referenced by a single manifest file.
    // Deletion vectors of different data files are usually stored in the same Puffin file, so the
    // same location can be referenced by many entries of a delete manifest file.
    var files = new LinkedHashMap<String, FileSpec>();
    try (var contentFilesIter =
        switch (manifestFile.content()) {
          case DATA -> ManifestFiles.read(manifestFile, fileIO, specsById).iterator();
          case DELETES ->
              ManifestFiles.readDeleteManifest(manifestFile, fileIO, specsById).iterator();
          default -> {
            LOGGER.warn(
                "Unsupported content type {} in manifest {}",
                manifestFile.content(),
                manifestFile.path());
            yield CloseableIterator.<ContentFile<? extends ContentFile<?>>>empty();
          }
        }) {
      while (contentFilesIter.hasNext()) {
        var contentFile = contentFilesIter.next();
        files.computeIfAbsent(
            contentFile.location(),
            location ->
                FileSpec.fromLocationAndSize(location, contentFile.fileSizeInBytes())
                    .fileType(FileType.fromContentFile(contentFile))
                    .build());
      }
    } catch (Exception e) {
      LOGGER.warn("Failure reading manifest file {}", manifestFile.path(), e);
      failureConsumer.accept(
          new IdentificationFailure(manifestFile.path(), FileType.ICEBERG_MANIFEST_FILE, e));
      // Not returning the manifest file itself, so it is retained and a purge can be run again.
      return files.values().iterator();
    }

    // Return "dependencies" before the "metadata" itself, so the probability of being able to
    // resume a failed/aborted purge is higher.
    return Iterators.concat(
        files.values().iterator(),
        Iterators.singletonIterator(
            FileSpec.fromLocationAndSize(manifestFile.path(), manifestFile.length())
                .fileType(FileType.ICEBERG_MANIFEST_FILE)
                .build()));
  }

  private static <T> List<T> nullToEmpty(List<T> list) {
    return list != null ? list : List.of();
  }

  @Override
  public Stream<FileSpec> identifyIcebergViewFiles(
      @Nonnull String viewMetadataLocation,
      @Nonnull Consumer<IdentificationFailure> failureConsumer) {
    var optionalViewMetadata = readViewMetadataFailsafe(viewMetadataLocation, failureConsumer);
    if (optionalViewMetadata.isEmpty()) {
      return Stream.empty();
    }

    var metadataFileSpec =
        FileSpec.fromLocation(viewMetadataLocation).fileType(FileType.ICEBERG_METADATA).build();

    return Stream.of(metadataFileSpec);
  }

  @Override
  public PurgeStats purgeIcebergTable(@Nonnull String tableMetadataLocation, PurgeSpec purgeSpec) {
    return purge(
        tableMetadataLocation,
        purgeSpec,
        failureConsumer -> identifyIcebergTableFiles(tableMetadataLocation, failureConsumer));
  }

  @Override
  public PurgeStats purgeIcebergView(@Nonnull String viewMetadataLocation, PurgeSpec purgeSpec) {
    return purge(
        viewMetadataLocation,
        purgeSpec,
        failureConsumer -> identifyIcebergViewFiles(viewMetadataLocation, failureConsumer));
  }

  /**
   * Purges the files identified via the table or view metadata and then the metadata file itself.
   * With {@link PurgeSpec.FailureHandling#RETAIN_ON_FAILURE}, the metadata file is only deleted if
   * all other files were deleted, so the purge can be run again otherwise.
   */
  private PurgeStats purge(
      String metadataLocation,
      PurgeSpec purgeSpec,
      Function<Consumer<IdentificationFailure>, Stream<FileSpec>> identify) {
    var batcher = newBatcher(purgeSpec);
    var fileFilter = purgeSpec.fileFilter();
    var files =
        identify
            .apply(failure ->
                batcher.identificationFailed(failure, !failure.location().equals(metadataLocation)))
            .filter(file -> !file.location().equals(metadataLocation))
            .filter(fileFilter);
    return purge(
        batcher,
        files,
        () -> {
          var metadataFile =
              FileSpec.fromLocation(metadataLocation).fileType(FileType.ICEBERG_METADATA).build();
          if (fileFilter.test(metadataFile)) {
            batcher.add(metadataFile);
          }
        });
  }

  @Override
  public PurgeStats purge(@Nonnull Stream<FileSpec> locationStream, PurgeSpec purgeSpec) {
    return purge(newBatcher(purgeSpec), locationStream, () -> {});
  }

  private PurgeBatcher newBatcher(PurgeSpec purgeSpec) {
    if (!(fileIO instanceof SupportsBulkOperations bulkOps)) {
      throw new IllegalStateException(
          format(
              "An Iceberg FileIO supporting bulk operations is required, but the given %s does not",
              fileIO.getClass().getName()));
    }
    return new PurgeBatcher(purgeSpec, fileIO, bulkOps);
  }

  private PurgeStats purge(PurgeBatcher batcher, Stream<FileSpec> files, Runnable finalFiles) {
    var startedNanos = System.nanoTime();

    var iter = files.iterator();
    while (!batcher.cancelled() && iter.hasNext()) {
      batcher.add(iter.next());
    }
    batcher.flush();

    if (!batcher.cancelled()) {
      finalFiles.run();
      batcher.flush();
    }

    return ImmutablePurgeStats.builder()
        .purgeFileRequests(batcher.purged)
        .failedFilePurges(batcher.failed)
        .failedIdentifications(batcher.failedIdentifications)
        .retainedFiles(batcher.retained)
        .failures(batcher.failures)
        .cancelled(batcher.cancelled())
        .duration(Duration.ofNanos(System.nanoTime() - startedNanos))
        .build();
  }

  /**
   * Collects files into bulk deletes.
   *
   * <p>Files that reference other files, like manifest files, manifest lists and table or view
   * metadata files, are called "container" files here. Purges that identify the files via table or
   * view metadata return the referenced files before the container file that references them.
   * Deleting a container file before all files referenced by it have been deleted would leave the
   * referenced files behind, no later purge could find them. Container files are therefore
   * collected in a separate batch, which is deleted only after all previously collected other files
   * have been deleted. With {@link PurgeSpec.FailureHandling#RETAIN_ON_FAILURE}, container files
   * are only deleted if no deletion or identification has failed so far. Since the referenced files
   * always come first, a container file deleted under these conditions does not reference any file
   * that is left behind. Container files of different types are not deleted in the same bulk
   * delete, because a manifest list references manifest files, and a table metadata file references
   * manifest lists.
   */
  @SuppressWarnings("UnstableApiUsage")
  static final class PurgeBatcher {
    private final PurgeSpec purgeSpec;
    private final FileIO fileIO;
    private final SupportsBulkOperations bulkOps;
    private final boolean retainOnFailure;

    private final int deleteBatchSize;

    // Using a `Map` prevents duplicate paths in a single bulk-deletion.
    private final Map<String, FileType> batch = new HashMap<>();
    private final Map<String, FileType> containerBatch = new HashMap<>();
    private FileType containerBatchType;

    private final RateLimiter fileDeleteRateLimiter;
    private final RateLimiter batchDeleteRateLimiter;

    private boolean cancelled;

    long purged = 0L;

    long failed = 0L;

    long failedIdentifications = 0L;

    long retained = 0L;

    final List<PurgeFailure> failures = new ArrayList<>();

    PurgeBatcher(PurgeSpec purgeSpec, FileIO fileIO, SupportsBulkOperations bulkOps) {
      var implSpecificLimit = implSpecificDeleteBatchLimit(bulkOps);

      this.deleteBatchSize = Math.clamp(purgeSpec.deleteBatchSize(), 1, implSpecificLimit);

      this.purgeSpec = purgeSpec;
      this.fileIO = fileIO;
      this.bulkOps = bulkOps;
      this.retainOnFailure =
          purgeSpec.failureHandling() == PurgeSpec.FailureHandling.RETAIN_ON_FAILURE;

      fileDeleteRateLimiter = createLimiter(purgeSpec.fileDeletesPerSecond());
      batchDeleteRateLimiter = createLimiter(purgeSpec.batchDeletesPerSecond());
    }

    private static RateLimiter createLimiter(OptionalDouble optionalDouble) {
      // null means unlimited
      return optionalDouble.isPresent() ? RateLimiter.create(optionalDouble.getAsDouble()) : null;
    }

    /**
     * Whether cancellation has been requested via {@link PurgeSpec#cancellationRequested()} or by
     * interrupting the current thread.
     */
    boolean cancelled() {
      if (!cancelled) {
        cancelled =
            purgeSpec.cancellationRequested().getAsBoolean()
                || Thread.currentThread().isInterrupted();
      }
      return cancelled;
    }

    private boolean retainContainers() {
      return retainOnFailure && (failed > 0L || failedIdentifications > 0L);
    }

    /**
     * Records a file that could not be read during identification, except for files that do not
     * exist. A file that does not exist cannot be read by a later purge either, and a manifest file
     * may have been deleted by the same purge or a previous run of it already, because the
     * deduplication of manifest files is only best effort, and because container files can be
     * retained while the files they reference were deleted. With {@link
     * PurgeSpec.FailureHandling#DELETE_REGARDLESS}, the file is deleted, if {@code deletable}.
     */
    void identificationFailed(IdentificationFailure failure, boolean deletable) {
      if (Throwables.getCausalChain(failure.failure()).stream()
              .anyMatch(NotFoundException.class::isInstance)
          || confirmedMissing(failure.location())) {
        return;
      }
      failedIdentifications++;
      recordFailure(
          failure.location(),
          failure.fileType(),
          PurgeFailure.Kind.IDENTIFICATION,
          failure.failure().toString());
      if (deletable && !retainOnFailure) {
        var file = FileSpec.fromLocation(failure.location()).fileType(failure.fileType()).build();
        if (purgeSpec.fileFilter().test(file)) {
          add(file);
        }
      }
    }

    private void recordFailure(
        String location, FileType fileType, PurgeFailure.Kind kind, String reason) {
      if (failures.size() < PurgeStats.MAX_REPORTED_FAILURES) {
        failures.add(new PurgeFailure(location, fileType, kind, reason));
      }
    }

    void add(FileSpec file) {
      if (!acquire(fileDeleteRateLimiter)) {
        return;
      }

      var fileType = file.fileType().orElse(FileType.UNKNOWN);
      if (isContainer(fileType)) {
        if (fileType != containerBatchType || containerBatch.size() >= deleteBatchSize) {
          flushContainerBatch();
        }
        containerBatchType = fileType;
        containerBatch.put(file.location(), fileType);
      } else {
        batch.put(file.location(), fileType);
        if (batch.size() >= deleteBatchSize) {
          delete(batch);
        }
      }
    }

    void flush() {
      flushContainerBatch();
    }

    private void flushContainerBatch() {
      delete(batch);
      if (!containerBatch.isEmpty() && !cancelled() && retainContainers()) {
        // Retained, the files referenced by these container files might not have been deleted.
        retained += containerBatch.size();
        containerBatch.clear();
      }
      delete(containerBatch);
    }

    private static boolean isContainer(FileType fileType) {
      return switch (fileType) {
        case ICEBERG_METADATA, ICEBERG_MANIFEST_LIST, ICEBERG_MANIFEST_FILE -> true;
        default -> false;
      };
    }

    private void delete(Map<String, FileType> files) {
      int size = files.size();
      if (size == 0) {
        return;
      }
      try {
        if (cancelled() || !acquire(batchDeleteRateLimiter)) {
          return;
        }
        files.keySet().forEach(purgeSpec.purgeIssuedCallback());
        bulkOps.deleteFiles(files.keySet());
        purged += size;
      } catch (BulkDeletionFailureException e) {
        // Some FileIO implementations also report files that do not exist as failures, so check
        // which files still exist.
        LOGGER.warn("Failure deleting {} of a batch of {} files", e.numberFailedObjects(), size, e);
        files.forEach((location, fileType) -> {
          if (mayExist(location)) {
            deleteFailed(location, fileType, e);
          } else {
            purged++;
          }
        });
      } catch (RuntimeException e) {
        // Other failures, for example throttling or connectivity issues, must not abort the whole
        // purge either. Whether files of the batch were deleted is unknown, all count as failed.
        // Checking each file now would add load to an object store that is likely throttling.
        LOGGER.warn("Failure deleting a batch of {} files", size, e);
        files.forEach((location, fileType) -> deleteFailed(location, fileType, e));
      } finally {
        files.clear();
      }
    }

    private void deleteFailed(String location, FileType fileType, RuntimeException failure) {
      failed++;
      recordFailure(location, fileType, PurgeFailure.Kind.DELETION, failure.toString());
    }

    /**
     * Whether the given file might exist. The existence checks are rate-limited like file deletes.
     */
    private boolean mayExist(String location) {
      if (!acquire(fileDeleteRateLimiter)) {
        return true;
      }
      try {
        return fileIO.newInputFile(location).exists();
      } catch (RuntimeException e) {
        return !confirmedMissing(location);
      }
    }

    /**
     * Whether listing the given location confirms that the file does not exist.
     *
     * <p>Reads and existence checks of files that do not exist do not always fail with a "not
     * found" error. For example, S3 answers 403 instead of 404 for a missing object, if the
     * credentials do not allow listing the bucket unconditionally, like credentials that only allow
     * listing specific prefixes. Listing the location itself is allowed in that case. Only an empty
     * listing confirms that the file does not exist, any listed file, which might be the file
     * itself, or a failing listing does not.
     */
    private boolean confirmedMissing(String location) {
      if (!(fileIO instanceof SupportsPrefixOperations prefixOps)) {
        return false;
      }
      try {
        return !prefixOps.listPrefix(location).iterator().hasNext();
      } catch (RuntimeException e) {
        return false;
      }
    }

    /**
     * Waits for a permit of the given rate limiter, if any, returns {@code false} if the purge has
     * been cancelled while waiting. {@link RateLimiter#acquire()} cannot be interrupted, so permits
     * are polled.
     */
    private boolean acquire(RateLimiter rateLimiter) {
      if (rateLimiter == null) {
        return true;
      }
      while (!rateLimiter.tryAcquire()) {
        if (cancelled()) {
          return false;
        }
        try {
          Thread.sleep(10L);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          cancelled = true;
          return false;
        }
      }
      return true;
    }
  }

  /** Figure out the hard-coded max batch size limit for a particular FileIO implementation. */
  static int implSpecificDeleteBatchLimit(SupportsBulkOperations bulkOps) {
    var className = bulkOps.getClass().getSimpleName();
    return switch (className) {
      // See https://aws.amazon.com/blogs/aws/amazon-s3-multi-object-deletion/
      case "S3FileIO" -> 1000;
      // See https://cloud.google.com/storage/docs/batch
      case "GCSFileIO" -> 100;
      // ADLS limited to 50, because the implementation, as of Iceberg 1.10, uses one thread per
      // file to be deleted (no specialized bulk deletion).
      case "ADLSFileIO" -> 50;
      // Use a reasonable(?) default for all other FileIO implementations.
      default -> 50;
    };
  }

  private Optional<TableMetadata> readTableMetadataFailsafe(
      String tableMetadataLocation, Consumer<IdentificationFailure> failureConsumer) {
    try {
      var inputFile = fileIO.newInputFile(tableMetadataLocation);
      return Optional.of(TableMetadataParser.read(inputFile));
    } catch (Exception e) {
      LOGGER.warn("Failure reading table metadata file {}", tableMetadataLocation, e);
      failureConsumer.accept(
          new IdentificationFailure(tableMetadataLocation, FileType.ICEBERG_METADATA, e));
      return Optional.empty();
    }
  }

  private Optional<ViewMetadata> readViewMetadataFailsafe(
      String viewMetadataLocation, Consumer<IdentificationFailure> failureConsumer) {
    try {
      var inputFile = fileIO.newInputFile(viewMetadataLocation);
      return Optional.of(ViewMetadataParser.read(inputFile));
    } catch (Exception e) {
      LOGGER.warn("Failure reading view metadata file {}", viewMetadataLocation, e);
      failureConsumer.accept(
          new IdentificationFailure(viewMetadataLocation, FileType.ICEBERG_METADATA, e));
      return Optional.empty();
    }
  }
}
