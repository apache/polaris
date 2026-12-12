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

package org.apache.polaris.storage.files.api;

import static com.google.common.base.Preconditions.checkState;

import java.util.OptionalDouble;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import org.apache.polaris.immutables.PolarisImmutable;
import org.immutables.value.Value;

/**
 * Provides parameters for purge/batch-deletion operations, most notably rate-limits like
 * {@linkplain #batchDeletesPerSecond() number of batch-delete operations per second} and {@link
 * #fileDeletesPerSecond() file deletions per second}. Setting these limits is inherently important
 * to ensure that the service does not hit rate limits enforced by the object storages and to keep
 * the pressure on the purging process reasonable.
 */
@SuppressWarnings("unused")
@PolarisImmutable
public interface PurgeSpec {
  PurgeSpec DEFAULT_INSTANCE = PurgeSpec.builder().build();

  int DEFAULT_BATCH_SIZE = 250;

  /**
   * Filter for the files to purge, accepts all files by default.
   *
   * <p>Table and view metadata can reference files outside the locations of a table or view, for
   * example via the {@code write.data.path} table property or via files added to a table. Purges
   * via table or view metadata delete all referenced files that this filter accepts, so call sites
   * should restrict the purge to the storage locations the table or view is allowed to use.
   *
   * <p>The filter can also select files by their attributes, for example to only purge files
   * created before a given time.
   */
  @Value.Default
  default FileFilter fileFilter() {
    return FileFilter.alwaysTrue();
  }

  PurgeSpec withFileFilter(FileFilter fileFilter);

  /**
   * Delete batch size for purge/batch-deletion operations.
   *
   * <p>Implementations may opt to ignore this parameter and enforce a reasonable different/lower
   * batch size required by the object storage system.
   */
  @Value.Default
  default int deleteBatchSize() {
    return DEFAULT_BATCH_SIZE;
  }

  PurgeSpec withDeleteBatchSize(int deleteBatchSize);

  /**
   * Callback being invoked right before a file location is being submitted to be purged.
   *
   * <p>Due to API constraints of {@link
   * org.apache.iceberg.io.SupportsBulkOperations#deleteFiles(Iterable)} it's barely possible to
   * identify files that failed a deletion.
   */
  @Value.Default
  default Consumer<String> purgeIssuedCallback() {
    return location -> {};
  }

  PurgeSpec withPurgeIssuedCallback(Consumer<String> purgeIssuedCallback);

  /**
   * Optional rate-limit on the number of individual file-deletions per second.
   *
   * <p>This setting is usually similar to using {@link #batchDeletesPerSecond()} times {@link
   * #deleteBatchSize()}, unless the implementaiton opted to choose a different batch size.
   *
   * @see #batchDeletesPerSecond()
   */
  OptionalDouble fileDeletesPerSecond();

  PurgeSpec withFileDeletesPerSecond(OptionalDouble fileDeletesPerSecond);

  PurgeSpec withFileDeletesPerSecond(double fileDeletesPerSecond);

  /**
   * Optional rate-limit on batch-delete operations per second
   *
   * @see #fileDeletesPerSecond()
   */
  OptionalDouble batchDeletesPerSecond();

  PurgeSpec withBatchDeletesPerSecond(OptionalDouble batchDeletesPerSecond);

  PurgeSpec withBatchDeletesPerSecond(double batchDeletesPerSecond);

  static ImmutablePurgeSpec.Builder builder() {
    return ImmutablePurgeSpec.builder();
  }

  /**
   * Cooperative cancellation: a purge stops as soon as possible once this returns {@code true} or
   * once the purging thread has been interrupted.
   *
   * <p>The supplier is checked before each file is submitted for deletion, before each bulk delete
   * and while waiting for the rate limits. When a purge stops, files that have not been submitted
   * yet are not deleted, including manifest files, manifest lists and table or view metadata files
   * whose referenced files might not have been deleted. The purge can therefore be run again later.
   * {@link PurgeStats#cancelled()} reports whether a purge stopped early.
   */
  @Value.Default
  default BooleanSupplier cancellationRequested() {
    return () -> false;
  }

  PurgeSpec withCancellationRequested(BooleanSupplier cancellationRequested);

  /**
   * How a purge via table or view metadata handles failures, defaults to {@link
   * FailureHandling#RETAIN_ON_FAILURE}.
   *
   * @see FailureHandling
   */
  @Value.Default
  default FailureHandling failureHandling() {
    return FailureHandling.RETAIN_ON_FAILURE;
  }

  PurgeSpec withFailureHandling(FailureHandling failureHandling);

  /**
   * How a purge handles manifest files, manifest lists and table or view metadata files when the
   * identification or the deletion of files has failed.
   *
   * <p>A purge cannot tell transient failures, like throttling, from permanent ones, like a corrupt
   * manifest file. Call sites can, for example via the number of attempts. A typical strategy is to
   * use {@link #RETAIN_ON_FAILURE} for the first attempts, and {@link #DELETE_REGARDLESS} for a
   * final attempt.
   */
  enum FailureHandling {
    /**
     * Retain manifest files, manifest lists and table or view metadata files that might reference
     * files that were not deleted, so a later purge can identify and delete those. A purge that
     * fails permanently, for example on a corrupt manifest file, never completes.
     */
    RETAIN_ON_FAILURE,
    /**
     * Delete all files that can be deleted, including files that could not be read. Files that are
     * only referenced by files that could not be read are left behind, they cannot be identified.
     */
    DELETE_REGARDLESS,
  }

  @Value.Check
  default void check() {
    checkState(deleteBatchSize() > 0, "deleteBatchSize must be positive");
  }
}
