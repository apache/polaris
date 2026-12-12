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

import java.time.Duration;
import java.util.List;
import org.apache.polaris.immutables.PolarisImmutable;
import org.immutables.value.Value;

/**
 * Result of a purge operation.
 *
 * <p>Call sites use it to log or report the outcome of a purge, for example as metrics, and to
 * decide whether the purge needs to run again: a purge that was {@linkplain #cancelled()
 * cancelled}, or that has {@linkplain #retainedFiles() retained files} or reported {@linkplain
 * #failures() failures}, has not deleted all files.
 */
@PolarisImmutable
public interface PurgeStats {
  /** Runtime of the purge operation. */
  Duration duration();

  /**
   * The number of files submitted for deletion, minus the {@link #failedFilePurges() failed ones}.
   */
  long purgeFileRequests();

  /**
   * Number of files that still exist after their deletion failed.
   *
   * <p>When a bulk delete reports failed files, the purge checks which files of that bulk delete
   * still exist, because some {@code FileIO} implementations also report files that do not exist as
   * failures. A file whose existence cannot be checked counts as still existing. When a bulk delete
   * fails otherwise, for example because of throttling, all its files count as failed.
   */
  long failedFilePurges();

  /**
   * Number of files that could not be read while identifying the files to purge, for example
   * manifest lists or manifest files. Those files and the files referenced by them were not purged.
   * Files that do not exist are not counted.
   *
   * <p>Always {@code 0} for purge operations that do not identify files.
   *
   * @see IdentificationFailure
   */
  @Value.Default
  default long failedIdentifications() {
    return 0L;
  }

  /**
   * Number of manifest files, manifest lists and table or view metadata files that were not
   * deleted, because files referenced by them might not have been deleted, see {@link
   * PurgeSpec.FailureHandling#RETAIN_ON_FAILURE}. Files that were not deleted because of a
   * cancellation are not counted.
   */
  @Value.Default
  default long retainedFiles() {
    return 0L;
  }

  /**
   * Details of the files that could not be read or not be deleted, at most {@value
   * #MAX_REPORTED_FAILURES} entries. {@link #failedIdentifications()} and {@link
   * #failedFilePurges()} contain the total numbers.
   */
  List<PurgeFailure> failures();

  int MAX_REPORTED_FAILURES = 100;

  /**
   * Whether the purge stopped early, because cancellation has been requested.
   *
   * @see PurgeSpec#cancellationRequested()
   */
  @Value.Default
  default boolean cancelled() {
    return false;
  }
}
