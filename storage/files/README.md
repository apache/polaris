<!--
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Polaris object store operations

API and implementations to perform long-running operations against object stores.

Functionalities to scan an object store and to purge files are separated. Filter mechanisms are used to
select the files to be deleted (purged).

There are implementations to identify the files referenced by a particular Iceberg table or view metadata, including
statistics files, manifest lists of all snapshots, the manifest files and the data/delete files.

The file operations perform no effort to identify duplicates during the identification of files referenced by
a table or view metadata.
This means that, for example, a data file referenced in multiple manifest files will be returned twice.

Purge operations are performed in one or multiple bulk delete operations.
The implementation takes care of not including the same file more than once within a single bulk delete operation.

All implemented operations are designed to be resilient against failures as those are expected to be run as
maintenance operations or as part of such.
The operations are implemented to continue in case of errors and eventually succeed instead of failing eagerly.
Files that cannot be read while identifying the files referenced by a table or view metadata are reported to an
optional failure consumer and counted in the purge statistics, so call sites can detect incomplete results.
Maintenance operations are usually not actively observed, and manually fixing consistency issues in object
stores is not a straightforward task for users.

Purges via table or view metadata can be run again after a partial failure or a cancellation.
Manifest files, manifest lists and metadata files are only deleted after the files they reference have been
deleted, and only as long as no deletion or identification failed, otherwise they are retained.
The table or view metadata file is deleted last.
A purge that fails permanently, for example on a corrupt manifest file, would never complete this way.
Call sites can therefore choose `PurgeSpec.FailureHandling.DELETE_REGARDLESS`, for example for a final attempt, which
deletes all files that can be deleted and leaves only the files behind that cannot be identified anymore.
Purge statistics report the number of retained files and the details of up to 100 failures.
Purges support cooperative cancellation via `PurgeSpec.cancellationRequested()` and thread interrupts.

Table and view metadata can reference files outside the table's or view's locations.
Call sites should restrict purges to the allowed storage locations via `PurgeSpec.fileFilter()`.

# Known limitations

* Only the snapshots of the current table metadata are used to identify files. Files that are only referenced by
  previous table metadata files, for example of snapshots that were expired without deleting their files, are
  not identified.
* View metadata does not reference previous view metadata files, so only the current view metadata file is
  identified.

# Potential future enhancements

The operations provided by `FileOperations` are meant for maintenance operations, which are not
time- or performance-critical.
It is more important that the operations are resilient against failures, do not add unnecessary CPU or heap pressure
and eventually succeed.
Further, maintenance operations should not eat up too much I/O bandwidth to not interfere with other user-facing
operations.

Depending on the overall load of the system, it might be worth running some operations in parallel.

# Code architecture

The code is split in two modules. One for the (Polaris internal) API interfaces and one for the implementations.

Unit tests use a synthetic, in-memory `FileIO` implementation, which supports prefix and bulk operations,
failure injection and operation counters.
Integration tests run against emulators for S3, GCS and ADLS in test containers.

The actual object store interaction of the current implementation is delegated to Iceberg `FileIO` implementations.
Only `FileIO` implementations that support prefix-operations (`SupportsPrefixOperations` interface) and
bulk-operations (`SupportsBulkOperations` interface) are currently supported.
The `FileIO` implementations `S3FileIO`, `GCSFileIO` and `ADLSFileIO` support both.
Beside the necessary `FileIO` usage in `FileOperationsFactory`, none of the API functions refer to `FileIO`
to allow the API to be implemented against other, more tailored object store backend implementations.
