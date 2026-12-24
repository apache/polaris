---
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
title: Configuring GCS Cloud Storage
linkTitle: Configuring GCS Cloud Storage
type: docs
weight: 600
---

This page provides guidance for configuring GCS Cloud Storage provider for use with Polaris. It covers credential vending, IAM roles, buckets with Hierarchical Namespace (HNS), and best practices to ensure secure and reliable integration.

All catalog operations in Polaris for Google Cloud Storage (GCS)—including listing, reading, and writing objects—are performed using credential vending, which issues scoped (vended) tokens for secure access.

Polaris needs IAM roles on the bucket for the identity it downscopes from (see below). [Hierarchical Namespace (HNS)](https://docs.cloud.google.com/storage/docs/hns-overview) is not required: buckets with and without HNS are supported. The rest of this page describes what differs when HNS is enabled. When vended credentials get 403 errors on an HNS bucket, check that the identity Polaris downscopes from holds the `storage.folders.*` permissions and that HNS support is on for the catalog.

HNS support is set per catalog by the `hierarchical` field of the catalog's GCS storage configuration. Set it to `true` when the catalog writes to an HNS bucket. A catalog that uses both HNS and non-HNS buckets should also use `true`. For example, to create a catalog with the management API:

```shell
curl -X POST https://<polaris-host>/api/management/v1/catalogs \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
        "catalog": {
          "type": "INTERNAL",
          "name": "warehouse_gcs",
          "properties": { "default-base-location": "gs://warehouse-bucket/prod/" },
          "storageConfigInfo": {
            "storageType": "GCS",
            "gcsServiceAccount": "polaris-warehouse@my-project.iam.gserviceaccount.com",
            "hierarchical": true
          }
        }
      }'
```

When `hierarchical` is unset, Polaris uses the deprecated feature flag `GCS_HNS_PARENT_FOLDER_CREATION_ENABLED` instead, which is `false` by default and applies to every GCS catalog in the realm that does not set `hierarchical`:

```properties
polaris.features."GCS_HNS_PARENT_FOLDER_CREATION_ENABLED"=true
```

An explicit `false` turns HNS support off for the catalog even when the flag is `true`. The flag will be removed in a future release. Before then, set `hierarchical: true` on every catalog that needs HNS support, using a management API update that includes the full storage configuration.

A REST update that replaces the storage configuration without `hierarchical` stores it as unset, so the catalog falls back to `GCS_HNS_PARENT_FOLDER_CREATION_ENABLED` (default `false`); it is not reset to `false`. An older CLI that runs `polaris catalogs update` with storage options does not know the field and can drop it the same way, so the catalog falls back to the flag.

While HNS support is off, vended credentials are the same as for buckets without HNS, and writes that create folders on an HNS bucket fail with a permission error. Buckets without HNS work either way.

When HNS support is on for the catalog (`hierarchical: true`, or unset with the flag `true`), vended write credentials include the folder rule below. Polaris does not detect whether a bucket has HNS enabled, so the rule is added for every GCS bucket of the catalog. It only takes effect on HNS buckets: other buckets have no folder resources, so it grants nothing extra there. The rule adds a `folders/` clause per write location to the write condition, which counts against Google's 2,048-character limit on access boundary conditions. For each write location, for example a table at `gs://<bucket>/warehouse/ns/tbl/`:

- The write rule (`roles/storage.legacyBucketWriter`) covers `objects/warehouse/ns/tbl/` and `folders/warehouse/ns/tbl/` by prefix. Writers can create, rename and delete folders inside the table location, such as partition folders, as they can with directories on buckets without HNS.
- The vended credentials cannot create, rename or delete any folder outside the write locations, such as `folders/warehouse/ns/` or the folders of other tables. On HNS, writing an object needs its parent folders to exist, so before vending credentials for write locations (including those of cleanup tasks) Polaris itself creates the missing parent folders of each write location (here `warehouse/` and `warehouse/ns/`). It sends one recursive folder-creation request per distinct parent folder, retried on transient errors, using the same identity it downscopes from. Because creation is recursive, it can create folders outside the catalog's allowed locations, up to the bucket root; their names are prefixes of allowed paths, and the folders are empty.

A credential access boundary can only narrow the permissions of the identity that Polaris downscopes from: the configured `gcpServiceAccount`, or else the server's own credentials. That identity must therefore hold the `storage.folders.*` permissions on the bucket itself. When HNS support is on for the catalog (`hierarchical: true`, or unset with the flag `true`), Polaris also uses that identity's `storage.folders.create` permission directly to create parent folders, which can lie outside the table locations. Without a `gcpServiceAccount`, the server's own credentials create the folders. Configure a `gcpServiceAccount` per catalog and grant it only what the catalog needs: the object permissions plus the `storage.folders.*` permissions, for example through a custom role.

Creating parent folders never blocks credential vending. All parent folder creation for one set of credentials has a total time limit of 10 seconds; folders not reached by then are skipped and logged in one warning. Buckets without HNS reject the request with HTTP 409, which Polaris ignores, or with 403 when the identity lacks `storage.folders.create`. Every other failure, including that 403, is logged as a warning, after retrying transient errors, each time Polaris generates new credentials. On an HNS bucket, writes under a missing folder then fail with a permission error until the folder exists; Polaris tries to create it again whenever it generates new credentials.
