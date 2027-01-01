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

Polaris needs IAM roles on the bucket for the identity it downscopes from (see below). [Hierarchical Namespace (HNS)](https://docs.cloud.google.com/storage/docs/hns-overview) is not required: buckets with and without HNS are supported. The rest of this page describes what differs when HNS is enabled. When vended credentials get 403 errors on an HNS bucket, check that the identity Polaris downscopes from holds the `storage.folders.*` permissions and that the feature flag `GCS_HNS_PARENT_FOLDER_CREATION_ENABLED` is `true`.

HNS support is controlled by the feature flag `GCS_HNS_PARENT_FOLDER_CREATION_ENABLED`, which is `false` by default and applies to every GCS bucket in the realm. Set it to `true` when a catalog in the realm writes to an HNS bucket, for example:

```properties
polaris.features."GCS_HNS_PARENT_FOLDER_CREATION_ENABLED"=true
```

{{< alert note >}}
`GCS_HNS_PARENT_FOLDER_CREATION_ENABLED` is in beta. It is expected to be replaced by a per-catalog setting in the GCS storage configuration and removed in a future release. See [apache/polaris#6508](https://github.com/apache/polaris/issues/6508).
{{< /alert >}}

While it is `false`, vended credentials are the same as for buckets without HNS, and writes that create folders on an HNS bucket fail with a permission error. Buckets without HNS work either way.

When the flag is `true`, vended write credentials include the folder rule below. Polaris does not detect whether a bucket has HNS enabled, so the rule is added for every GCS bucket. It only takes effect on HNS buckets: other buckets have no folder resources, so it grants nothing extra there. The rule adds a `folders/` clause per write location to the write condition, which counts against Google's 2,048-character limit on access boundary conditions. For each write location, for example a table at `gs://<bucket>/warehouse/ns/tbl/`:

- The write rule (`roles/storage.legacyBucketWriter`) covers `objects/warehouse/ns/tbl/` and `folders/warehouse/ns/tbl/` by prefix. Writers can create, rename and delete folders inside the table location, such as partition folders, as they can with directories on buckets without HNS.
- The vended credentials cannot create, rename or delete any folder outside the write locations, such as `folders/warehouse/ns/` or the folders of other tables. On HNS, writing an object needs its parent folders to exist, so before vending credentials for write locations (including those of cleanup tasks) Polaris itself creates the missing parent folders of each write location (here `warehouse/` and `warehouse/ns/`). It sends one recursive folder-creation request per distinct parent folder, retried on transient errors, using the same identity it downscopes from. Because creation is recursive, it can create folders outside the catalog's allowed locations, up to the bucket root; their names are prefixes of allowed paths, and the folders are empty.

A credential access boundary can only narrow the permissions of the identity that Polaris downscopes from: the configured `gcpServiceAccount`, or else the server's own credentials. That identity must therefore hold the `storage.folders.*` permissions on the bucket itself. When the flag is `true`, Polaris also uses that identity's `storage.folders.create` permission directly to create parent folders, which can lie outside the table locations. Without a `gcpServiceAccount`, the server's own credentials create the folders. Configure a `gcpServiceAccount` per catalog and grant it only what the catalog needs: the object permissions plus the `storage.folders.*` permissions, for example through a custom role.

Creating parent folders never blocks credential vending. All parent folder creation for one set of credentials has a total time limit of 10 seconds; folders not reached by then are skipped and logged in one warning. Buckets without HNS reject the request with HTTP 409, which Polaris ignores, or with 403 when the identity lacks `storage.folders.create`. Every other failure, including that 403, is logged as a warning, after retrying transient errors, each time Polaris generates new credentials. On an HNS bucket, writes under a missing folder then fail with a permission error until the folder exists; Polaris tries to create it again whenever it generates new credentials.

## Server credentials

By default, Polaris uses one server-side GCP credential to mint vended tokens and to access storage. Catalogs never carry this credential. Polaris uses the first of these that is configured:

1. A credentials file, set with `polaris.storage.gcp.credentials-file`, or its content, set with `polaris.storage.gcp.credentials`. Set one of the two: with both, a production readiness check stops Polaris from starting. Only service account key files (`service_account`) and Workload Identity Federation configuration files (`external_account`) are accepted.
2. A static access token, set with `polaris.storage.gcp.token`. Polaris does not refresh it, so it stops working when it expires. It is ignored when one of the properties above is set, and Polaris then reports a production readiness warning at startup.
3. [Application Default Credentials](https://cloud.google.com/docs/authentication/application-default-credentials): the `GOOGLE_APPLICATION_CREDENTIALS` environment variable pointing to a credentials file, or the service account attached to the workload.

```properties
polaris.storage.gcp.credentials-file=/var/run/secrets/polaris/credentials.json
```

A credentials file or content is loaded the first time it is used, and then kept until Polaris restarts. To rotate a key, replace the file or the property and restart Polaris.

### Named credentials

To use different credentials for different storages, enable the `RESOLVE_CREDENTIALS_BY_STORAGE_NAME` feature flag and set one credentials file per name, or its content with `polaris.storage.gcp.<storage>.credentials`:

```properties
polaris.features."RESOLVE_CREDENTIALS_BY_STORAGE_NAME"=true
polaris.storage.gcp.team-a.credentials-file=/var/run/secrets/team-a/credentials.json
```

Then set `storageName` on the GCS storage configuration of the catalog:

```json
{
  "storageType": "GCS",
  "allowedLocations": ["gs://team-a-bucket/"],
  "storageName": "team-a"
}
```

The credentials have the format `GOOGLE_APPLICATION_CREDENTIALS` points to, and a file must be readable by the Polaris server. Only service account key files (`service_account`) and Workload Identity Federation configuration files (`external_account`) are accepted. A Workload Identity Federation file holds no long-lived key.

The following rules apply:

- A storage without a `storageName`, or with an empty one, uses the credentials described in [Server credentials](#server-credentials).
- A `storageName` with no matching properties fails. Polaris does not fall back to the default credentials. Names are case-sensitive.
- When the feature flag is disabled, `storageName` is ignored for credential selection.
- If `gcsServiceAccount` is also set, the named credentials are used to impersonate that service account.
- A `storageName` is refused while `GCS_PRINCIPAL_ATTRIBUTION_ENABLED` is true. Attribution may use a federated identity instead of these credentials, so the name would apply to some requests only.
- A name's credentials are loaded the first time the name is used, and then kept until Polaris restarts. A name must have either a file or content: with both, or with only blank values, a production readiness check stops Polaris from starting. A bad file or content fails only the storages that use its name. A file that cannot be loaded is tried again on the next use.

In Kubernetes, mount a credentials file from a secret with the Helm chart's `extraVolumes` and `extraVolumeMounts`, or project the content of a secret into the container with `extraEnv`:

```yaml
extraEnv:
  - name: polaris.storage.gcp.team-a.credentials
    valueFrom:
      secretKeyRef:
        name: polaris-gcp-team-a
        key: credentials.json
```

Kubernetes accepts the property name as the variable name. The uppercase form described in [Configuring Polaris]({{% ref "../configuring-polaris.md" %}}) cannot define a name that contains a dash, such as `team-a`: use the property name, or set the property in a configuration file. In a properties file, the content must be on a single line.

Named credentials apply to the whole deployment, not to one realm. An administrator who can set `storageName` on a catalog in any realm where `RESOLVE_CREDENTIALS_BY_STORAGE_NAME` is enabled can select any configured name, and can set the catalog's allowed locations and `gcsServiceAccount`. Only configure names whose access is appropriate for everyone who can administer catalogs on this server.
