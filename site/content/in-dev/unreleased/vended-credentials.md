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
title: Vended Credentials Reference
linkTitle: Vended Credentials Reference
type: docs
weight: 460
---

When an Iceberg client (Spark, Trino, PyIceberg, etc.) loads a table or view, Polaris can be
configured to return short-lived, scoped credentials that the client uses to access cloud storage
directly. These credentials are returned as key-value properties in the Iceberg REST API response
(see `LoadTableResult` and `LoadViewResult` in the [Iceberg REST
spec](https://github.com/apache/iceberg/blob/main/open-api/rest-catalog-open-api.yaml)).

Properties with kind `credential` carry sensitive material and are returned in the `credentials`
map of the API response (never logged). Properties with kind `config` carry non-sensitive
configuration and are returned in the `config` map.

There is no standard that defines common property names for vended credentials. The names Polaris
uses match what the Iceberg SDK expects for each storage type. This page documents the exact
property names Polaris emits so that client authors and operators can diagnose authentication
failures and understand client compatibility.

## AWS S3

Polaris calls [AWS STS `AssumeRole`](https://docs.aws.amazon.com/STS/latest/APIReference/API_AssumeRole.html)
with an inline session policy scoped to the specific table locations and operations (read, list,
write) the caller is authorized to perform. The resulting temporary credentials are returned to the
client.

{{% include-config-section "storage-aws" %}}

## Azure ADLS

Polaris generates a
[User Delegation SAS token](https://learn.microsoft.com/en-us/azure/storage/blobs/storage-blob-user-delegation-sas-create-dotnet)
for the container of the table. Azure limits the maximum validity of a User Delegation SAS token
to **seven days**.

The token is narrowed to the directory of the requested namespace or table when the storage
configuration sets `hierarchical` to `true` (hierarchical namespace enabled). This applies to
locations on the ADLS endpoint (`dfs.core.windows.net`) and on the Blob endpoint
(`blob.core.windows.net`). Otherwise the token applies to the whole container: it carries the
permissions of the grant (read and list, plus add, write and delete when the caller may write) on
every object in the container, not only under the table location. See
[SAS token scoping and HNS ACLs]({{% relref "./configuration/configuring-polaris-for-production/configuring-azure-blob-cloud-storage-specific#sas-token-scoping-and-hns-acls" %}}).

{{% include-config-section "storage-azure" %}}

{{< alert note >}}
The suffixed key forms (`adls.sas-token.<account-host>` and `adls.sas-token.<account-name>`) always
carry the same SAS token. Polaris emits all forms simultaneously so that different clients can each
find the key they expect without any client-specific configuration.
{{< /alert >}}

## Google Cloud Storage (GCS)

Polaris obtains a downscoped OAuth2 access token via Google's
[Credential Access Boundary](https://cloud.google.com/iam/docs/downscoping-short-lived-credentials)
mechanism. The token is scoped to the specific GCS buckets and path prefixes the caller is
authorized to access and supports optional service account impersonation.

{{% include-config-section "storage-gcs" %}}

## Credential refresh

When a client requests vended credentials by setting the `X-Iceberg-Access-Delegation` header to
`vended-credentials` on a table load or create request, Polaris also returns a credential-refresh
endpoint URL in the properties listed above (one per storage type). Iceberg clients that support
the Iceberg REST credential-refresh protocol can call this endpoint to obtain fresh credentials
before the current ones expire, avoiding the need to re-load the table.

The endpoint is only returned together with credentials: a response that carries no vended
credentials, for example because the request included `none` or because the storage configuration
does not vend credentials, does not contain it.

## Revoking table access

Polaris checks the principal's current table privileges whenever a client requests or refreshes
vended credentials. Once the principal loses all privileges that allow read or write delegation
for a table, Polaris denies new credential requests for that table.

Clients use the credentials they already hold directly with the storage provider. For example,
if you revoke read access in Polaris at 10:15 UTC and the credential expires at 11:00 UTC,
the client may still read for the remaining 45 minutes if the provider allows it. The credential
response reports the expiration in milliseconds since the Unix epoch.

* AWS S3 and Cloudflare R2, `s3.session-token-expires-at-ms`
* Azure ADLS, `adls.sas-token-expires-at-ms.<account-host>`
* GCS, `gcs.oauth2.token-expires-at`

To shorten the lifetime of new AWS STS sessions, Azure SAS tokens, or Cloudflare R2 temporary
credentials, lower `STORAGE_CREDENTIAL_DURATION_SECONDS` within the provider's supported range.
If credential caching is enabled, keep `STORAGE_CREDENTIAL_CACHE_DURATION_SECONDS` strictly below
`STORAGE_CREDENTIAL_DURATION_SECONDS`. Changing the cache duration has no effect on credentials
that clients already hold.

GCS ignores the credential duration setting. With service account impersonation, Polaris requests
one hour for the source token. The downscoped token uses the lifetime returned by Google, or the
source token's expiration if Google omits the lifetime.

## When delegation cannot be satisfied

`X-Iceberg-Access-Delegation` tells Polaris which access mechanisms the client supports. If the
header is present but the catalog can provide none of the requested mechanisms, Polaris fails the
request with `400 Bad Request` instead of returning the table without delegated access. The cases
are:

| Requested mechanism | When it cannot be satisfied | Response |
|---|---|---|
| `vended-credentials` | The catalog cannot vend credentials for the table's storage, for example an S3-compatible store configured with `stsUnavailable: true`. | `400` with message `Credential vending was requested for table <namespace.table>, but no credentials are available` |
| `vended-credentials` | Credential vending is disabled for the catalog, see [Disabling credential vending](#disabling-credential-vending). | `400` with message `Credential vending is not enabled for this catalog. Please consult applicable documentation for the catalog config property 'polaris.config.allow-credential-vending'` |
| `remote-signing`, alone or combined with `vended-credentials` when vending is not possible | Polaris does not implement remote signing. | `400` with message `This catalog cannot vend credentials or sign requests; request without X-Iceberg-Access-Delegation and configure storage credentials on the client` |

Polaris fails fast here on purpose. These conditions are static properties of the catalog (its
storage configuration, its settings, or a mechanism Polaris does not support), so a later request
for the same table would not succeed either. A client that asks for delegation usually has no
storage credentials of its own, and a `200` response without credentials would only move the
failure to the first data access, where it is much harder to diagnose.

### Clients that can work without delegation

A client that has storage credentials of its own can say so by including `none` in the header, a
value defined by the Iceberg REST specification. Polaris then treats the request like one without
the header: the table is returned without credentials, the request is authorized as a plain
metadata operation, and none of the `400` responses above apply. This holds whether `none` is sent
alone or together with `vended-credentials` or `remote-signing`; Polaris does not vend credentials
to a client that has said it can operate without them.

Clients that want credentials where the catalog can provide them should therefore send
`vended-credentials` without `none`, and accept the `400` responses above where it cannot.

For catalogs that cannot vend credentials, configure the client to authenticate to the object
store directly and omit the header. In Spark, for example, remove
`spark.sql.catalog.<name>.header.X-Iceberg-Access-Delegation` and provide the storage credentials
through the usual Hadoop or Iceberg FileIO properties. The
[S3 storage page]({{% relref "./configuration/configuring-polaris-for-production/configuring-aws-s3-cloud-storage-specific#s3-compatible-endpoints" %}})
shows this for S3-compatible stores without STS.

## Disabling credential vending

By default, Polaris may vend credentials to clients. To require that clients access storage with
their own identity instead, set the catalog property `polaris.config.allow-credential-vending` to
`false`, or set the realm default for all catalogs with
`polaris.features."ALLOW_CREDENTIAL_VENDING"=false`. The setting applies to internal and external
catalogs and to all storage types.

Requests that need vended credentials, including requests to refresh them, then fail with
`400 Bad Request` as described above. When a request to create or register a table fails for this
reason, the table is not created or registered. Requests without the
`X-Iceberg-Access-Delegation` header, or with `none` in it, succeed and return no credentials.

Some clients ask for vended credentials by default. PyIceberg, for example, sends
`vended-credentials` unless its configuration sets `header.X-Iceberg-Access-Delegation` to another
value, such as `none`.

Keep the following in mind when you use this setting:

* It only controls what clients receive. Polaris keeps using the configured storage identity for
  its own storage access, for example to read and write table metadata.
* Credentials that clients already hold stay valid until they expire, see
  [Revoking table access](#revoking-table-access).
* A value set on a catalog takes precedence over the realm default, so a catalog can enable
  vending again when the realm default is `false`.
* A catalog update through the Management API that contains properties replaces all of them. Include
  `polaris.config.allow-credential-vending` in such an update to keep it.
* During a rolling upgrade, set the catalog property only after all nodes run a version that
  supports it, and remove it before rolling back. Older nodes ignore the setting, and they reject
  requests to create or update a catalog that contain the property.

This setting is distinct from `polaris.config.enable.credential.vending`, which applies to external
catalogs only.

## Client compatibility summary

The table below summarizes which property forms are required by common clients, based on the
Iceberg SDK each client uses.

| Client                             | Storage type | Required properties                                            |
|------------------------------------|--------------|----------------------------------------------------------------|
| Apache Spark (Iceberg ≥ 1.8)       | S3           | `s3.access-key-id`, `s3.secret-access-key`, `s3.session-token` |
| Apache Spark (Iceberg ≥ 1.8)       | ADLS / Blob  | `adls.sas-token.<account-host>`                                |
| Apache Spark (Iceberg 1.7.x)       | ADLS / Blob  | `adls.sas-token.<account-name>`                                |
| PyIceberg (via `adlfs` / `fsspec`) | ADLS / Blob  | `adls.sas-token`, `adls.account-name`                          |
| Apache Spark / PyIceberg           | GCS          | `gcs.oauth2.token`                                             |

Polaris emits **all applicable forms simultaneously**, so no client-specific Polaris configuration
is required to switch between the clients listed above.
