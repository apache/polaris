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
title: "Apache Polaris 1.10.0"
linkTitle: "1.10.0"
release_version: "1.10.0"
release_date: "2026-12-25"
weight: -11000
hide_summary: true
type: downloads
menus:
  main:
    parent: releases
    weight: -11000
    identifier: releases-1.10.0
---

Released on December 25th, 2026.

### Downloads

| Artifact                                                                                                                                                                              | PGP Sig                                                                                                                            | SHA-512                                                                                                                                  |
|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------|
| [source tar.gz](https://dlcdn.apache.org/polaris/1.10.0/apache-polaris-1.10.0.tar.gz)                                                                                                   | [.asc](https://dlcdn.apache.org/polaris/1.10.0/apache-polaris-1.10.0.tar.gz.asc)                                                     | [.sha512](https://dlcdn.apache.org/polaris/1.10.0/apache-polaris-1.10.0.tar.gz.sha512)                                                     |
| [binary tgz](https://dlcdn.apache.org/polaris/1.10.0/polaris-bin-1.10.0.tgz)                                                                                                            | [.asc](https://dlcdn.apache.org/polaris/1.10.0/polaris-bin-1.10.0.tgz.asc)                                                           | [.sha512](https://dlcdn.apache.org/polaris/1.10.0/polaris-bin-1.10.0.tgz.sha512)                                                           |
| [binary zip](https://dlcdn.apache.org/polaris/1.10.0/polaris-bin-1.10.0.zip)                                                                                                            | [.asc](https://dlcdn.apache.org/polaris/1.10.0/polaris-bin-1.10.0.zip.asc)                                                           | [.sha512](https://dlcdn.apache.org/polaris/1.10.0/polaris-bin-1.10.0.zip.sha512)                                                           |

#### Spark client

Use the Maven coordinates with the `--packages` option of Spark. With the `--jars` option, use the client JAR together
with the `iceberg-spark-runtime` JAR for the same Spark and Scala versions and the Iceberg version listed here.

| Spark | Scala | Maven coordinates | Client JAR | PGP Sig | SHA-512 | Iceberg |
|-------|-------|-------------------|------------|---------|---------|---------|
| 3.5 | 2.12 | `org.apache.polaris:polaris-spark-3.5_2.12:1.10.0` | [jar](https://repo1.maven.org/maven2/org/apache/polaris/polaris-spark-3.5_2.12/1.10.0/polaris-spark-3.5_2.12-1.10.0.jar) | [.asc](https://repo1.maven.org/maven2/org/apache/polaris/polaris-spark-3.5_2.12/1.10.0/polaris-spark-3.5_2.12-1.10.0.jar.asc) | [.sha512](https://repo1.maven.org/maven2/org/apache/polaris/polaris-spark-3.5_2.12/1.10.0/polaris-spark-3.5_2.12-1.10.0.jar.sha512) | [1.12.0](https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.12.0/) |
| 3.5 | 2.13 | `org.apache.polaris:polaris-spark-3.5_2.13:1.10.0` | [jar](https://repo1.maven.org/maven2/org/apache/polaris/polaris-spark-3.5_2.13/1.10.0/polaris-spark-3.5_2.13-1.10.0.jar) | [.asc](https://repo1.maven.org/maven2/org/apache/polaris/polaris-spark-3.5_2.13/1.10.0/polaris-spark-3.5_2.13-1.10.0.jar.asc) | [.sha512](https://repo1.maven.org/maven2/org/apache/polaris/polaris-spark-3.5_2.13/1.10.0/polaris-spark-3.5_2.13-1.10.0.jar.sha512) | [1.12.0](https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.13/1.12.0/) |
| 4.0 | 2.13 | `org.apache.polaris:polaris-spark-4.0_2.13:1.10.0` | [jar](https://repo1.maven.org/maven2/org/apache/polaris/polaris-spark-4.0_2.13/1.10.0/polaris-spark-4.0_2.13-1.10.0.jar) | [.asc](https://repo1.maven.org/maven2/org/apache/polaris/polaris-spark-4.0_2.13/1.10.0/polaris-spark-4.0_2.13-1.10.0.jar.asc) | [.sha512](https://repo1.maven.org/maven2/org/apache/polaris/polaris-spark-4.0_2.13/1.10.0/polaris-spark-4.0_2.13-1.10.0.jar.sha512) | [1.12.0](https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.0_2.13/1.12.0/) |

The bundle JARs contain the Spark client and `iceberg-spark-runtime` 1.12.0:

| Artifact                                                                                                                                                                              | PGP Sig                                                                                                                            | SHA-512                                                                                                                                  |
|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------|
| [Spark 3.5 with Scala 2.12 Client Bundle Jar](https://repo1.maven.org/maven2/org/apache/polaris/polaris-spark-3.5_2.12/1.10.0/polaris-spark-3.5_2.12-1.10.0-bundle.jar)                 | [.asc](https://repo1.maven.org/maven2/org/apache/polaris/polaris-spark-3.5_2.12/1.10.0/polaris-spark-3.5_2.12-1.10.0-bundle.jar.asc) | [.sha512](https://repo1.maven.org/maven2/org/apache/polaris/polaris-spark-3.5_2.12/1.10.0/polaris-spark-3.5_2.12-1.10.0-bundle.jar.sha512) |
| [Spark 3.5 with Scala 2.13 Client Bundle Jar](https://repo1.maven.org/maven2/org/apache/polaris/polaris-spark-3.5_2.13/1.10.0/polaris-spark-3.5_2.13-1.10.0-bundle.jar)                 | [.asc](https://repo1.maven.org/maven2/org/apache/polaris/polaris-spark-3.5_2.13/1.10.0/polaris-spark-3.5_2.13-1.10.0-bundle.jar.asc) | [.sha512](https://repo1.maven.org/maven2/org/apache/polaris/polaris-spark-3.5_2.13/1.10.0/polaris-spark-3.5_2.13-1.10.0-bundle.jar.sha512) |
| [Spark 4.0 with Scala 2.13 Client Bundle Jar](https://repo1.maven.org/maven2/org/apache/polaris/polaris-spark-4.0_2.13/1.10.0/polaris-spark-4.0_2.13-1.10.0-bundle.jar)                 | [.asc](https://repo1.maven.org/maven2/org/apache/polaris/polaris-spark-4.0_2.13/1.10.0/polaris-spark-4.0_2.13-1.10.0-bundle.jar.asc) | [.sha512](https://repo1.maven.org/maven2/org/apache/polaris/polaris-spark-4.0_2.13/1.10.0/polaris-spark-4.0_2.13-1.10.0-bundle.jar.sha512) |

### Release Notes

### Highlights

- Spark bundle Maven publications now include signed CycloneDX SBOMs with classifier
  `bundle-sbom-cyclonedx`. Binary ZIP and TAR releases include signed `.cdx.json` sidecars;
  Spark SBOMs are also available with the release assets.
- External authentication now supports opaque (non-JWT) access tokens. Quarkus validates opaque
  tokens through the token introspection endpoint of the identity provider, and the default
  principal mapper now resolves `polaris.oidc.principal-mapper.*` claim paths against the
  introspection response. Roles are derived from the `scope` field of the introspection response.
- The authorizer can now be configured per realm, using the same pattern as the authenticator.
  Set `polaris.authorization.authorizer.type` as the default and override it for individual
  realms with `polaris.authorization.authorizer.<realm>.type`. A realm can also select a named
  authorizer configuration ("tenant") with `polaris.authorization.authorizer.<realm>.tenant-key`:
  OPA tenants are configured under `polaris.authorization.opa.<tenant-key>.*`, and Ranger tenants
  under `polaris.authorization.ranger.<tenant-key>.service-name`.

### Upgrade notes

- BigLake Iceberg REST catalogs using GCP authentication are now validated on creation and update,
  including catalogs created before this release. A non-empty effective warehouse is required:
  `connectionConfigInfo.remoteCatalogName` takes precedence when non-null; otherwise the catalog's
  `warehouse` property is used. A non-empty `header.x-goog-user-project` property is also required in
  the connection or catalog properties. Use a single spelling for that header across both maps.
  When Polaris-managed credential vending is enabled, GCS storage configuration and
  `default-base-location` are required. The optional
  `storageConfigInfo.gcsServiceAccount` selects service-account impersonation and must be non-empty
  when supplied; omit it to downscope ambient GCS credentials directly. Updates to existing catalogs
  that do not meet these requirements are rejected until the configuration is corrected.
- Before upgrading, check existing AWS catalogs for endpoint values that are not absolute http or https URIs. After upgrading, an invalid endpoint blocks updates to that catalog, even changes to unrelated properties, until it is corrected.
- With `ALLOW_SETTING_S3_ENDPOINTS` set to false, updates to catalogs that have S3 endpoint properties, disabled STS, or a SigV4 `stsEndpoint` are rejected, even when the update doesn't touch them. Remove storage endpoints and disabled STS with a catalog update before setting the flag to false. Connection configuration can only be set on create, so recreate catalogs that have a SigV4 `stsEndpoint`, or keep the flag set to true.
- Review catalogs that have tables with multiple Azure BLOB base locations (for data and/or
  metadata files) and make sure the `hierarchical` flag is `false` or unset in their storage
  configuration.
- When `RESOLVE_CREDENTIALS_BY_STORAGE_NAME` is enabled, the `storageName` of an Azure storage
  configuration is no longer ignored. An Azure catalog whose `storageName` has no matching
  `polaris.storage.azure.<storage>.*` properties now fails credential vending and storage access
  instead of using the default Azure credentials.
- The `polaris.behavior-changes` prefix is removed. Those flags now live under `polaris.features`
  (for example `polaris.features."VALIDATE_VIEW_LOCATION_OVERLAP"`). The old prefix was never
  applied by the configuration store.
- Catalog federation: `BIGQUERY` connection properties now follow the same allow-list as
  `HADOOP`, `HIVE`, and `ICEBERG_REST`. Only the documented BigQuery client keys
  (`gcp.bigquery.project-id`, `warehouse`, `gcp.bigquery.location`,
  `gcp.bigquery.list-all-tables`, and the `gcp.bigquery.impersonate.*` keys) are forwarded to
  the Iceberg client. Other keys, including `io-impl` and credential keys, are stored but ignored.
  Move `io-impl` into catalog-level `properties` if it was set on the connection.
- Scripts that ran `policies update` without `--policy-description` to clear a policy's description
  now need to pass `--policy-description ""`.
- The Python CLI's `polaris profiles delete` and `polaris profiles get` now exit with code 2 when
  the named profile does not exist, as `polaris profiles update` already did. Scripts that delete or
  read a profile that may not exist should check `polaris profiles list` first, or tolerate the
  failure.
- Cloudflare R2: a node without the `polaris-extensions-storage-cloudflare-r2` extension cannot
  vend credentials for an `R2_LOCAL_SIGNING` catalog, so create such catalogs only after every
  node runs a build that includes the extension. A node without the extension also fails to start
  when a `polaris.storage.cloudflare-r2.*` system property is set (`SRCFG00050`), so add those
  properties only to nodes that run such a build.
- `GET /v1/config` now returns `overrides.prefix` percent-encoded. Clients must use it in request
  paths as given, without encoding it again. Custom `CatalogPrefixParser` implementations must
  return the unencoded prefix from `catalogNameToPrefix`, since the server now encodes it.
- Callers that rotate their own credentials must use a token with
  `PRINCIPAL_ROLE:ALL`, or have the `PRINCIPAL_ROTATE_CREDENTIALS` privilege.
- Views intentionally behave differently from tables for compatibility: commits that leave the
  base location and `write.metadata.path` unchanged enforce allowed locations but skip
  structured-location and overlap checks. This includes the first commit that records a legacy
  view's locations and continues while both paths remain unchanged. New views and changes to either
  path are validated under all applicable configured location rules.
- The Ranger service definition adds `table-lineage-query`, `table-lineage-ingest`,
  `view-lineage-query`, and `view-lineage-ingest` access types. Existing Ranger deployments must
  re-register the updated service definition with Ranger Admin to use them.
- The default Iceberg metrics reporter is `no-op`
  (`polaris.iceberg-metrics.reporting.type=no-op`). Unchanged installs that
  never set `type` still discard reports. The logging reporter identifier
  is `log`; `default` remains an alias for `log`. `type=log` logs reports
  at INFO; no extra `quarkus.log.category` setting is required.
- Only set `polaris.persistence.preferred-index-write-version` to `2` when all Polaris nodes, and
  the version you may roll back to, can read version 2 indexes. Indexes written in version 2 keep
  using version 2, even after setting the option back to `1`.
- NoSQL persistence: the format of page tokens returned by list operations changed. Page tokens
  issued by an earlier version are rejected with 400 Bad Request, so clients must restart a listing
  that was in progress during the upgrade. During a rolling upgrade, nodes that have not been
  upgraded yet also reject page tokens issued by upgraded nodes.
- Custom `PrincipalMapper` and `PrincipalRolesMapper` implementations are now also invoked for
  identities authenticated with opaque tokens, whose principal is not a `JsonWebToken`. Such
  identities expose the token introspection response as a `TokenIntrospection` in the
  `introspection` identity attribute. Implementations that cast the principal to `JsonWebToken`
  must handle this case.
- Ranger properties set directly under `polaris.authorization.ranger.*` are now only recognized
  with the `authz.`, `plugin.` and `xasecure.` prefixes, which cover all the properties read by the
  embedded Ranger authorizer. Polaris fails to start if other properties are set directly under
  `polaris.authorization.ranger.*` (except `service-name` and tenant configurations). Such
  properties were previously forwarded to the embedded Ranger authorizer, but Ranger does not read
  them; remove them, or move them under `polaris.authorization.ranger.properties.*`.
- A principal rotating its own credentials must now authenticate with a token that Polaris issued
  for its current credentials. Other credentials are rejected with 403 Forbidden: tokens issued
  before the principal's credentials were reset, tokens issued by Polaris versions before 1.8.0,
  and credentials not issued by Polaris, such as tokens from an external identity provider with
  `polaris.authentication.credential-mode=internal` (the default), or from a custom token broker.
  To rotate, obtain a token with the principal's current client credentials, or ask an
  administrator to reset them.
- Cleanup tasks scheduled by a drop with purge before upgrading don't carry the catalog name, so
  their STS credentials use `unknown` as the catalog session tag and leave the catalog out of the
  role session name.
- Before upgrading, replace the server feature flag `ALLOW_EXTERNAL_TABLE_LOCATION` with
  `ALLOW_EXTERNAL_METADATA_FILE_LOCATION`. For existing catalogs, replace
  `polaris.config.allow.external.table.location` or legacy `allow.external.table.location`
  with `polaris.config.allow.external.metadata.file.location`, preserving its value.
  The removed properties no longer enable external metadata file locations.
- Iceberg REST `GET /v1/config` `defaults` no longer copy catalog entity properties. `prefix` and
  `namespace-separator` remain in `overrides`. Catalog entity FileIO keys such as `s3.endpoint` are
  no longer copied into `defaults`; clients still receive storage endpoints from credential
  vending (storage configuration). `table-default.*` stays off this endpoint; Polaris still
  applies those defaults when a table is created.
- Custom implementations of `PolarisMetaStoreManager` must remove the `reset` parameter from their
  `rotatePrincipalSecrets` method. A rotation must still discard the previous secret, and clear the
  marker, when the principal is marked as requiring a credential rotation.
- Tokens issued by Polaris now carry a `polaris-realm` claim. Tokens issued by earlier versions do
  not, so they are not bound to a realm: they remain valid as bearer tokens until they expire, but
  can no longer be used for token exchange; clients must request a new token using their client
  credentials. During a rolling upgrade, nodes that have not been upgraded yet do not check the
  claim either. Realm binding is therefore only fully effective once all nodes have been upgraded
  and tokens issued by earlier versions have expired (after `max-token-generation`, one hour by
  default). Deployments that cannot wait can configure a distinct token signing key for each realm,
  which invalidates tokens issued with the previous key.
- In `polaris-api-management-model`, `UpdateCatalogRequest.getProperties()` now returns `null`
  instead of an empty map when the request omits `properties`. Custom event listeners see the same
  `null` in the request they get through `EventAttributes.UPDATE_CATALOG_REQUEST`.
- In `polaris-api-management-model`, `getProperties()` of `UpdatePrincipalRequest`,
  `UpdatePrincipalRoleRequest` and `UpdateCatalogRoleRequest` now returns `null` instead of an empty
  map when the request has `"properties": null`. Custom event listeners see the same `null` in the
  requests they get through `EventAttributes.UPDATE_PRINCIPAL_REQUEST`,
  `UPDATE_PRINCIPAL_ROLE_REQUEST` and `UPDATE_CATALOG_ROLE_REQUEST`.

### Breaking changes

- When table location overlap is disallowed, creating a Generic Table at an explicit location
  overlapping an existing table or namespace in the check's scope is rejected. With
  `OPTIMIZED_SIBLING_CHECK`, overlap validation can walk the catalog's namespaces to check
  unindexed Generic Table locations. This can add metastore reads to table, view, and namespace
  operations.
- When external principals are enabled, `PolarisAuthorizer` implementations must not call
  `PolarisResolutionManifest.resolveAll()`, nor resolve the caller principal or its roles in any
  other way: external principals have no entity in the Polaris metastore, and such resolution now
  fails with an HTTP 500 error. Implementations should call `AuthorizationState.resolve()` and only 
  select the securables that are actually needed for authorization.
- Catalog create and update now reject AWS endpoints that are not absolute http or https URIs with a host. Existing catalogs with such an endpoint reject every update, including property-only changes, until the endpoint is corrected.
- `ALLOW_SETTING_S3_ENDPOINTS` is now checked on every catalog create and update, for the S3 endpoint properties of storage configurations, disabled STS (`stsUnavailable`), and the SigV4 connection `stsEndpoint`. Previously, storage endpoints and `stsUnavailable` were checked only when an update included `storageConfigInfo`, and the SigV4 `stsEndpoint` only on create.
- A table using Azure BLOB endpoints in its storage locations in a `hierarchical` catalog is allowed
  at most one base location. This is required for issuing directory-scoped SAS tokens.
- Removed the `--principal-role` option from `polaris catalogs list`. The option was
  previously ignored and did not filter catalogs. The management service does not
  provide an API endpoint for this filtering. Use `polaris catalogs list` to list all catalogs.
- `GET /v1/config` now returns `overrides.prefix` percent-encoded. Clients that encode the prefix
  themselves, and custom `CatalogPrefixParser` implementations that return an encoded prefix, now
  produce a double-encoded prefix for catalog names with reserved characters.
- Rotating a principal's own credentials now requires `PRINCIPAL_ROLE:ALL` on
  the calling token.
- With `ALLOW_UNSTRUCTURED_TABLE_LOCATION=false` (default), creating a view or changing its
  location or `write.metadata.path` now rejects metadata paths outside the view's own location with
  403 Forbidden. Enable `ALLOW_UNSTRUCTURED_TABLE_LOCATION` to allow such paths within the catalog's
  allowed locations. Existing views can still commit updates that leave both paths unchanged;
  allowed-location restrictions continue to apply.
- Renaming a view now checks its `write.metadata.path` against siblings in the destination
  namespace. A rename that previously succeeded is rejected if the metadata path overlaps a
  destination sibling.
- Servers that only raised a metrics logger category and never set
  `polaris.iceberg-metrics.reporting.type` no longer log Iceberg metrics
  reports. Set `polaris.iceberg-metrics.reporting.type=log` (or `default`)
  to keep logging.
- The `PolarisAuthorizerFactory.create(RealmConfig)` method has been replaced with
  `create(@Nullable String)`, which receives the realm's authorizer tenant key (`null` when the
  realm uses the default authorizer configuration). Custom authorizer factories must implement the
  new method; those that need the `RealmConfig` can obtain it via CDI, as a request-scoped bean.
- Removed `ALLOW_EXTERNAL_TABLE_LOCATION`, deprecated in 1.7.0. Use
  `ALLOW_EXTERNAL_METADATA_FILE_LOCATION` instead.
- Iceberg REST `GET /v1/config` no longer copies the catalog entity public property map into
  `defaults`. Clients that previously received `default-base-location`, `polaris.config.*`,
  `table-default.*`, leftover custom keys, catalog-level FileIO settings, or Iceberg REST keys
  stored on the catalog (`rest-page-size`, `rest-metrics-reporting-enabled`) from this endpoint
  will no longer see them there. Pagination stays on `LIST_PAGINATION_ENABLED` and
  `LIST_PAGINATION_MAX_PAGE_SIZE`. Other catalog properties remain on Management `GET` catalog.
- The `reset` parameter of `PolarisMetaStoreManager.rotatePrincipalSecrets`, declared in
  `PolarisSecretsManager`, is removed. Polaris always set it to `false`; credential resets go
  through `resetPrincipalSecrets` instead.


### New Features

- Ranger: dedicated `catalog-config-read` access type for Iceberg REST `GET /v1/config`
  (`GET_CATALOG_CONFIG`). Existing catalog-level `catalog-properties-read` (and stronger catalog
  access types) imply `catalog-config-read`. Operators must re-import
  `polaris-ranger-servicedef.json`.
- The `endpoint`, `endpointInternal` and `stsEndpoint` of AWS storage configurations, and the SigV4 connection `stsEndpoint`, must now be absolute http or https URIs with a host. This is checked on catalog create and update. Plain http endpoints log a warning on every validation.
- Added storage-scoped Azure credentials. With `RESOLVE_CREDENTIALS_BY_STORAGE_NAME` enabled, an Azure
  storage configuration's `storageName` selects the service principal set by
  `polaris.storage.azure.<storage>.tenant-id`, `client-id` and `client-secret`. The storage
  configuration's `tenantId` must match the configured tenant.
- Added `polaris.storage.azure.tenant-id`, `client-id` and `client-secret` to set the Azure service
  principal used when no `storageName` selects a named one, like `polaris.storage.aws.access-key` and
  `secret-key` for AWS. When unset, the `DefaultAzureCredential` chain is used as before.
- Added a `policy` subcommand to `polaris privileges`, so policy privileges such as `POLICY_ATTACH` can be granted to and revoked from a catalog role from the CLI.
- Cloudflare R2 credential vending. The new extension module
  `polaris-extensions-storage-cloudflare-r2` provides the `R2_LOCAL_SIGNING` credential vending
  mechanism for S3-compatible storage that uses an R2 endpoint. The server signs temporary R2
  credentials locally from a parent token in its configuration, scoped to the table's location. Set
  the default parent token with `polaris.storage.cloudflare-r2.access-key` and `.secret-key`, and
  named tokens with `polaris.storage.cloudflare-r2.<storage>.access-key` and `.secret-key`. Named
  tokens apply only when `RESOLVE_CREDENTIALS_BY_STORAGE_NAME` is true. A realm opts in by adding
  `R2_LOCAL_SIGNING` to `SUPPORTED_S3_CREDENTIAL_VENDING_MECHANISMS`, whose default stays `[STS]`.
  The parent tokens are server-wide: every realm that opts in can use them. Anyone with
  `CATALOG_CREATE` or `CATALOG_WRITE_PROPERTIES` can point a catalog at any bucket its parent token
  reaches. When named tokens apply, they can also set the catalog's `storageName` to pick any named
  token. Scope every parent token, default and named, to only the buckets its catalogs need. The
  server bundle includes the module.
- GCS vended credentials can now work on buckets with Hierarchical Namespace (HNS). The new
  realm-level feature flag `GCS_HNS_PARENT_FOLDER_CREATION_ENABLED` (off by default) enables HNS
  support: the write rule also covers the `folders/<path>/` prefix of each write location, and
  Polaris creates the missing parent folders of write locations before vending, within a 10 second
  total limit. With the flag off, vended credentials are unchanged and writes that create folders
  on HNS buckets fail. See the GCS configuration page for permissions.
- Helm chart: added `storage.secret.azureTenantId`, `azureClientId` and `azureClientSecret`, which load
  `polaris.storage.azure.tenant-id`, `client-id` and `client-secret` from the `Secret` named by
  `storage.secret.name`.
- New `TABLE_READ_LINEAGE`, `TABLE_INGEST_LINEAGE`, `VIEW_READ_LINEAGE`, and `VIEW_INGEST_LINEAGE`
  privileges control access to lineage for tables and views. They can be granted to catalog roles
  at catalog and namespace scope, and on an individual table or view. Table and view lineage
  privileges never confer each other.
- Added the Apache Cassandra backend (beta) for the NoSQL metastore, available in the Polaris
  server and the Admin Tool with `polaris.persistence.type=nosql` and
  `polaris.persistence.nosql.backend=Cassandra`. It requires Apache Cassandra 5.0 or later, and the
  configured keyspace must be created before bootstrapping. Cassandra 4.x can be used by creating
  the tables manually. Connections support username/password authentication and TLS or mTLS via
  the Quarkus TLS Registry.
- NoSQL persistence can read and write a new index format, version 2, which is designed to reduce
  the cost of reading few entries from large indexes and of updating them. The version used for new
  and rewritten indexes is configured with `polaris.persistence.preferred-index-write-version` and
  defaults to `1`. The "NoSQL index formats" page of the documentation describes the format
  versions.
- OAuth 2.0 Protected Resource Metadata (RFC 9728): when
  `quarkus.oidc.resource-metadata.enabled=true`, Polaris serves
  `/.well-known/oauth-protected-resource`, advertising the authorization server for the
  `/api` resource (the shared parent of `/api/catalog` and `/api/management`). This is
  server-side metadata only -- it benefits clients that already support RFC 9728 discovery;
  it does not change behavior for clients that don't.
- OPA: operators can set static key/value properties with
  `polaris.authorization.opa.context-properties.*`. Polaris sends them to OPA under
  `input.context.properties`, so a policy shared by several Polaris deployments can tell them
  apart.
- Added optional `stsEndpoint` field to `SigV4AuthenticationParameters` for catalog federation. When set, Polaris calls AWS STS AssumeRole for the connection against this endpoint instead of the SDK default. The endpoint must be an absolute http or https URI, and plain http endpoints log a warning. This is allowed by default; operators can set `ALLOW_SETTING_S3_ENDPOINTS` to `false` to block it.
- SigV4 catalog federation can now sign with static keys from a named server-side AWS credential,
  referenced by `storageName` in `SigV4AuthenticationParameters`. When `roleArn` is also set, those
  keys call STS AssumeRole. Otherwise they sign directly, which covers Iceberg REST catalogs that
  have no IAM role, and AWS services such as Glue when the operator prefers named keys. Operators
  configure the keys under `polaris.storage.aws.<storage-name>.access-key` / `.secret-key` and
  enable `RESOLVE_CREDENTIALS_BY_STORAGE_NAME`. At least one of `roleArn` or `storageName` must be
  set. `roleSessionName` / `externalId` / `sessionPolicy` require `roleArn`.
- Added a Table Metrics Reports REST API (beta) for querying persisted Iceberg scan and commit metrics reports. The OpenAPI spec and query SPI ship in the `polaris-extensions-metrics-reports*` extension modules; the HTTP endpoint returns an empty result (HTTP 200) unless a durable query backend (e.g. the JDBC extension) is installed. Report payloads are reconstructed from the persisted metrics records and contain only the persisted fields, not the complete original Iceberg report. Reads are gated by the new `TABLE_READ_METRICS` privilege.

### Changes

- NoSQL: `fair-retries` does not apply to locally synchronized commits, which use FIFO admission;
  conflict retry backoff still applies.
- For Azure storage configurations with `hierarchical` set to true, credential vending now
  generates a directory-scoped SAS token for locations that use the BLOB endpoint
  (`blob.core.windows.net`), as it already did for the ADLS endpoint. Previously, a container-level
  SAS token was issued for BLOB locations.
- The credential refresh endpoint (`*.refresh-credentials-endpoint` in the `config` of a
  `LoadTableResult`) is now included only when credentials were actually vended for the request.
  Storage configurations that return no credentials no longer advertise the endpoint.
- Creating, registering and committing to tables now validates each directory that holds manifest
  lists, statistics files and partition statistics files once, instead of validating every such
  file, so the cost of location validation no longer grows with a table's snapshot history. When
  one of these references is rejected, the `Invalid locations` error now names its directory rather
  than the file.
- The binary distribution now includes the `server/config/application.properties` and
  `admin/config/application.properties` configuration files, with a selection of commonly changed
  properties, all commented out. The default configuration of the server and of the admin tool is
  unchanged.
- GCS service account impersonation now uses `STORAGE_CREDENTIAL_DURATION_SECONDS`, the same
  realm setting that S3 and Azure use. Set it below 3600 to request a shorter GCS source token.
  At 3600 or above, Polaris continues to request one hour from Google IAM.
- The Management API request wrappers `CreatePrincipalRequest`, `CreatePrincipalRoleRequest`,
  `CreateCatalogRoleRequest`, `GrantPrincipalRoleRequest`, `GrantCatalogRoleRequest`,
  `AddGrantRequest` and `RevokeGrantRequest` now declare their wrapped field (`principal`,
  `principalRole`, `catalogRole` or `grant`) as `required` in the OpenAPI specification. Clients
  generated from the specification, including the Polaris Python SDK, now type that field as
  required instead of optional. Requests that already send the field are unaffected.
- The NoSQL DynamoDB backend now uses strongly consistent reads, which consume about twice
  the read capacity of eventually consistent reads. Deployments using provisioned capacity
  may need to adjust it.
- The OPA authorizer is now a supported feature, no longer in preview. Polaris no longer reports a
  readiness warning when `polaris.authorization.type` is set to `opa`.
- `BasePolarisSparkCatalog` and `PolarisSparkCatalog` now implement `java.io.Closeable`, closing the underlying `PolarisRESTCatalog` (and the Iceberg `SparkCatalog` if it is `Closeable`) when `close()` is called ([#6281](https://github.com/apache/polaris/issues/6281)).
- The Polaris Spark client bundle no longer ships the `org.apache.polaris.core.*` classes, because
  the Spark plugin no longer depends on `polaris-core`. Applications that relied on these classes
  being available on the classpath through the Spark client bundle must add `polaris-core`
  explicitly.
- The Polaris Spark client now authenticates generic-table requests through the Iceberg
  `AuthManager` selected by `rest.auth.type`, instead of always reusing the Iceberg catalog's
  OAuth2 session. When `credential` is configured, the Iceberg catalog and the generic-table client
  each perform their own token exchange, so Polaris sees two token requests per catalog
  initialization.

### Deprecations

- The `polaris.authorization.type` configuration property is deprecated in favor of
  `polaris.authorization.authorizer.type`. The legacy property is still honored when the new one is
  not set.
- Ranger properties set directly under `polaris.authorization.ranger.authz.*`,
  `polaris.authorization.ranger.plugin.*` and `polaris.authorization.ranger.xasecure.*` (e.g.
  `polaris.authorization.ranger.authz.default.policy.rest.url`) are deprecated in favor of
  `polaris.authorization.ranger.properties.*`. The legacy properties are still honored; when a
  property is set both ways, the new one takes precedence. Polaris logs a warning at startup when
  legacy properties are used.
- `userArn` in `AwsStorageConfigInfo` (management API) and `user_arn` in the CLI setup
  configuration are documented as deprecated and informational only. Polaris does not use them to
  assume roles or to vend credentials, so no client or server behavior changes.

### Fixes

- Python CLI: `polaris policies create` now reports a clear `Missing required argument:
  --policy-type` error when the policy type is omitted, instead of failing with a pydantic
  validation error.
- `commitTransaction` now returns `400 Bad Request` instead of an internal error when it cannot
  validate a table's locations: an update changing `write.data.path` or `write.metadata.path`, or
  any commit on a table whose entity does not record its location, which is the case until the table
  is next committed by Polaris 1.3.0 or later. It is allowed when `ALLOW_TABLE_LOCATION_OVERLAP` is
  enabled; `ALLOW_NAMESPACE_LOCATION_OVERLAP` no longer applies and still governs namespaces.
- Asynchronous cleanup tasks now run all of their retry attempts. Only the first attempt was
  executed, so a transient failure left table, view, manifest and metadata files undeleted after a
  drop with purge, without reporting an error.
- AWS credentials vended for write access now also allow `s3:AbortMultipartUpload` on the same
  locations as `s3:PutObject`, so clients can cancel failed multipart uploads. The vended policy is
  intersected with the catalog's IAM role, so the role must grant `s3:AbortMultipartUpload` as well
  for the change to take effect; roles that do not grant it keep working as before.
- Batch file cleanup now retries storage deletion failures reported by `FileIO`. Tasks that
  exhaust their retries remain persisted for inspection and recovery using custom admin tools;
  Polaris does not automatically replay them. Persistent storage errors such as denied deletes
  can therefore cause failed tasks to accumulate. Iceberg 1.12.0's Azure `ADLSFileIO` still logs
  and suppresses deletion exceptions ([#5482](https://github.com/apache/polaris/issues/5482)),
  and its `GCSFileIO` bulk deletion ignores per-object failure results.
- `bootstrap --credentials-file` no longer reports success for a file that names no realms. Such
  a file bootstrapped nothing and still exited 0; the command now names the file and exits with
  an error.
- `polaris catalog-roles summarize` no longer fails for a role that holds a catalog, table or
  view grant. It read fields that those grant types do not declare, so the command printed part
  of the summary and then exited with an error. Grants on a policy or a semantic model now name
  the object they apply to as well, instead of showing the privilege alone.
- The Python CLI's `policies update` now keeps the policy's description when
  `--policy-description` is not given. Before, it sent no description, which cleared the existing
  one.
- Fixed `polaris principals create` incorrectly using the global `--client-id`
  authentication option as the new principal's client ID. The value was sent
  in the create request but ignored by the server. Supplying a different value
  could also cause authentication to fail before the request was sent. The
  global `--client-id` option is now used only for authentication, and the
  server generates the new principal's client ID.
- Fixed argument validation for `polaris privileges table grant|revoke` and `polaris privileges view grant|revoke`.
  The commands now report a validation error when `--table` or `--view` is missing, instead of failing with an
  unexpected error and exit code 1.
- The Python CLI's `polaris profiles delete` and `polaris profiles get` now fail when the named
  profile does not exist. For a profile that was already gone, or whose name was misspelled,
  `delete` reported `deleted successfully` and `get` printed `not found`, and both exited 0.
- The Python CLI's `profiles` subcommands now act on the profile named by the positional argument
  rather than the one given to the global `--profile` option. `polaris profiles delete prod
  --profile dev` deleted `dev` and exited 0, and `profiles get` printed another profile's stored
  settings, because the target depended on which of the two was written last.
- `AfterUpdateTable` events emitted for a `commitTransaction` request now carry the metadata of the
  table named in each change. Previously the metadata was matched to changes by position, so a
  transaction that updated the same table more than once attached another table's metadata (or
  `null`) to the later events. When the same table is updated more than once in one request, every
  event for that table carries the final merged metadata (the state that actually committed), not a
  snapshot after each individual change.
- Dell ECS credential vending now uses `arn:aws:s3:::` for S3 session policy resources while
  preserving the ECS role URN in STS AssumeRole requests.
- Federated catalog list endpoints now return 400 for invalid `pageToken` or `pageSize` instead of a 500 or an endless page loop.
- View endpoints on a federated catalog whose remote catalog does not support views now return
  HTTP 400 instead of HTTP 500. `createView`, `registerView`, `loadView`, `replaceView`,
  `dropView`, `viewExists` and `renameView` dereferenced a view catalog that is null for such a
  catalog, while `listViews` already returned HTTP 400.
- GCS credential vending for a bucket-root location (e.g. `gs://bucket`) now authorizes objects in
  the bucket again. The generated access-boundary condition used an empty-path prefix of `/`,
  producing `.../objects//`, which no object name can start with, so every read, write and list was
  denied.
- `uri` is now ignored for `HADOOP` connection configurations and is no longer validated. The
  Hadoop catalog is initialized from `warehouse` and never uses `uri`. Previously, values such as
  `hdfs://namenode:8020/warehouse` or `s3://bucket/warehouse` were rejected with
  `400 Invalid remote URI`, and omitting the field failed with `500 Internal Server Error`. A
  `HADOOP` catalog created without `uri` cannot be loaded by an older Polaris version, which matters
  only when downgrading.
- A missing `uri` on an `ICEBERG_REST` or `HIVE` connection now returns `400 Bad Request` with the
  message `uri is required for <TYPE> connections` instead of `500 Internal Server Error`.
- Creating an external catalog with a `HADOOP`, `HIVE` or `BIGQUERY` connection and an
  authentication type other than `IMPLICIT` now returns `400 Bad Request` when the federation
  extension for that connection type is installed (Hive and BigQuery Metastore federation are
  opt-in). These connection types only support `IMPLICIT` authentication; previously such a
  catalog was created, its secret was stored, and every later request against it failed with
  `500 Internal Server Error`. A catalog that was created with such a combination before this
  change cannot serve any request and is now also rejected when updated; drop and recreate it
  with `IMPLICIT` authentication.
- JDBC persistence now runs a database operation at least once when
  `polaris.persistence.relational.jdbc.max-retries` is set to `0`.
- Read-only AWS credentials vended without explicit KMS keys now use the catalog role's partition
  in the wildcard KMS resource ARN (`arn:aws-cn:kms:...` / `arn:aws-us-gov:kms:...`), so SSE-KMS
  decrypt works in China and GovCloud. Commercial `aws` is unchanged.
- A Management API request to one of the endpoints above whose wrapped field is an explicit `null`
  now returns `400 Bad Request` instead of `500 Internal Server Error`.
- Requests naming a catalog or a namespace that does not exist now report `404 Not Found` instead
  of failing with an internal error. Listing the applicable policies of a missing catalog, and
  registering a table with `overwrite` into a missing namespace, returned HTTP 500.
- Removing a namespace's `location` property is now rejected with `400 Bad Request` when it would
  move the namespace. A namespace stored at a custom location fell back to its name-derived
  location and moved unchecked, including when `ALLOW_NAMESPACE_CUSTOM_LOCATION` is off and the
  stored location predates it. To move a namespace to its name-derived location, set `location` to
  that value first; removing the property from a namespace already there is unchanged.
- NoSQL index stripe staging keys are injective: `IndexKey.toSafeString` now escapes `x` (the
  hex-escape prefix), so keys such as `"a b"` and `"ax20b"` no longer share a persist name.
  Previously two stripes in one commit could replace each other and the committed index would
  reference a stripe that was never written.
- NoSQL maintenance now retains every catalog object that a retained commit of the catalogs history
  references. Previously, it only retained the newest object of each catalog, so with a
  `catalogs-history-retain` rule that keeps older commits, those commits could reference catalog
  objects that maintenance had purged.
- The OPA authorizer's configured HTTP timeout now also applies to establishing the connection and
  to leasing a pooled connection, not only to reading the response. Each phase is bounded by the
  timeout independently. Previously connecting to an unreachable OPA server or leasing a connection
  from an exhausted pool could block for Apache HttpClient's multi-minute defaults instead of the
  configured value.
- The production readiness check for `OPTIMIZED_SIBLING_CHECK` now evaluates each realm with its
  effective settings: a realm override where present, the default otherwise. Previously it looked
  at the override map alone, so a realm that enabled the check and inherited
  `ALLOW_OPTIMIZED_SIBLING_CHECK` from the defaults was refused at startup, while a realm that
  inherited the enabled check but overrode the acknowledgement to `false` was not reported.
- The cleanup tasks scheduled by a drop with purge now vend STS credentials with the dropped table's
  or view's catalog, namespace and table in the session tags and role session name
  (`SESSION_TAGS_IN_SUBSCOPED_CREDENTIAL`, `SESSION_NAME_FIELDS_IN_SUBSCOPED_CREDENTIAL`).
  Previously the task's name was used as the catalog and table, and the namespace was missing.
- Registering an Iceberg table with `overwrite=true` now preserves its idempotency keys when
  the table UUID is unchanged. Within-TTL create and update retries continue to replay success,
  preventing an older update from overwriting newer table properties. Replacements with a
  different UUID do not inherit the previous table's keys.
- The view update endpoint now honours `ALLOW_SPECIFYING_FILE_IO_IMPL`. `replaceView` accepted an
  `io-impl` property that `createView`, `createTable`, `updateTable` and `commitTransaction` all
  reject while the configuration is disabled, so the property could still be set on a view by
  creating it without one and adding it on a later replace.
- A request body that cannot be read now gets a `400 Bad Request` whose Iceberg error envelope
  says what is wrong, on both the management and the Iceberg REST API. A body missing a required
  property or carrying a value of the wrong type previously returned `400` with an empty body, and
  malformed JSON returned the generic message `HTTP 400 Bad Request`; they now return messages such
  as `Invalid value: missing required property 'currentEntityVersion'`,
  `Invalid value: unknown type id 'NOPE' for property 'storageConfigInfo'` and
  `Invalid JSON: Unexpected end-of-input ...`. The messages name the property and the problem
  without exposing internal type names.
- Failed table commits with `ICEBERG_ROLLBACK_COMPACTION_ON_CONFLICTS` enabled now return HTTP 409
  when the table has no current snapshot, or when a branch is created or removed concurrently.
- S3 credentials vended for a bucket-root location now permit listing the bucket. The generated
  `s3:prefix` condition was `/*`, which no object key matches, so every `ListBucket` was denied
  while reads and writes on the same grant succeeded.
- Semantic-model create and update now reject document bodies with extra content after the first
  JSON object.
- Loading a table with `snapshots=refs` no longer fails with HTTP 400 (`Cannot set metadata location
  with changes to table metadata`) when a snapshot outside the table's refs has statistics or
  partition statistics files, which Trino writes on every insert by default.
- The Spark plugin catalog now implements Spark's `FunctionCatalog`, so Iceberg HASH write
  clustering can resolve `bucket`, `days`, and `truncate` partition transforms. Time travel
  (`VERSION AS OF` / `TIMESTAMP AS OF`) and CTAS/RTAS schema nullability
  (`use-nullable-query-schema`) are forwarded to Iceberg's Spark catalog. `REFRESH TABLE` on a
  Paimon table invalidates Paimon's catalog cache, and `DROP TABLE` can remove a leftover Polaris
  registration when the physical Paimon table is already gone.
- Table properties set with `TBLPROPERTIES` when creating a Delta table through the Polaris Spark
  client are now persisted in Polaris and returned when the table is loaded. Previously they were
  dropped.
- The Spark plugin's generic-table REST client now sends `header.*` catalog properties on every
  request, matching Iceberg's REST catalog. Iceberg tables already sent those headers; Delta, Hudi,
  and Paimon registration calls did not, so `header.Polaris-Realm` could route generic-table
  traffic to the default realm.
- A retried table purge task no longer fails permanently when a snapshot's manifest list was
  already deleted by the cleanup tasks of an earlier attempt. Previously, the table's current
  metadata file was left behind in that case.
- Location overlap checks for new tables are no longer skipped when `VALIDATE_VIEW_LOCATION_OVERLAP`
  is false. That flag now only controls the checks for views, as documented. Creating, staging or
  registering a table at a location that overlaps another table or namespace is rejected unless
  `ALLOW_TABLE_LOCATION_OVERLAP` is enabled.
- Table and view metadata updates now reconcile unknown persistence outcomes by reading back the
  metadata location and notification timestamp. Confirmed updates return success; unconfirmed
  updates retain their metadata files and report an unknown outcome.
- Tokens issued by Polaris are now bound to the realm they were issued for, and are rejected when
  presented to a different realm.
- Updating a catalog without `properties`, for example to change only its `storageConfigInfo`, no
  longer removes all of its properties except `default-base-location`. A `properties` map in the
  request still replaces the catalog's properties, and an empty map still clears them.
- Updating a principal, principal role or catalog role with `"properties": null` no longer removes
  all of its properties, and the properties are kept. `properties` is still required in these
  requests. A map replaces the properties, and an empty map clears them.
