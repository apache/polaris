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

# Apache Polaris Changelog

This changelog is used to give users and contributors condensed information about the contents of Polaris releases. 
Entries are grouped in sections like _Highlights_ or _Upgrade notes_, the provided sections can be adjusted
as necessary. Empty sections will not end up in the release notes. Contributors are encouraged to incorporate
CHANGELOG updates into their PRs when appropriate. Reviewers should be mindful of the impact of PRs and
request adding CHANGELOG notes for breaking (!) changes and possibly other sections as appropriate.
Do not add new entries to this file directly: add a changelog fragment under `changelog.d/` instead,
see [changelog.d/README.md](changelog.d/README.md). Fragments are merged into this file when a release is cut.

## [Unreleased]

### Highlights

### Upgrade notes

### Breaking changes

### New Features

### Changes

### Deprecations

### Fixes

### Commits

## [1.10.0]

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

## [1.9.0]

### Highlights

- Table and view commits no longer delete newly written metadata when the metastore write outcome
  is unknown (e.g. a dropped connection during `commit()`); they still clean up on known failures.
  JDBC reports that unknown outcome as `PersistenceCommitStateUnknownException` (HTTP 500). A
  connection failure before `commit()` is a plain failure and the new metadata file is kept.
- Polaris now fully supports "external" principals, that is, principals that are not backed by an 
  entity in Polaris metastore. By enabling external principals, either globally or per-realm,
  Polaris now skips the principal entity metastore lookup. This means that synchronizing principals 
  between an external IDP and Polaris is not necessary anymore. To enable external principals, 
  set the `polaris.authentication.credential-mode` option to `external`. Note: external principals
  are not compatible with internal authentication and internal authorization; you must configure an
  external IDP and an external PDP, such as OPA or Ranger.
- S3 storage configurations gain an optional string field, `credentialVendingMechanism`. A catalog
  that leaves it empty uses the server's default mechanism, STS AssumeRole, and management API
  responses omit the field for it; `STS` selects the same mechanism explicitly and is the only value
  this release supports. Mechanisms are CDI beans discovered by their `@Identifier` at startup,
  and each one can validate the catalogs that select it at create and update. A realm lists the
  explicit mechanisms it accepts in the new `SUPPORTED_S3_CREDENTIAL_VENDING_MECHANISMS` feature
  (default `[STS]`), enforced at catalog create and update and when the server builds the storage
  integration that vends credentials for a catalog. A catalog that names a mechanism this server
  does not provide is refused at create and update, and whenever a credential is vended for it,
  with "S3 credential vending mechanism `<id>` is not available in this server".

### Upgrade notes

- `SUPPORTED_S3_CREDENTIAL_VENDING_MECHANISMS` lists the explicit mechanisms a realm accepts; an empty
  `credentialVendingMechanism` is always allowed. Startup reports a listed mechanism with no
  installed bean as a non-severe readiness warning. Startup fails (a severe readiness issue) when no
  `STS` mechanism is installed, because every catalog with an empty field depends on it.
- Rolling upgrades: a node still running an earlier release does not know `credentialVendingMechanism`.
  It ignores the field in a stored configuration and vends through STS, and it drops the field from
  the catalog create and update requests it serves. Keep S3 storage configurations unchanged during
  the upgrade.
- Polaris-managed AWS SDK clients now use Apache HttpClient 5, which disables HTTP
  `Expect: 100-continue` by default. Set `polaris.storage.expect-continue-enabled=true`
  to preserve the previous behavior. Iceberg S3 clients continue to use Apache HttpClient 4
  and retain their existing default.
- The `apache-polaris` Python package no longer depends on `boto3`, which it never used. Environments
  that relied on it being installed transitively must now install `boto3` explicitly.
- Relational JDBC: The per-schema-version runtime fallback has been removed. The migration to schema
  v6 is now **required** before starting this version of Polaris. The first request to any realm
  whose recorded schema version does not match what the binary expects will fail fast with a clear
  error message. See the [Relational JDBC metastore documentation] for the full upgrade path.
- New privilege `CATALOG_READ_CONFIG` (authorizable operation `GET_CATALOG_CONFIG`) is available for
  the Iceberg REST `GET /v1/config` endpoint. The endpoint hard-gate is **off by default** behind
  `polaris.features."ENFORCE_CATALOG_CONFIG_AUTHORIZATION"`, so upgrades do not 403 bootstrap. When
  enabled, callers need `CATALOG_READ_CONFIG` (or a catalog-level content privilege that subsumes
  it). A 200 still returns catalog properties (`defaults`) as today. Before enabling: grant
  `CATALOG_READ_CONFIG` and update Ranger/OPA policies for `GET_CATALOG_CONFIG`. Ranger currently
  maps that operation to the existing `catalog-properties-read` access type — do not enable the flag
  for Ranger until a dedicated `catalog-config-read` access type exists (or accept that coarse
  mapping). A production-readiness warning is emitted while the flag remains false. The default will
  not flip until client-facing catalog configuration is defined. Table- or namespace-scoped grants
  alone do not satisfy the catalog-path check used for `CATALOG_READ_CONFIG` once enforcement is on.
- Tables last committed by a Polaris version older than 1.3.0 have all their locations validated on
  their next commit. That commit fails if the locations do not satisfy the current location rules,
  for example the catalog's allowed locations.
- Loading a table whose metadata location or `write.data.path` / `write.metadata.path` differs from
  the values recorded in Polaris now fails with a `ForbiddenException`, without any commit being
  attempted. Tables last committed before 1.3.0 have no recorded values and are not affected until
  their next commit.
- Purging a table, and deleting metadata files after a commit
  (`write.metadata.delete-after-commit.enabled`), no longer delete files located outside the
  table's location. Such files are left in place and a warning is logged.
- Purging a table now fails with a 400 error if the table entity has no recorded location, and with
  a 403 error if the locations in the table metadata don't match the ones recorded on the entity.
  For tables created before 1.3.0, custom `write.data.path` and `write.metadata.path` locations are
  taken from the table metadata, since they were not recorded on the entity. Purge tasks that were
  queued by an older version only carry the table's base location: files under a custom
  `write.data.path` or `write.metadata.path` outside of it are not deleted by those tasks.

### Breaking changes

- Custom Ranger authorizer integrations: the principal attributes copied onto `RangerUserInfo`
  are now prefixed keys (for example `polaris.system.client_id`) instead of the bare internal
  names (for example `client_id`). Apache Ranger 2.9.0's embedded plugin does not evaluate these
  attributes, so built-in behavior is unchanged, but any custom code reading `RangerUserInfo`
  attributes must use the new keys.
- Creating a Generic Table with an explicit, non-empty `base-location` now validates that
  location against the catalog's allowed locations and, unless `ALLOW_UNSTRUCTURED_TABLE_LOCATION`
  is enabled, the parent namespace location. Requests that previously stored disallowed locations
  are now rejected. Omitting the location or sending an empty string retains its previous behavior.
- `LIST_PAGINATION_ENABLED` now defaults to true. List APIs honor pagination parameters and reject
  invalid values. Clients must follow next-page-token to retrieve all results when requesting a page
  size or supplying a page token. A request that supplies neither still returns all results, unless
  a positive `LIST_PAGINATION_MAX_PAGE_SIZE` is configured and the result does not fit, in which
  case it is rejected rather than truncated. To keep the previous behavior, set
  `LIST_PAGINATION_ENABLED=false` or the catalog property `polaris.config.list-pagination-enabled=false`.
- The `PolarisPrincipal` interface has evolved. The `getAttributes()` method now returns 
  `org.apache.polaris.core.collection.ImmutableAttributeMap`. The attribute keys were moved to a
  new `org.apache.polaris.core.auth.PolarisPrincipalAttributes` class.
- Relational JDBC: Per-version schema scripts (`schema-v1.sql` through `schema-v5.sql`) have been
  replaced by a single `schema.sql` that is safe to run on every startup. Per-version runtime
  compatibility fallbacks and the `SCHEMA_VERSION_FALL_BACK_ON_DNE` configuration key have been
  removed. Operators must ensure their database is at the right schema version before upgrading to 
  this version.
- `PolarisAuthorizer` implementations should resolve entities with respect to selectors recorded
  in `AuthorizationState`. Implementations that used to call `PolarisResolutionManifest.resolveAll()`
  are functionally compatible with the new Polaris code. However, implementations that used to call
  `resolveSelections()` may be incompatible with the new Polaris code, because in some cases the
  REST API implementation code requests additional selections via `AuthorizationState`.
  All implementations should call `AuthorizationState.resolve()` now.
- The event attribute `EventAttributes.ACCESS_DELEGATION_MODE` (`String`) has been replaced with
  `EventAttributes.ACCESS_DELEGATION_MODES` (`List<String>`). Accordingly, the OpenTelemetry event
  listener now emits `polaris.access_delegation_modes` instead of `polaris.access_delegation_mode`.
- Table and view renames now validate locations against the destination namespace. Existing tables
  also validate their namespace location during commits and credential vending. With
  `ALLOW_UNSTRUCTURED_TABLE_LOCATION=false` (default), operations involving locations outside the
  namespace now return HTTP 403. Catalogs that enable unstructured locations remain subject to
  catalog allowlists and configured overlap checks.
- With `ALLOW_UNSTRUCTURED_TABLE_LOCATION=false`, creating or registering a table whose
  `write.data.path` or `write.metadata.path` lies outside the table's own location now fails with
  403 Forbidden. Such tables could be created before, but loading them or vending credentials for
  them already failed.
- Unless `ALLOW_TABLE_LOCATION_OVERLAP` is enabled, a table can no longer be created at a location
  that overlaps the `write.data.path` or `write.metadata.path` of an existing sibling table, and
  sibling tables can no longer share such a path. A namespace can no longer be created at such a
  location unless `ALLOW_NAMESPACE_LOCATION_OVERLAP` is enabled.
- With `OPTIMIZED_SIBLING_CHECK` enabled, Polaris now also lists siblings after the indexed
  overlap check when `ALLOW_UNSTRUCTURED_TABLE_LOCATION` is enabled or the catalog is external, to
  check sibling tables' `write.data.path` and `write.metadata.path`. Validation may take longer in
  such catalogs for namespaces with many entities. Checks against other tables' write paths remain
  limited to siblings under the same parent.
- With `ALLOW_UNSTRUCTURED_TABLE_LOCATION=true`, and in `EXTERNAL` catalogs, credentials are no
  longer vended for a table whose `write.data.path` or `write.metadata.path` lies outside its own
  location and overlaps another table or namespace. Such requests fail with 403 Forbidden. This
  check does not apply when `ALLOW_TABLE_LOCATION_OVERLAP` is enabled, and it only applies to
  catalogs served by `LocalIcebergCatalog`, not to federated catalogs.

### New Features

- Added the `TABLE_READ_METRICS` privilege, granting read-only access to a table's scan and
  commit metrics reports without granting access to the table's data. Not implied by
  `TABLE_FULL_METADATA`; implied by `CATALOG_MANAGE_CONTENT`, consistent with that privilege
  already implying `TABLE_READ_DATA`. Can be granted on any table, but metrics reports are
  currently only produced for Iceberg tables.
- The `X-Iceberg-Access-Delegation` header now accepts `none`, as defined by the Iceberg REST
  specification, meaning the client can operate without delegated access. A request that includes
  `none`, alone or together with other values, is handled like a request without the header: the
  table is returned without credentials and no delegation privilege is required.
- Shared CloudEvents 1.0 JSON mapper for Polaris events (`CloudEventsEventJsonMapper` next to
  the events SPI): CE context attributes at the top, Kafka-parity Polaris fields in `data`, and a
  lowercased reverse-DNS `type` (e.g. `org.apache.polaris.after_create_table`). The webhook listener
  uses this mapper; Kafka / CloudWatch can adopt it in follow-ups.
- Python CLI: added `register` support for both `tables` and `views` commands
- Python CLI: `setup export` and `setup apply` now support both Iceberg tables and views as register entries.
- Python CLI: added `namespaces update` to set and remove namespace properties
- NoSQL: the commit retry settings are now configurable via `polaris.persistence.retry.*`
- Python CLI: added global `--ssl-ca-cert` and `--insecure` options to verify the server with a custom CA bundle or to disable TLS certificate verification
- Added a `webhook` event listener (`polaris.event-listener.types=webhook`) that delivers sanitized Polaris events as JSON HTTP POSTs to a configurable endpoint (SIEM/audit collectors). Payloads use the shared `CloudEventsEventJsonMapper` envelope (CE context at the top, Kafka-parity Polaris fields in `data`). Delivery time is the `X-Polaris-Delivery-Time` header, not a CloudEvents extension. Optional HMAC-SHA256 signing (`X-Polaris-Signature-256`). Delivery is best-effort and bounded (`max-concurrent`, `max-pending`); transient failures retry with jitter (and `Retry-After` when present); HTTPS is required by default (`require-https`); reserved signature/event/delivery-time headers cannot be overridden by custom headers. Metrics cover success, failure, retries, drops, pending, in-flight, and latency.

### Changes

- After authentication, a `SecurityIdentityAugmentor` projects selected principal facts onto
  namespaced `PolarisPrincipal` attributes. External authorizers consume those derived keys rather
  than walking `PrincipalEntity`: `polaris.user.*` for user-defined principal properties,
  `polaris.system.client_id` and `polaris.system.credential-rotation-required` for selected
  internal facts, and `polaris.auth.*` when an authenticator has asserted them. OPA receives the
  keys as `actor.attributes`. Ranger copies them onto `RangerUserInfo`, but Apache Ranger 2.9.0's
  embedded plugin evaluates only user name, groups, and roles, so `polaris.user.*` cannot currently
  change a Ranger policy decision. The raw `PrincipalEntity` is not included in the external PDP
  payload. A user property cannot shadow a system key because the prefix is part of the
  attribute name. Empty-string user property values are forwarded as empty attributes, not omitted.
- Azure credential vending now maps MSAL authentication failures using their HTTP status codes,
  including the existing `401` to `403` and `404` to `400` mappings.
- `PolarisMetaStoreManager.hasOverlappingSiblings` and `BasePersistence.hasOverlappingSiblings` now
  take the ids of the entity's catalog and parent namespaces, so implementations exclude them
  without re-reading the parent chain from the metastore, and return a `LocationOverlapResult`. They
  also take an optional search root: when set, only the entities located at or below it are
  considered, which allows renamed entities to be checked against the destination namespace only.
  Implementations must also ignore the entity itself, identified by its id, so that an already
  persisted entity does not conflict with its own location.
- Apache Iceberg has been upgraded to 1.12.0. The Java REST client now encodes spaces in namespace
  and table names as `%20` instead of `+` (apache/iceberg#15989). Polaris decodes path segments
  per RFC 3986 and has always treated `+` as a literal character, so the server behaves the same for
  all clients.
- The entity cache now also weighs the grant records of cached entities, so `ENTITY_CACHE_WEIGHER_TARGET`
  accounts for them. Entities with many grants weigh more, which can lead to more evictions than before
  with the same configured value. The description of `ENTITY_CACHE_WEIGHER_TARGET` now documents that
  its weights approximate bytes.
- The `apache-polaris` Python package now accepts `pydantic` from 2.12 up to, but excluding, 3.0
  instead of a single minor version, so it can be installed alongside packages that pin `pydantic`.
- `TABLE_MANAGE_STRUCTURE` and the fine-grained table update privileges (such as
  `TABLE_ASSIGN_UUID`, `TABLE_ADD_SCHEMA` or `TABLE_SET_PROPERTIES`) now subsume
  `TABLE_READ_PROPERTIES`, consistent with `TABLE_WRITE_PROPERTIES`, because a table update returns
  the full table metadata. Roles holding only one of these privileges can now also load the table,
  get the applicable policies on the table, and load the table as a generic table, since all of these
  operations require `TABLE_READ_PROPERTIES`.
  In the Ranger service definition, the corresponding access types (`table-structure-manage`,
  `table-uuid-assign`, etc.) now imply `table-properties-read`; the service definition must be
  re-imported into Ranger for this to take effect.

### Fixes

- Iceberg REST federation: `header.*` properties are now sent on every request to the remote
  catalog. Previously only the initial `/config` request carried them.
- Credential vending no longer ends up with no allowed read/write locations when a table's data
  or metadata path matches its base location except for the scheme (for example `abfss://` vs
  `abfs://`) or a trailing slash. Such locations are mutual children, so the previous logic dropped
  both and left the set empty. The base location is now kept as the surviving representative.
- The Iceberg REST `/config` response now advertises the
  `GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials` endpoint, which Polaris
  already served. Clients that check advertised endpoints before refreshing vended credentials can
  now use it.
- Creating an external catalog whose `connectionConfigInfo` has no `authenticationParameters`, or
  uses a connection or authentication type outside the realm's allow-list, now fails with
  `400 Bad Request` instead of `500 Internal Server Error`.
- Iceberg REST `GET /v1/config` can optionally require `CATALOG_READ_CONFIG` (operation
  `GET_CATALOG_CONFIG`). The check is off by default behind
  `ENFORCE_CATALOG_CONFIG_AUTHORIZATION`; when enabled, unauthorized callers get 403. A 200 still
  returns catalog properties (`defaults`) as today. Previously any authenticated principal who
  knew a warehouse name could call the endpoint with no AuthZ.
- Helm chart: `helm test` now runs the chart's connection test. Previously the test was left out of
  the packaged chart, so `helm test` ran no tests.
- Credential vending with a statically configured GCP access token (`polaris.storage.gcp.token`)
  failed immediately with an `IllegalStateException`, because the token was wrapped in a credential
  that cannot refresh and vending calls refresh before downscoping. The configured token is now
  wrapped in a credential that supports refresh, returning the token with a fixed expiry. The expiry
  can be set explicitly via `polaris.storage.gcp.expiry` (an ISO-8601 instant); when unset it is
  computed from `polaris.storage.gcp.lifespan` as before.
- NoSQL commits resend unresolved object writes on retry, preventing successful commits from
  referencing objects left unwritten by a previous attempt.
- Maintenance policy content now rejects non-boolean values for the `enable` field again. The
  strict boolean check (`StrictBooleanDeserializer`) stopped running when policy parsing moved to
  Jackson 3, because it was wired through a Jackson 2 `@JsonDeserialize` annotation that the Jackson
  3 mapper ignores. As a result values such as `"TRUE"`, `1` and `0` were leniently coerced instead
  of rejected. The deserializer is ported to the Jackson 3 API and applied to the `enable` creator
  parameter, so only JSON `true`/`false` (and the lowercase string forms) are accepted.
- The H2 relational JDBC init script no longer overwrites the recorded schema version. It now seeds
  the `version` table only when absent, matching the `ON CONFLICT DO NOTHING` behavior of the
  PostgreSQL and CockroachDB scripts. Previously, running bootstrap against an older, unmigrated H2
  database silently stamped it with the current version, which defeated the schema-compatibility
  check and let the server run against an unmigrated schema.
- NoSQL maintenance: realm purging now honors its own state filter consistently. `purgeRealms`
  keeps only realms in `PURGING`/`PURGED` state (and logs the rest as "will therefore not be
  purged"), but the direct `backend.deleteRealms(...)` call and the subsequent realm-status update
  used the unfiltered run-spec list, so a realm the filter had excluded (for example an `ACTIVE`
  realm whose ID was listed in a stale spec) could still be wiped while the log claimed it was
  skipped, and the attempt to mark it `PURGED` failed the whole run on an invalid state transition.
  The direct deletion, the purged-realm count, and the status update now use the same filtered set
  as the scan-based deletion.
- Creating a table or view at exactly its namespace's own location is now rejected under the
  default (non-optimized) sibling-overlap check, matching the behavior already enforced when
  `OPTIMIZED_SIBLING_CHECK` is enabled. Such a location is a prefix of every sibling created later
  under the namespace, which blocked all subsequent sibling creates and over-scoped credentials
  vended for that entity to the whole namespace.
- Internal token verification now tolerates up to 5 seconds of clock skew on the `iat` claim. With
  multiple Polaris nodes, a token minted on one node and immediately used on another node whose
  clock was a few milliseconds behind could be rejected with HTTP 401 when the token was minted
  right after a second boundary. Token expiry is still enforced without leeway.
- NoSQL maintenance: spilled `IndexStripeObj` segments are retained when identify walks an index via
  `indexForRead` (`RetainedCollectorImpl.buildReadIndex`), and `PrincipalsObj.byClientId` is retained
  explicitly. Previously only a subset of indexes got `indexRetain`, so after a spill past
  `maxEmbeddedIndexSize` maintenance could delete still-needed stripes and leave catalog indexes
  unreadable (`references a reference index, which does not exist`).
- The `root` principal can no longer be dropped or renamed. Realm bootstrap identifies a
  bootstrapped realm by the presence of a principal named `root`, so removing or renaming it caused
  every newly started process to treat the realm as not bootstrapped (failing all requests,
  including the token endpoint), and re-running bootstrap could not cleanly repair it. It is now
  protected like the `service_admin` and `catalog_admin` roles.
- Dropped-table purge on NoSQL no longer fails when a manifest or metadata path is longer than
  the 500-byte index-key limit. Child cleanup task names are a short kind, the parent task id,
  and a UUID. The full paths stay in the task payload.
- Deleting an external catalog now also deletes the inline connection secrets (OAuth client secret
  or bearer token) that were written to the `UserSecretsManager` when the catalog was created.
  Previously they stayed in the secrets store with no entity referencing them.
- Catalog federation: `connectionConfigInfo.properties` is now persisted and returned for `HADOOP`
  and `HIVE` connection configurations. It was previously accepted by the management API but
  silently dropped, so `GET /catalogs/{name}` never showed it.
- Catalog federation: `connectionConfigInfo.properties` is now applied when Polaris initializes
  the Iceberg client for `HADOOP` and `HIVE` catalogs. As for `ICEBERG_REST`, only an explicit
  allow-list is forwarded: `suppress-permission-error` (Hadoop), `clients` and `list-all-tables`
  (Hive), plus the non-secret FileIO settings `s3.endpoint`,
  `s3.path-style-access` and `client.region` for both. Other keys are stored but ignored.
- Semantic models: a `datasets` field that is not a JSON array now returns `400 Bad Request`
  instead of being silently skipped, which bypassed every `dataset.source` check.
- Conditional `loadTable` (`If-None-Match` → HTTP 304) no longer attaches a null
  `LOAD_TABLE_RESPONSE` to the `AFTER_LOAD_TABLE` event. The persistence event listener also
  skips null attribute values instead of failing while pruning them.
- NoSQL index keys: `IndexKey.skip` now counts decoded key length the same way as
  `deserializeKey`. Previously it counted two units per escaped `0x01`/`0x02` byte against the
  same 500 limit, so a key that had been written successfully (for example 251 bytes of `0x01`)
  could make index deserialization throw and leave the index container unreadable.
- The credential-rotation pre-condition is now enforced by a JAX-RS filter instead of by each
  authorizer. With `ENFORCE_PRINCIPAL_CREDENTIAL_ROTATION_REQUIRED_CHECKING` enabled, a principal
  whose credentials were reset but never rotated can only call the rotate-credentials endpoint,
  whichever authorizer is configured. Previously the internal and Ranger authorizers enforced it
  but OPA did not, and the rotation state is not part of the OPA input document, so a policy could
  not compensate.
- Re-creating an existing namespace now returns `409 Conflict` instead of `403 Forbidden` when
  `OPTIMIZED_SIBLING_CHECK` is on. Namespace creation checks for an existing namespace before
  validating locations, as table and view creation already do, so the existing namespace's own
  location is no longer reported as a conflict.
- A list request whose `pageSize` is not a number now returns `400 Bad Request` naming the
  parameter, instead of `404 Not Found`. The status is now the same on every API that accepts
  `pageSize`.
- Ranger authorizer: a table or policy under a nested namespace is no longer mapped to the wrong
  Ranger resource. Namespace levels now occupy a single namespace resource instead of one each,
  so a policy written for the nested namespace matches.
- Updating a policy without `current-policy-version` now returns `400 Bad Request` naming the
  missing field, instead of `500 Internal Server Error`. The field is used for the policy's
  optimistic version check, so a request without it is rejected and the policy is unchanged.
- Ranger authorizer: `table-data-write` now confers `table-properties-write`, as the built-in
  authorizer already does. Without it, a Ranger policy granting only `table-data-write` was
  refused operations the same grant allows under the built-in authorizer. Existing deployments
  must re-register the updated service definition with Ranger Admin for this to take effect;
  upgrading Polaris alone does not change the definition already persisted there.
- Policy API: detaching a policy from a target it was never attached to now returns
  `404 Not Found` with error type `NoSuchMappingException`, as the policy API specification
  requires, instead of `500 Internal Server Error`.
- One failing event no longer fails an entire OpenLineage batch ingest request. It is reported as a
  non-retriable failed entry for that event.
- Registering a table whose stored metadata file is no longer readable no longer fails: with
  overwrite it replaces the metadata location, and without overwrite it reports the table as
  already existing.
- Relational JDBC: the location-overlap check now escapes SQL `LIKE` wildcards (`%`, `_`) and the
  escape character (`\`) that appear literally in a table or namespace location. Previously these
  characters were interpreted as wildcards, which could over-fetch candidate rows and, for a literal
  `\`, silently miss true descendants during the overlapping-siblings check.
- OPA authorizer HTTP client creation no longer silently falls back to a default client when
  truststore or SSL setup fails. Misconfiguration (for example a bad truststore path) now fails
  startup instead of continuing with system trust and no configured response timeout.
- `bootstrap` no longer creates realms whose root principal is unreachable. Credentials were
  required only when none at all were supplied, so an invocation naming credentials for just
  some of its realms bootstrapped the rest with randomly generated secrets that were never
  printed, and reported them successfully bootstrapped. Every `--realm` must now have a
  matching `--credential` unless `--print-credentials` is given; otherwise the command names
  the realms that are missing credentials and exits without bootstrapping anything.
  `--credentials-file` is unaffected.
- Table notifications (`CREATE`/`UPDATE`) that reference a metadata location outside the catalog's
  allowed locations are now rejected before any missing parent namespaces are auto-created, so a
  rejected notification no longer leaves orphaned namespaces behind.
- Fixed `OPTIMIZED_SIBLING_CHECK` rejecting every entity created under a namespace. The location
  index lookup returns the new entity's own parent namespaces, whose locations contain the new
  location whenever locations follow the namespace tree, and each backend treated them as
  overlapping siblings, so nested namespace creation and default-location table creation failed
  with `403 Forbidden`. The JDBC, NoSQL, and in-memory implementations of `hasOverlappingSiblings`
  now exclude the entity's ancestors (when they strictly contain it) before reporting an overlap,
  matching the legacy sibling check.
- Semantic-model create and update requests now require `semantic_model` JSON to be an object and
  validate every dataset source. Previously, invalid root shapes could bypass source validation or
  be accepted under the obsolete array contract.
- Python client deserialization and CLI `setup export` now preserve the remote catalog name and
  warehouse for Iceberg REST, Hadoop, and Hive external catalogs.
- Honored pagination for generic table API.
- JDBC optimized location-overlap queries no longer include the lone `/` prefix term produced by
  scheme stripping (e.g. `s3://bucket/path` → `//bucket/path`). `//` and `///` are retained so
  scheme-root ancestors remain visible to the overlap check.
- Honored pagination for policy API with applicable-policies endpoint excluded.
- The NoSQL metastore now honors `ALLOW_DROPPING_NON_EMPTY_PASSTHROUGH_FACADE_CATALOG`: dropping a
  non-empty passthrough-facade (federated) catalog previously always failed with NoSQL persistence,
  even when the flag was enabled.
- The refresh-credentials endpoint advertised by `loadTable` and `loadCredentials`, and the
  generic-table paths used by the Spark plugin, now encode spaces in namespace and table names as
  `%20` instead of `+`. Previously, credential refresh failed for tables whose namespace or name
  contained a space.
- NoSQL: a required credential rotation now invalidates the previous secret. The stored
  credential-rotation state was not considered when deciding whether to drop the previous secret,
  so the secret issued before the rotation stayed usable as the principal's secondary secret,
  unlike on the relational-JDBC and transactional backends.
- The MongoDB readiness check is now shown in `/q/health` only when the NoSQL MongoDB backend is
  selected. Other persistence backends no longer show the unused check. MongoDB deployments keep
  readiness monitoring without configuration changes.
- Fixed an unbounded memory growth in the in-memory entity cache that could lead to out-of-memory
  errors: lookups by name no longer hold entities outside the cache's weight and expiry limits.
- Setting a namespace's `location` property no longer fails with an internal error when its parent
  is itself a nested namespace that has no stored location.
- The Ranger authorizer no longer fails with `NoClassDefFoundError: javax/ws/rs/core/Cookie` when
  using `RangerAdminRESTClient` as the policy source. Ranger 2.9 no longer bundles the JAX-RS 1.x
  API, so `javax.ws.rs:jsr311-api` is now shipped with the Ranger extension (see #5728).
- Iceberg REST: creating a namespace with a request that omits `namespace` now returns
  `400 Bad Request` instead of `500 Internal Server Error`.

## [1.8.0]

### Upgrade notes

- Relational JDBC: schema version 6 corrects the `idx_locations` index on Postgres and CockroachDB
  (see Fixes). Fresh bootstraps use schema v6 automatically and get the right index. Because Polaris
  has no automated schema migrations, existing Postgres/CockroachDB deployments keep the old,
  ineffective index until an operator recreates it manually:
  ```sql
  DROP INDEX polaris_schema.idx_locations;
  CREATE INDEX idx_locations ON polaris_schema.entities USING btree (realm_id, catalog_id, location_without_scheme)
    WHERE location_without_scheme IS NOT NULL;
  ```
  H2 is unaffected.
- Relational JDBC: schema version 6 also declares `idx_grants_realm_grantee`,
  `idx_grants_realm_securable` and `idx_entities_catalog_id_id` on CockroachDB (see Fixes), which
  the Postgres and H2 schemas have declared since schema v4. Fresh bootstraps get them
  automatically; existing CockroachDB deployments, including any already at schema version 6,
  need them created manually:
  ```sql
  CREATE INDEX IF NOT EXISTS idx_grants_realm_grantee ON polaris_schema.grant_records (realm_id, grantee_id);
  CREATE INDEX IF NOT EXISTS idx_grants_realm_securable ON polaris_schema.grant_records (realm_id, securable_id);
  CREATE INDEX IF NOT EXISTS idx_entities_catalog_id_id ON polaris_schema.entities (catalog_id, id);
  ```
  Postgres and H2 are unaffected.

### Breaking changes

- Concurrent table commits that hit a stale sequence number now return a retryable `409` instead of a fatal `400`, for both single-table commits and `commitTransaction`.
- The Relational JDBC backend no longer creates its database schema during bootstrap: creating the
  schema is a privileged operation that belongs to a database administrator. Fresh installations
  must create the schema (by default `CREATE SCHEMA polaris_schema;` on PostgreSQL) before running
  the admin tool's `bootstrap` command. Existing deployments are unaffected — their schema already
  exists, and the shipped `currentSchema` default (`POLARIS_SCHEMA`) preserves the previous
  behavior on upgrade — with one exception:

  If your JDBC URL already sets `currentSchema`, check it before upgrading. Polaris previously
  qualified every query with `POLARIS_SCHEMA`, so the setting was ignored; it now selects the
  schema Polaris reads and writes, and the JDBC driver gives a value in the URL precedence over
  the shipped default. An upgrade would otherwise point Polaris away from its existing tables,
  and a subsequent `bootstrap` would create a second, empty set of tables in the other schema.
  Either remove the setting from the URL, or point it at the schema that already holds your
  Polaris tables.
- PolarisAuthorizer inputs now reflect the intent-based authorization SPI more directly. Resource
  targets and parent paths no longer include Polaris's internal synthetic `ROOT` container. For
  example, catalog targets now have empty parent paths, root-scoped operations such as
  `LIST_CATALOGS` no longer include a synthetic `ROOT` target.
- PolarisAuthorizer requests with multiple intents are now evaluated one intent at a time. OPA
  deployments will observe this as separate OPA queries per intent, so existing Rego policies that
  depend on the previous combined-intent input shape may need to be updated. Same applies to other
  PolarisAuthorizer implementations.
- Internal JWTs minted before credentials-generation binding (tokens without the `polaris-cv` claim) can no longer be used as subject tokens in token exchange; they remain valid as bearer tokens until expiry. During a rolling upgrade, an old node may still mint claim-less tokens: exchanging such a token on any already-upgraded node fails with `invalid_grant`, so clients can see intermittent exchange failures until the last old node is gone; after that, rejection is consistent.

### New Features

- Semantic models now support dedicated privileges for listing, creating, reading, updating,
  and dropping. Privileges can be granted to catalog roles on individual models or at namespace
  or catalog scope, with separate controls for managing model grants.
- Python CLI: `catalogs update` now supports `--no-sts` and `--no-kms` to toggle STS/KMS availability on an existing S3 catalog. Previously these were only settable at `catalogs create` time.
- Python CLI: added `gcp` as an external catalog authentication type for Iceberg REST federation, enabling CLI creation of GCP-authenticated catalogs such as BigLake without passing Google credential secrets through command-line flags.
- Python CLI: added a global `--page-size` option to paginate list calls internally on Iceberg endpoints. Requires the server-side `LIST_PAGINATION_ENABLED` feature flag.
- The database schema used by the Relational JDBC persistence backend is now configurable through standard datasource configuration: the JDBC driver's `currentSchema` connection property (defaulted to `POLARIS_SCHEMA` via `quarkus.datasource.jdbc.additional-jdbc-properties.currentSchema`) selects the schema, and the persistence layer is agnostic of the schema name. Also exposed as `persistence.relationalJdbc.additionalProperties.currentSchema` in the Helm chart.
- Python CLI: `catalogs create` and `catalogs update` now support `--storage-name` to set an optional name referencing a server-side storage configuration.

### Changes

- A metastore failure during authentication now returns a fixed `Service unavailable` message
  instead of naming the lookup that failed; the principal lookup previously returned `Unable to
  fetch principal entity`. The failing lookup is still named in the server log at `ERROR`, which
  operators can match to the client error through the request id, returned by default as
  `X-Request-ID` and printed by the default log format as `requestId`.
- `DROP_WITH_PURGE_ENABLED` now applies to Iceberg tables only. It previously also gated the
  metadata purge that a view drop performs internally, so with its default of `false` and
  `PURGE_VIEW_METADATA_ON_DROP` defaulting to `true`, dropping any view failed with HTTP 403 under
  the default configuration. A view drop is now governed by `PURGE_VIEW_METADATA_ON_DROP` alone,
  while the guard continues to protect a client-requested Iceberg table purge.
- `TokenBroker.verify` now returns `null` for tokens not recognized by the internal broker
  (instead of failing auth), so MIXED mode can delegate to other mechanisms. Exceptions from
  `verify` are forwarded as-is rather than mapped to auth failure or MIXED fallback.
- Client-requested list page sizes can now be bounded by a server-side maximum, configured with
  `LIST_PAGINATION_MAX_PAGE_SIZE` (overridable per catalog via
  `polaris.config.list-pagination-max-page-size`). It defaults to `-1`, meaning unlimited, so the
  maximum is opt-in. Once set, a request for a larger page is reduced to the maximum rather than
  rejected, since the Iceberg REST specification treats the requested page size as an upper bound.
  For local catalogs the maximum takes effect only when `LIST_PAGINATION_ENABLED` is true, since
  with pagination disabled the requested page size is ignored and the full result set is returned;
  for federated catalogs it always applies, because Polaris paginates those listings itself.
  Setting a maximum deviates from the Iceberg REST specification, which requires a request that
  does not supply a `pageToken` to receive the complete result with a null `next-page-token`: such
  a request is then truncated to the maximum and answered with a continuation token, so a client
  that does not follow continuations sees only the first page.
- Table commits whose base metadata is already stale now fail before the new metadata file is
  written, saving an object-storage write and delete per conflict and returning the `409` to the
  client sooner.

### Deprecations

- Deprecated the `ADD_TRAILING_SLASH_TO_LOCATION` feature flag; Polaris now always appends a trailing slash to table and namespace base locations, so the key is accepted-but-ignored (a startup warning is emitted only when it is `false` in `polaris.features` defaults or realm overrides) and will be removed in a future release.

### Fixes

- GCS credential vending no longer fails with HTTP 500 when a table's location or `write.data.path`
  / `write.metadata.path` points at a bucket root without a trailing slash (e.g. `gs://bucket`).
  Such a location parses to an empty path and previously triggered a `StringIndexOutOfBoundsException`
  while building the access-boundary rules; GCS now handles it like the AWS integration.
- Return HTTP 404 instead of 204 when a generic table or its catalog path disappears after resolution and before deletion.
- Deleting a semantic model now returns HTTP 404 instead of HTTP 500 when the model or its
  catalog path disappears after resolution and before the deletion is persisted.
- Return HTTP 404 instead of 500 when a policy or its catalog path disappears after resolution and before deletion.
- Iceberg REST: a malformed `pageToken` on the namespace, table and view list endpoints now returns
  `400 Bad Request` (`Invalid page token`) instead of `500 Internal Server Error`. Tokens that are
  valid Base64 but not a serialized page token (garbage, truncated, or produced by an incompatible
  Polaris version) previously escaped as Jackson decoding exceptions.
- Iceberg REST: when `X-Iceberg-Access-Delegation` resolves to remote signing (not implemented),
  either because `remote-signing` was requested alone or because `vended-credentials,remote-signing`
  was requested against a catalog that cannot vend credentials, the `400` response now explains the
  situation and what to do (`This catalog cannot vend credentials or sign requests; request without
  X-Iceberg-Access-Delegation and configure storage credentials on the client`) instead of the opaque
  `Unsupported access delegation mode: REMOTE_SIGNING`.
- Iceberg REST: renaming a table or view with a missing `source` or `destination` now returns `400 Bad Request` instead of `500 Internal Server Error`.
- Async file-cleanup tasks now bound how long they wait for object-store deletions via the new `polaris.tasks.file-deletion-timeout` (default 1h), so a stalled storage endpoint can no longer pin a task-executor thread indefinitely; a timeout is terminal for the current run rather than immediately retried, so it does not stack more deletions onto the stalled endpoint.
- Python CLI `catalogs create --type external` now validates `--storage-type` and `--default-base-location` up front, matching the behavior for internal catalogs and the flags' documented "(Required)" status. Previously, omitting either produced an opaque pydantic `ValidationError` at request-build time.
- Iceberg REST: server-side JSON processing failures (HTTP 500) now return the standard Iceberg
  error envelope (`{"error": {...}}`) instead of a flat `{"code", "message"}` body, so Iceberg
  clients can parse the response rather than failing on an off-schema shape.
- Python CLI `setup export` now represents namespace paths as lists of levels in namespace,
  policy, and namespace-privilege entries. This preserves namespace levels that contain dots during
  `setup apply`; apply remains compatible with existing dot-delimited configurations. Older CLI
  versions cannot apply the new export format.
- Python CLI `setup export` now writes each catalog's `policies` as a list of
  `{name, namespace, ...}` entries instead of the previous name-keyed mapping, preserving policies
  with the same name in different namespaces. The new export format cannot be applied by older CLI
  versions; use the exporting CLI version or newer for `setup apply`.
- Python CLI `setup export` now preserves user-defined properties on principal roles,
  so exported configurations restore that metadata during `setup apply`.
- Python CLI `setup export` now preserves user-defined properties on principals and catalog roles,
  so exported configurations restore that metadata during `setup apply`.
- Python CLI `setup apply` no longer double-encodes policy content emitted by `setup export`, so
  exported configurations containing policies can be restored.
- Python CLI `setup export` now includes nested namespaces and policy definitions from those
  namespaces. Previously, only top-level namespaces and their policies were exported.
- Python CLI `setup export` now exits with an error without emitting partial YAML if any required
  API read fails. Previously, individual failures were logged but the command printed incomplete
  configuration and exited with status 0.
- The Iceberg REST catalog now returns HTTP 500 (instead of 400) when a commit's outcome is unknown (`CommitStateUnknownException`), as required by the Iceberg REST spec. Previously, clients received `BadRequestException` for a commit that may have been applied, which could lead to unsafe retries.
- Fixed JDBC persistence under `SERIALIZABLE` isolation (e.g. CockroachDB default) so that a concurrent entity create that loses a unique-name race no longer returns the phantom new entity as a successful create. The conflicting row is now reported as `ENTITY_ALREADY_EXISTS` instead of fabricating the entity that was not persisted.
- Python CLI `setup` now preserves `endpoint_internal` and `sts_endpoint` during apply and export for S3 configuration
- Fixed a false-negative in the JDBC optimized location-overlap check (`OPTIMIZED_SIBLING_CHECK`). Ancestor locations stored in `location_without_scheme` without a trailing slash were not matched by the generated ancestor equality terms, allowing nested table/namespace locations to be created under existing prefixes. The query now emits both slash-terminated and non-slash-terminated prefix terms and uses a slash-terminated `LIKE` pattern for descendant matching.
- Python CLI `setup` now preserves the Azure `hierarchical` storage flag during apply and export
- Python CLI `setup apply --dry-run` now reports already-existing namespaces as skipped instead of proposed creations.
- Fixed policy detach on the relational JDBC backend silently doing nothing when the mapping's `parameters` changed in between. The delete's `WHERE` clause included the non-key `parameters` column, so a re-attach landing between the detach's lookup and its delete made the delete match zero rows while detach still reported success, leaving the policy attached. The delete is now keyed on the mapping's identity columns, matching the table's primary key and the transactional backend's behavior.
- Relational JDBC: the `idx_locations` index used by the optimized sibling check now matches the
  query that reads it. On Postgres and CockroachDB the index led with `parent_id`, while the overlap
  query filters `catalog_id`, so with `OPTIMIZED_SIBLING_CHECK` enabled every `CREATE TABLE` /
  `CREATE NAMESPACE` fell back to a realm-wide scan instead of the intended indexed lookup. A new
  schema version 6 creates the index on `(realm_id, catalog_id, location_without_scheme)`; H2 was
  already correct. Existing deployments need a manual index recreation — see Upgrade notes.
- A metastore failure while resolving a principal's roles during authentication now returns HTTP 503, as it already did when looking up the principal entity; previously it propagated unwrapped and was reported as HTTP 500. All three lookups now report `PolarisServiceUnavailableException` as the error `type`, where the principal entity lookup previously reported `ServiceUnavailableException` with the same status. All three also send `Retry-After: 0`; the Iceberg REST spec has a client retry a non-idempotent request only when that header is present.
- Relational JDBC: the CockroachDB schema now declares `idx_grants_realm_grantee`,
  `idx_grants_realm_securable` and `idx_entities_catalog_id_id` as of schema version 6; the
  Postgres and H2 schemas have carried them since schema v4. Without `idx_grants_realm_grantee`,
  loading the grants held by a principal, principal role or catalog role scans every grant record
  in the realm, because the `grant_records` primary key continues with the securable columns after
  `realm_id`. Existing CockroachDB deployments need a manual index creation — see Upgrade notes.
- Creating a namespace without an explicit location no longer fails with HTTP 400 when the
  catalog's `default-base-location` sits inside an allowed location instead of being one of
  them. For example, with allowed location `s3://b1` and `default-base-location` `s3://b1/d1`,
  `CREATE NAMESPACE ns` places the namespace at `s3://b1/d1/ns`, but the check expected it
  directly under an allowed location, at `s3://b1/ns`, and rejected it as a custom location even
  though the request asked for none. The namespace location is now compared against the
  catalog's `default-base-location`, which is what it is derived from.
- Setting a namespace's `location` property no longer fails with HTTP 400. With custom namespace
  locations disabled, which is the default, every `updateNamespaceProperties` request carrying a
  `location` was rejected, including one that simply repeated the location the namespace already
  had. The error also named an expected location one level too deep: a namespace at `s3://b1/ns`
  was told it should be at `s3://b1/ns/ns`.
- Internal JWTs are bound to principal secret generation via `polaris-cv` (no secret material in the
  token). Credential-generation is enforced on token exchange; bearer verify is signature and claims
  only. Secrets-load failures during exchange return service unavailable.
- The Policy API now rejects an unknown `policyType` query parameter on `listPolicies` and `getApplicablePolicies` with HTTP 400. Previously an unrecognized value (for example `system.data_compaction`, misspelling `system.data-compaction` with an underscore) was silently treated as "no filter", so the request returned policies of every type with HTTP 200, and clients could not tell a filtered result from an unfiltered one. An absent or empty `policyType` still means "no filter", as the API specification allows.
- File cleanup tasks now issue batched object-storage deletes again. `CatalogUtil.deleteFiles`
  batches only when the `FileIO` is an `instanceof SupportsBulkOperations`, but the `FileIO` reaching
  the cleanup tasks is wrapped by `ExceptionMappingFileIO` and, on Azure, by
  `WasbTranslatingFileIO`. Neither wrapper declared the capability held by the wrapped `FileIO`, so
  the check always failed and every file was deleted individually. Both wrappers now propagate
  `SupportsBulkOperations` when the wrapped `FileIO` supports it, which affects every storage
  backend, since `S3FileIO`, `GCSFileIO`, `ADLSFileIO` and `HadoopFileIO` all implement
  `DelegateFileIO`.
- Async task retries no longer fail with a `NullPointerException` when the task entity has already been dropped by a previous attempt. Such a retry is now recognized as an already-completed task and exits cleanly, instead of exhausting all retry attempts and logging a `NullPointerException` on each one.

## [1.7.0]

### Upgrade notes

- Relational JDBC: a new schema version 5 makes the `events.catalog_id` column nullable. Events that
  are not scoped to a catalog (principal, policy, rate-limiting, etc.) now persist `NULL` instead of
  the placeholder string `__realm__` (which only ever existed in 1.6.0 release candidates). Fresh
  bootstraps use schema v5 automatically. Existing deployments on schema v3/v4 keep working — the
  server detects the older schema version and continues writing the legacy placeholder — but
  operators are encouraged to upgrade manually, since Polaris has no automated schema migrations:
  ```sql
  ALTER TABLE polaris_schema.events ALTER COLUMN catalog_id DROP NOT NULL;
  UPDATE polaris_schema.events SET catalog_id = NULL WHERE catalog_id = '__realm__';
  UPDATE polaris_schema.version SET version_value = 5 WHERE version_key = 'version';
  ```
  See the Relational JDBC metastore documentation for details.

### Breaking changes

- Removed the `--schema-version` (`-v`) option from the admin tool's `bootstrap` command. New realms
  are now always bootstrapped with the latest available schema version.
- The `MaintenanceService.performMaintenance()` signature now requires an explicit `OptionalLong overrideRunId` argument to supersede the latest unfinished maintenance run.
- Admin grant APIs now reject table-like privilege targets with an empty namespace. A table-like target without a namespace is considered invalid input.
- `PolarisPrincipal` now carries a generic `Map<String, Object> attributes` bag instead of the
  previous `Map<String, String> properties` and `Optional<String> token` fields. Three well-known
  attribute keys are defined as constants on the interface:

  - `PolarisPrincipal.PRINCIPAL_ENTITY_ATTRIBUTE_KEY`: holds the `PrincipalEntity`;
  - `PolarisPrincipal.PRINCIPAL_ROLE_ALL_ATTRIBUTE_KEY`: holds a boolean indicating if the 
    `PRINCIPAL_ROLE:ALL` pseudo-role is present;
  - `PolarisPrincipal.JWT_ATTRIBUTE_KEY`: holds the raw JWT string.

  Use `PolarisPrincipal.getAttribute(key, type)` for type-safe access. The `Authenticator` interface
  now accepts a Quarkus `SecurityIdentity` instead of a `PolarisCredential`, and throws
  `AuthenticationFailedException` (mapped to HTTP 401) instead of Iceberg's
  `NotAuthorizedException`.
- Polaris does not include the `expiration-time` property anymore when vending credentials. This 
  property is not consumed by any known client and duplicates the properties specific to each
  storage provider, such as `s3.session-token-expires-at-ms` for S3.

### New Features

- Added AWS KMS decryption-key access through the `decryptionKeys` catalog storage configuration property.
- Added Kafka PolarisEventListener for publishing events to Kafka.
- Added GCS principal attribution for vended credentials (the GCP counterpart of AWS STS session tags). Set `GCS_PRINCIPAL_ATTRIBUTION_ENABLED=true` to activate; the feature flags `GCS_PRINCIPAL_ATTRIBUTION_WIF_AUDIENCE`, `GCS_PRINCIPAL_ATTRIBUTION_TOKEN_ISSUER`, and `GCS_PRINCIPAL_ATTRIBUTION_SIGNING_KEY_FILE` are then required (a missing value is a fatal configuration error). Also requires a `gcpServiceAccount` on the catalog StorageConfiguration. When enabled, credential vending chains a catalog-signed JWT through a Workload Identity Federation token exchange and service-account impersonation, so the Polaris principal appears in GCS Data Access audit logs (`serviceAccountDelegationInfo.principalSubject`) for any client. `GCS_PRINCIPAL_ATTRIBUTION_SIGNING_KEY_ID` sets the JWT `kid` for JWKS key rotation. Attribution is keyed per-principal in the credential cache; when disabled (default), GCP vending behaviour is unchanged.
- Added the `DEFAULT_UNIQUE_TABLE_LOCATION_ENABLED` feature flag (off by default). When enabled, a managed location generated for a table or view created without an explicit location is given a unique, unpredictable suffix, so that no two tables share a path prefix.
- Added the `ALLOW_CLIENT_SPECIFIED_TABLE_LOCATION` feature flag (on by default). When set to false, a caller-specified location (the `location` field, a `SetLocation` update, or the `write.data.path` / `write.metadata.path` properties) on a create-table (including a staged create-table request), create-view, update-table, replace-view, or commit-transaction request is rejected, forcing Polaris to manage all locations. Federated catalogs, committing an already staged create, and `register table` / `register view` are unaffected.
- Added `maintenance` support in Helm chart.
- Python CLI: added `--catalog-url` to specify a custom base URL for the Iceberg REST Catalog (IRC) API. Allows use with deployments that map a path (e.g. `/server1`) directly to the catalog root instead of the standard `/api/catalog`. See #4927.
- Added support for publishing histogram buckets for HTTP server request duration as configured SLO boundaries.
- Added an OpenTelemetry event listener for emitting Polaris audit events as OpenTelemetry log records.
- Added optional `sessionPolicy` field to `SigV4AuthenticationParameters` for catalog federation. When set, the IAM session policy JSON is attached to the STS AssumeRole request, allowing administrators to restrict vended credentials to only the required AWS services and actions (Principle of Least Privilege).
- Python CLI: added `--scheme` to specify URL scheme
- Added opt-in idempotency for `createTable` and `updateTable` in the Iceberg REST catalog. When enabled via `polaris.idempotency.enabled=true` (default `false`), a client-supplied `Idempotency-Key` header is embedded into the table entity and committed in the same transaction as the operation; a retry carrying the same key within the TTL window (`polaris.idempotency.ttl`, default `PT5M`) replays the original success instead of failing — with `AlreadyExists` for `createTable`, or with `CommitFailedException` for `updateTable` when the request's requirements no longer match the already-advanced table. When idempotency is enabled, the reuse window is advertised to clients through the `idempotency-key-lifetime` field of the `GET /v1/config` response.
- Python CLI: Added views and generic-tables support.

### Changes

- The admin tool's `bootstrap` command is now idempotent: bootstrapping a realm that is already
  bootstrapped is reported as "Realm '<realm>' is already bootstrapped; skipping." and no longer
  fails the command, making automated bootstrap jobs safe to re-run. Correspondingly,
  `PolarisMetaStoreManager.bootstrapPolarisService` now returns a result with
  `ReturnStatus.ENTITY_ALREADY_EXISTS` instead of throwing `IllegalArgumentException` when the
  root principal already exists. Existing credentials are never returned or altered.
- Authorization failure messages (HTTP 403 / `ForbiddenException` from `PolarisAuthorizerImpl`) now log the specific missing privilege(s) and the entity each was checked against server-side (at `INFO` level), e.g. `missing TABLE_CREATE on NAMESPACE 'ns1'`. The client-facing 403 response remains a generic message to avoid leaking authorization metadata to untrusted clients. Operators can correlate client errors to server logs using the existing `X-Request-ID` header (present in default log MDC as `requestId`).
- The field `clientSecret` of the Polaris management API type `ResetPrincipalRequest` is now using `format: password`. This does not change the wire format, but code generated from the OpenAPI may require downstream changes.

### Deprecations

- The `currentKmsKey` and `allowedKmsKeys` AWS storage configuration properties are deprecated. Use `encryptionKeys` instead.
- Deprecated `ALLOW_EXTERNAL_TABLE_LOCATION`. Use `ALLOW_EXTERNAL_METADATA_FILE_LOCATION` for external metadata file locations, including catalog config `polaris.config.allow.external.metadata.file.location`.

### Fixes

- Python CLI `setup` now preserves the catalog `storageName` field during export and apply, so named storage credential selection survives backup and migration round trips.
- The NoSQL persistence commit log (`Commits.commitLog`) no longer stops early when a commit's recent-ancestor tail is shorter than the internal fetch page size. With a `polaris.persistence.reference-previous-head-count` smaller than the page size, the natural-order commit log previously truncated at the first short tail because trailing null entries in the fetch page were treated as end-of-history, which could also drop still-referenced objects during maintenance.
- Python CLI REPL now shows a clear "Syntax error" message for malformed input instead of a generic "unexpected error" message.
- Python CLI `setup apply` now exits with an error after any setup operation fails, while still attempting the remaining operations. Previously, individual failures were logged but the command reported success and exited with status 0.
- Python CLI `tables list`, `tables get`, and `tables delete` commands now exit with status 1 when catalog API requests fail. Previously, these commands printed an error but exited successfully.
- Default table storage locations with object-storage prefixing enabled are now percent-encoded with UTF-8 instead of the JVM default charset. Previously the persisted location of a table under a non-ASCII namespace or table name depended on the platform default charset, so the same table could resolve to a different (or lossy) location on a non-UTF-8 JVM.
- Async task execution (table cleanup, manifest and batch file cleanup) now retries when a handler returns false on transient errors (e.g. IO or delete failures). Previously `false` was swallowed with only a warning log and the task was never retried via the existing retry mechanism.
- `TableCleanupTaskHandler` now clamps `TABLE_METADATA_CLEANUP_BATCH_SIZE` to at least 1. Previously a non-positive realm override caused an infinite loop (0) or `IllegalArgumentException` (<0) when splitting metadata files for cleanup.
- `ManifestFileCleanupTaskHandler` now handles Iceberg v2 delete manifests in addition to data manifests. Previously, `DROP TABLE PURGE` on a v2 table that had been updated via merge-on-read DML left position-delete files and their manifests as orphans in object storage; the cleanup task failed silently because `ManifestFiles.read()` rejects delete manifests.
- OPA authorizer now includes the realm identifier in the authorization context sent to OPA (`input.context.realm`). This ensures OPA policies can enforce tenant isolation across realms, preventing potential collisions if identical principal or resource names exist in different realms.
- Management API delete operations for principals, principal roles, catalog roles, and catalogs now return error messages that match the actual failure reason (for example, concurrent modification no longer reports a misleading protected-entity message).
- Python CLI `setup apply` now defaults to an `INTERNAL` catalog type when the `type` field is left blank or null in the setup config, instead of crashing with `AttributeError`

## [1.6.0]

### Upgrade notes

- Event listeners are now executed on a dedicated executor. **This executor does not propagate the original request's CDI context**; listeners that were improperly relying on that should instead manage their own CDI request scope from now on. Furthermore, two new configuration options were introduced to configure the executor: 
  - `polaris.event-listener.executor.pool-size` configures the thread pool size.
  - `polaris.event-listener.executor.queue-size` configures the queue size for pending events when all threads are busy.

### Breaking changes

- The `MaintenanceService.performMaintenance()` signature now requires an explicit `OptionalLong overrideRunId` argument to supersede the latest unfinished maintenance run.
- The REST layer now enforces stricter validation for entity names (including namespaces, tables, views, and generic tables). Requests containing invalid names will be rejected with an HTTP 400 error. Existing clients should verify and rename entities before upgrading if their names fall into the following forbidden categories:
    - Empty strings
    - Names consisting solely of `.` or `..`
    - Names containing control (invisible) characters
    - Names with leading or trailing whitespace
    - Names containing any of these characters: <code>/\:*?"<>|#+`</code>

### New Features

- Added `SESSION_NAME_FIELDS_IN_SUBSCOPED_CREDENTIAL` feature flag for AWS credential vending. Operators can now configure an ordered list of fields (`realm`, `catalog`, `namespace`, `table`, `principal`) to compose structured STS role session names (e.g. `p-acme-hr_catalog-employee-etl_writer`). Session names are sanitized and proportionally truncated to the AWS 64-character limit. When unset, existing `INCLUDE_PRINCIPAL_NAME_IN_SUBSCOPED_CREDENTIAL` behaviour is preserved.
- Added `hostUsers` support in Helm chart.
- Added documentation for BigQuery Metastore Catalog federation. Build with `-PNonRESTCatalogs=BIGQUERY` to include the BigQueryMetastoreCatalog federation extension. See `site/content/in-dev/unreleased/federation/bigquery-metastore-federation.md`.
- Support for view registration has been added.
- Python client: added support for Python 3.14
- Added support for `register table` overwrite semantics in the Iceberg REST catalog flow (`overwrite=true`) for internal Polaris catalogs. With overwrite enabled, existing table pointers can be updated to a new metadata location while preserving default behavior for `overwrite=false`.
- Added `REGISTER_TABLE_OVERWRITE` authorization operation mapped to `TABLE_FULL_METADATA` for deterministic overwrite authorization.
- Added Polaris Spark 4.0 client.

### Changes

- Added REPL support to Polaris CLI.
- The `nosql maintenance-run` admin command now rejects a new run when the latest recorded maintenance run is still unfinished, unless the operator explicitly passes `--supersede-run=<run-id>`.
- Added version option to Polaris CLI.
- The token broker now builds the JWT `Algorithm` and `JWTVerifier` once per realm in the `TokenBrokerFactory` and reuses them across requests, instead of rebuilding them on every `verify()`/`sign()` call on the request-scoped broker. For deployments using file-based symmetric secrets, the secret is now read once per realm (at first use) rather than on every JWT operation; rotating the on-disk secret requires a restart.

### Fixes

- `polaris.storage.max-http-connections` (and related read/connect/acquisition/idle timeouts) now take effect for Iceberg S3FileIO clients used in table operations (previously only affected the STS client pool).
- Fixed a boundary condition in GCS downscoped credential generation (`GcpCredentialsStorageIntegration`). Locations without a trailing slash could previously grant access to sibling object prefixes via the generated CEL conditions for `resource.name` and list prefixes. Granted paths are now normalized to a directory prefix (with a trailing slash) before the CEL conditions are built, so sibling prefixes can no longer satisfy the `startsWith` checks.
- Fixed `NullPointerException` during `dropEntity` when an entity referenced by a grant had been concurrently removed (or purged). `lookupEntities` can return null entries for dropped entities; these are now skipped safely.
- `RateLimiterFilter` now returns an Iceberg-compatible `ErrorResponse` JSON body on HTTP 429, with `Content-Type: application/json`. Previously the body was empty, causing Iceberg REST clients to surface an opaque error.
- The admin tool `purge` command now prints the underlying exception stack trace to stderr when a purge fails unexpectedly, matching the `bootstrap` command. Previously a failed purge printed only a generic message, giving operators no diagnostic information.
- The access token carried in `PolarisCredential` is now redacted from its `toString()`, so it is no longer written to authentication logs (including at WARN level on failed authentication).
- JWT verification now validates the issuer claim (`"polaris"`) in addition to the active claim. Tokens signed with the same key but carrying a different issuer are now rejected.
- Renaming a table or view now maps concurrent-modification and resolution failures to meaningful HTTP status codes instead of HTTP 500. A concurrent modification of the source returns 503 (Service Unavailable, retryable) with a `Retry-After: 3` header indicating the client should wait 3 seconds before retrying; a source or target path that no longer resolves (concurrently dropped or replaced) returns 404 (Not Found). HTTP 409 is intentionally not used because the Iceberg REST rename endpoint reserves 409 for "the target already exists".
- Inheritable policy mapping inserts in the JDBC backend now use the active transaction connection, so they roll back correctly with the surrounding transaction.
- Generic table drop now accepts table-scoped `TABLE_DROP` privilege.
- Azure SAS tokens are now signed for the configured duration instead of a hardcoded 1 hour, so long jobs no longer fail with expired credentials.

## [1.5.0]

### Breaking changes

- The `ConnectionCredentials.of()` method now throws an exception when more than one expiration timestamp property is present in the credentials map. Only a single expiration timestamp is allowed per credentials bundle.
- Entity names (namespaces, tables, views, generic tables) submitted to the REST layer are now rejected with HTTP 400 if they are empty, contain a `/`, or have leading/trailing whitespace. Clients that were previously able to create such entities must rename them before upgrading.
- Fixed `renameTable` to return HTTP 204 (No Content) instead of 200, as per the Iceberg REST Catalog spec.

### New Features

- Added `envFrom` support in Helm chart.
- Added summarize subcommand to Polaris CLI.
- Added find and tables options to Polaris CLI.
- Added support for multiple event listeners. Set `polaris.event-listener.types` to a comma-separated list of event listener types to enable multiple event listeners.
- Added support for enabling only a subset of event types and event categories per event listener. Set `polaris.event-listener.`_`<name>`_`.enabled-event-types` or `polaris.event-listener.`_`<name>`_`.enabled-event-categories` to the list of event types or categories for the specified event listener to only consume the selected subset of events.
- Added support for **Apache Ranger** as an external authorizer (Beta).

### Changes

- Improved Python CLI error messages and exit codes for invalid arguments and configuration errors.
- Removed unused `PolarisAuthorizableOperation` values: `REVOKE_PRINCIPAL_GRANT_FROM_PRINCIPAL_ROLE`, `REVOKE_PRINCIPAL_ROLE_GRANT_FROM_PRINCIPAL_ROLE`, `LIST_GRANTS_ON_ROOT`, `ADD_PRINCIPAL_GRANT_TO_PRINCIPAL_ROLE`, `LIST_GRANTS_ON_PRINCIPAL`, `ADD_PRINCIPAL_ROLE_GRANT_TO_PRINCIPAL_ROLE`, `LIST_GRANTS_ON_PRINCIPAL_ROLE`, `ADD_CATALOG_ROLE_GRANT_TO_CATALOG_ROLE`, `REVOKE_CATALOG_ROLE_GRANT_FROM_CATALOG_ROLE`, `LIST_GRANTS_ON_CATALOG_ROLE`, `LIST_GRANTS_ON_CATALOG`, `LIST_GRANTS_ON_NAMESPACE`, `LIST_GRANTS_ON_TABLE`, `LIST_GRANTS_ON_VIEW`.
- Changed deprecated APIs in JUnit 5. This change will force downstream projects that pull in the Polaris test packages to adopt JUnit 6.
- Added client id collision check during reset.
- The ExternalCatalogFactory interface has been renamed to FederatedCatalogFactory. Its createCatalog() and createGenericCatalog() method signatures have been extended to include a `catalogProperties` parameter of type `Map<String, String>` for passing through proxy and timeout settings to federated catalog HTTP clients.

### Deprecations

- The configuration option `polaris.event-listener.type` is deprecated and will be removed later. Please use `polaris.event-listener.types` instead.

### Fixes

- Fixed native catalog credential vending paths (`loadCredentials` and `loadTable` with delegation) to re-validate locations against the *current* catalog `allowedLocations`. Previously these paths trusted persisted table entity locations, allowing stale credentials after an admin tightened allowed locations on a native catalog. (The federated path had a partial check.)

## [1.4.0]

### Upgrade notes

- The custom token-bucket based rate limiter has been replaced with Guava's rate limiter implementation.
- The Helm chart now includes a JSON schema file for easy validation of values files. Because types 
  are now validated, existing values files may need to be updated to match the new schema.

### Breaking changes

- The (Before/After)CommitViewEvent has been removed.
- The (Before/After)CommitTableEvent has been removed.
- The `PolarisMetricsReporter.reportMetric()` method signature has been extended to include a `receivedTimestamp` parameter of type `java.time.Instant`.
- The `ExternalCatalogFactory.createCatalog()` and `createGenericCatalog()` method signatures have been extended to include a `catalogProperties` parameter of type `Map<String, String>` for passing through proxy and timeout settings to federated catalog HTTP clients.
- Metrics reporting now requires the `TABLE_READ_DATA` privilege on the target table for read (scan) metrics and `TABLE_WRITE_DATA` for write (commit) metrics.
- The `REVOKE_CATALOG_ROLE_FROM_PRINCIPAL_ROLE` operation no longer requires the `PRINCIPAL_ROLE_MANAGE_GRANTS_FOR_GRANTEE` privilege. Only `CATALOG_ROLE_MANAGE_GRANTS_ON_SECURABLE` on the catalog role is now required, making revoke symmetric with assign. This allows catalog administrators to fully manage catalog role assignments without requiring elevated privileges on principal roles.

### New Features

- Added `deploymentAnnotations` support in Helm chart.
- Added KMS properties (optional) to catalog storage config to enable S3 data encryption.
- Added `topologySpreadConstraints` support in Helm chart.
- Added `priorityClassName` support in Helm chart.
- Added support for including principal name in subscoped credentials. `INCLUDE_PRINCIPAL_NAME_IN_SUBSCOPED_CREDENTIAL` (default: false) can be used to toggle this feature. If enabled, cached credentials issued to one principal will no longer be available for others.
- Added per-field selection for AWS STS session tags in credential vending. The new `SESSION_TAGS_IN_SUBSCOPED_CREDENTIAL` configuration accepts a comma-separated list of fields to include as session tags (supported: `realm`, `catalog`, `namespace`, `table`, `principal`, `roles`, `trace_id`). This replaces the previous `INCLUDE_SESSION_TAGS_IN_SUBSCOPED_CREDENTIAL` and `INCLUDE_TRACE_ID_IN_SESSION_TAGS` boolean flags. Selecting only the fields needed helps avoid AWS STS packed policy size limit errors (2048 characters) caused by long namespace paths. Note: including `trace_id` disables credential caching, which may increase STS calls and latency.
- Added support for [Kubernetes Gateway API](https://gateway-api.sigs.k8s.io/) to the Helm Chart.
- Added `hierarchical` flag to `AzureStorageConfigInfo` to allow more precise SAS token down-scoping in ADLS when
  the [hierarchical namespace](https://learn.microsoft.com/en-us/azure/storage/blobs/data-lake-storage-namespace)
  feature is enabled in Azure.
- Relaxed `client_id`, `client_secret` regex/pattern validation on reset endpoint call
- Added support for S3-compatible storage that does not have KMS (use `kmsUavailable: true` in catalog storage configuration)
- Added support for storage-scoped AWS credentials, allowing different AWS credentials to be configured per named storage. Enable with the `RESOLVE_CREDENTIALS_BY_STORAGE_NAME` feature flag (default: false). Storage names can be set explicitly via the `storageName` field on storage configuration, or inferred from the first allowed location's host.
- Added support for persisting Iceberg metrics (ScanReport, CommitReport) to the database. Enable by setting `polaris.iceberg-metrics.reporting.type=persisting` in configuration. Metrics tables are included in the main JDBC schema.
- Added setup options to Polaris CLI.
- Added CockroachDB as a supported database for the relational JDBC persistence backend. Set `polaris.persistence.relational.jdbc.database-type` to `cockroachdb` to get started.

### Changes

- The `gcpServiceAccount` configuration value now affects Polaris behavior (enables service account impersonation). This value was previously defined but unused. This change may affect existing deployments that have populated this property.
- (Before/After)UpdateTableEvent is emitted for all table updates within a transaction.
- Added KMS options to Polaris CLI.
- Changed from Poetry to UV for Python package management.
- Exclude KMS policies when KMS is not being used for S3.
- Improved default KMS permission handling to better distinguish read-only and read-write access.

### Deprecations

- The configuration option `polaris.rate-limiter.token-bucket.window` is no longer supported and should be removed.
- `PolarisConfigurationStore` has been deprecated for removal.

### Fixes

- Fixed error propagation in drop operations (`dropTable`, `dropView`, `dropNamespace`). Server errors now return appropriate HTTP status codes based on persistence result instead of always returning NotFound
- Enable non-AWS STS role ARNs
- Helm chart: fixed a bug that prevented CORS settings to be properly applied. A new setting `cors.enabled` has been introduced in the chart as part of the fix.

## [1.3.0-incubating]

### Highlights

- Support for [Iceberg Metrics Reporting] has been introduced in Polaris. Out of the box, metrics can
  be printed to the logs by setting the `org.apache.polaris.service.reporting` logger level to `INFO` (it's
  set to `OFF` by default). Custom reporters can be implemented and configured to send metrics to
  external systems for further analysis and monitoring.
- Support for [Open Policy Agent (OPA)] integration has been added to Polaris. This enables delegating
  authorization decisions to external policy decision points, allowing organizations to centralize
  policy management and implement complex authorization rules. OPA integration can be enabled by setting
  `polaris.authorization.type=opa` in the Polaris configuration.

### Upgrade notes

- The legacy management endpoints at `/metrics` and `/healthcheck` have been removed. Please use the
  standard management endpoints at `/q/metrics` and `/q/health` instead.

### Breaking changes

- The EclipseLink Persistence implementation has been completely removed.
- The default request ID header name has changed from `Polaris-Request-Id` to `X-Request-ID`.

### New Features

- Added `--no-sts` flag to CLI to support S3-compatible storage systems that do not have Security Token Service available.
- Support credential vending for federated catalogs. `ALLOW_FEDERATED_CATALOGS_CREDENTIAL_VENDING` (default: true) was added to toggle this feature.
- Enhanced catalog federation with SigV4 authentication support, additional authentication types for credential vending, and location-based access restrictions to block credential vending for remote tables outside allowed location lists.

### Changes

- `client.region` is no longer considered a "credential" property (related to Iceberg REST Catalog API).
- Relaxed the requirements for S3 storage's ARN to allow Polaris to connect to more non-AWS S3 storage appliances. 
- Added checksum to helm deployment so that it will restart when the configmap has changed.
- Generic Table is no longer in beta and is generally-available.
- Added Windows support for Python client.

## [1.2.0-incubating]

### Upgrade Notes

- Amazon RDS plugin enabled, this allows polaris to connect to AWS Aurora PostgreSQL using IAM authentication.

### Breaking changes

- Python3.9 support will be dropped due to EOL

### New Features

- Added a finer grained authorization model for UpdateTable requests. Existing privileges continue to work for granting UpdateTable, such as `TABLE_WRITE_PROPERTIES`.
  However, you can now instead grant privileges just for specific operations, such as `TABLE_ADD_SNAPSHOT`
- Added a Management API endpoint to reset principal credentials, controlled by the `ENABLE_CREDENTIAL_RESET` (default: true) feature flag.
- The `ENABLE_SUB_CATALOG_RBAC_FOR_FEDERATED_CATALOGS` was added to support sub-catalog (initially namespace and table) RBAC for federated catalogs.
  The setting can be configured on a per-catalog basis by setting the catalog property: `polaris.config.enable-sub-catalog-rbac-for-federated-catalogs`.
  The realm-level feature flag `ALLOW_SETTING_SUB_CATALOG_RBAC_FOR_FEDERATED_CATALOGS` (default: true) controls whether this functionality can be enabled or modified at the catalog level.
- Added support for S3-compatible storage that does not have STS (use `stsUnavailable: true` in catalog storage configuration)
- Python client: added support for custom realm and header
- Python client: added support for policy management

### Changes

- The following APIs will now return the newly-created objects as part of the successful 201 response: createCatalog, createPrincipalRole, createCatalogRole. 

### Deprecations

- The property `polaris.active-roles-provider.type` is deprecated and has no effect anymore.
- The EclipseLink Persistence implementation has been deprecated since 1.0.0 and will be completely removed
  in 1.3.0 or in 2.0.0 (whichever happens earlier).
- The legacy management endpoints at `/metrics` and `/healthcheck` have been deprecated in 1.2.0 and will be
  completely removed in 1.3.0 or in 2.0.0 (whichever happens earlier). Please use the standard management
  endpoints at `/q/metrics` and `/q/health` instead.

### Fixes

- Fixed incorrect Azure expires at field for the credentials refresh response, leading to client failure via #2633

## [1.1.0-incubating]

Apache Polaris 1.1.0-incubating was released on September 19th, 2025.

- **Highlights**
  - **HMS Federation Support**: Added support for Hive Metastore (HMS) federation, enabling integration with existing Hive metastores.
  - **Modularized Federation**: Introduced modularized federation architecture to support multiple catalog types and improve extensibility.
  - **External Authentication**: Added comprehensive support for external identity providers including Keycloak integration and Helm chart configuration options.
  - **Python Client Distribution**: The Python client is now packaged and distributed as a proper Python package for easier installation and usage.
  - **Catalog Federation CLI**: Extended the CLI with support for managing federated catalogs, making it easier to configure and operate catalog federation.
  - **MinIO**: Added MinIO integration support with comprehensive getting started documentation.
- **New features**
  - Added Catalog configuration for S3 and STS endpoints. This also allows using non-AWS S3 implementations.
  - The realm-level feature flag `ALLOW_SETTING_S3_ENDPOINTS` (default: true) may be used to disable this
    functionality.
  - The `IMPLICIT` authentication type enables users to create federated catalogs without explicitly
    providing authentication parameters to Polaris. When the authentication type is set to `IMPLICIT`,
    the authentication parameters are picked from the environment or configuration files.
  - The `DEFAULT_LOCATION_OBJECT_STORAGE_PREFIX_ENABLED` feature was added to support placing tables
    at locations that better optimize for object storage.
  - The `LIST_PAGINATION_ENABLED` (default: false) feature flag can be used to enable pagination
    in the Iceberg REST Catalog API.
  - The Helm chart now supports Pod Disruption Budgets (PDBs) for Polaris components. This allows users to define
    the minimum number of pods that must be available during voluntary disruptions, such as node maintenance.
  - Feature configuration `PURGE_VIEW_METADATA_ON_DROP` was added to allow dropping views without purging their metadata files.
  - Introduced S3 path-style access support for improved compatibility with S3-compatible storage systems.
  - Enhanced Python client with integration tests and improved error handling.
  - Introduced extensible pagination token implementation for better API performance.
  - Added support for `s3a` scheme in addition to existing S3 schemes.
  - Enhanced Helm chart with support for external authentication configuration and relational JDBC backend options.
  - Added comprehensive diagnostics and monitoring capabilities throughout the system.
  - Introduced bootstrap command options to specify custom schema files for database initialization.
  - Added refresh credentials endpoint configuration to LoadTableResponse for AWS, Azure, and GCP. Enabling
    automatic storage credential refresh per table on the client side. Java client version >= 1.8.0 is required.
    The endpoint path is always returned when using vended credentials, but clients must enable the
    refresh-credentials flag for the desired storage provider.
  - Added a Management API endpoint to reset principal credentials, controlled by the `ENABLE_CREDENTIAL_RESET` (default: true) feature flag.
- **Changes**
  - Polaris Management API clients must be prepared to deal with new attributes in `AwsStorageConfigInfo` objects.
  - S3 configuration property role-ARN is no longer mandatory.
- **Breaking changes**
  - Helm chart: the default value of the `authentication.tokenBroker.secret.symmetricKey.secretKey` property has changed
      from `symmetric.pem` to `symmetric.key`.
  - For migrations from 1.0.x to 1.1.x, users using JDBC persistence and wanting to continue using v1 schema, must ensure that they,
    run following SQL statement under `POLARIS_SCHEMA` to make sure version table exists:
      ```sql
    CREATE TABLE IF NOT EXISTS version (
         version_key TEXT PRIMARY KEY,
         version_value INTEGER NOT NULL
      );
      INSERT INTO version (version_key, version_value)
        VALUES ('version', 1)
      ON CONFLICT (version_key) DO UPDATE
                              SET version_value = EXCLUDED.version_value;
      COMMENT ON TABLE version IS 'the version of the JDBC schema in use';
    
    ALTER TABLE polaris_schema.entities ADD COLUMN IF NOT EXISTS location_without_scheme TEXT;
    ```
    - Please don't enable [OPTIMIZED_SIBLING_CHECK](https://github.com/apache/polaris/blob/740993963cb41c2c1b4638be5e04dd00f1263c98/polaris-core/src/main/java/org/apache/polaris/core/config/FeatureConfiguration.java#L346) feature configuration, once the above SQL statements are run. As it may lead to incorrect behavior, due to missing data for location_without_scheme column.
- **Deprecations**
  - The property `polaris.active-roles-provider.type` is deprecated for removal.
  - The `ActiveRolesProvider` interface is deprecated for removal.

## [1.0.1-incubating]

Apache Polaris 1.0.1-incubating was released on August 16th, 2025. It’s a maintenance release on the 1.0.0 release fixing a couple of issues on the Helm Chart:

- remove db-kind in Helm Chart
- add relational-jdbc to helm

## [1.0.0-incubating]

Apache Polaris 1.0.0-incubating was released on July 9th, 2025.

- **Highlights**
  - First release ready for real-world workloads after the public beta 0.9.0 
  - **Binary distribution** – first release with single downloadable .tgz or .zip artifact. 
  - **Helm Chart** – debut of an official Helm chart for seamless Kubernetes deployment 
- **New features & enhancements**
  - **Policy Store** — persistence with schema evolution, built‑in TMS policies (Data compaction, Snapshot expiry, etc) and REST CRUD endpoints 
  - **Postgres JDBC persistence** — native JDBC backend with robust support for concurrent changes. 
  - **Rollback Compaction on Conflicts** - makes Polaris smarter, to revert the compaction commits in case of crunch to let the writers who are actually adding or removing the data to the table succeed. In a sense treating compaction as always a lower priority process. 
  - **Enhanced runtime** — new runtime powered by Quarkus delivers out‑of‑the‑box Kubernetes readiness, quick startup, OIDC integration, and many other benefits. Polaris server and admin tool are now using Quarkus as a runtime framework. 
  - **HTTP caching via ETag** — the loadTable endpoint supports ETag, reducing bandwidth and improving perceived latency 
  - **Support for external identity providers (IdP)** — Polaris can now be its own IdP, delegate to an external IdP, or both 
  - **Snapshot filtering** – clients can choose to load only referenced snapshots 
  - **Catalog Federation (experimental)** – federate requests to an external Iceberg REST or Hadoop Catalog 
  - **Generic Tables (experimental)** — serve multiple table formats besides Iceberg tables; initial Spark 3.5 plugin supports Delta Lake 
  - **Event Listener framework (experimental)** — subscribe to catalog events (AfterTableCommitedEvent, BeforeViewCommitedEvent, etc)
- **Notable bug fixes**
  - **CLI and Python Client improvements** – Support for new features, CLI repair, changes to the update subcommand, and various fixes 
  - **Safe configurations** – Catalog-level Polaris configurations follow a strict naming convention to avoid name clashes with user-provided configuration entries. Legacy Polaris configuration names are still supported in 1.0 to allow existing deployments to migrate without rush. 
  - **TableOperations optimizations** – Changes to BasePolarisTableOperations result in less traffic to object storage during commits 
  - **Bounded entity cache** – The entity cache is now more memory-aware and less likely to lead to OOMs 
  - **Bootstrapping fixes** – Users can more easily bootstrap a new realm. Root credentials can be provided by the user or generated by Polaris (and returned to the user). 
- **Breaking changes**
  - **Server Configuration** – The format used to configure the Polaris service in 0.9 has changed with the migration to Quarkus and changes to configurations 
  - **Bootstrap Flow** – The bootstrap flow used in 0.9 has changed with the migration to Quarkus and the new admin tool

## [0.9.0-incubating]

Apache Polaris 0.9.0 was released on March 11, 2025 as the first Polaris release. Only the source distribution is available for this release.

[Unreleased]: https://github.com/apache/polaris/compare/apache-polaris-1.10.0...HEAD
[1.10.0]: https://github.com/apache/polaris/compare/apache-polaris-1.9.0...apache-polaris-1.10.0
[1.9.0]: https://github.com/apache/polaris/compare/apache-polaris-1.8.0...apache-polaris-1.9.0
[1.8.0]: https://github.com/apache/polaris/compare/apache-polaris-1.7.0...apache-polaris-1.8.0
[1.7.0]: https://github.com/apache/polaris/compare/apache-polaris-1.6.0...apache-polaris-1.7.0
[1.6.0]: https://github.com/apache/polaris/compare/apache-polaris-1.5.0...apache-polaris-1.6.0
[1.5.0]: https://github.com/apache/polaris/compare/apache-polaris-1.4.0...apache-polaris-1.5.0
[1.4.0]: https://github.com/apache/polaris/compare/apache-polaris-1.3.0-incubating...apache-polaris-1.4.0
[1.3.0-incubating]: https://github.com/apache/polaris/compare/apache-polaris-1.2.0-incubating...apache-polaris-1.3.0-incubating
[1.2.0-incubating]: https://github.com/apache/polaris/compare/apache-polaris-1.1.0-incubating...apache-polaris-1.2.0-incubating
[1.1.0-incubating]: https://github.com/apache/polaris/compare/apache-polaris-1.0.1-incubating...apache-polaris-1.1.0-incubating
[1.0.1-incubating]: https://github.com/apache/polaris/compare/apache-polaris-1.0.0-incubating...apache-polaris-1.0.1-incubating
[1.0.0-incubating]: https://github.com/apache/polaris/compare/apache-polaris-0.9.0-incubating...apache-polaris-1.0.0-incubating
[Relational JDBC metastore documentation]:https://polaris.apache.org/releases/latest/metastores/relational-jdbc/#schema-upgrades
[0.9.0-incubating]: https://github.com/apache/polaris/commits/apache-polaris-0.9.0-incubating
[Open Policy Agent (OPA)]: https://www.openpolicyagent.org/
[Iceberg Metrics Reporting]: https://iceberg.apache.org/docs/latest/metrics-reporting/
[Apache Ranger Authorization]: https://ranger.apache.org/
