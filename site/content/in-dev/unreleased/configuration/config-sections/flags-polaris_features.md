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
title: flags-polaris_features
build:
  list: never
  render: never
---

Feature configurations for Polaris. These are stable, user-facing settings.

##### `polaris.features."ADD_TRAILING_SLASH_TO_LOCATION"`

Deprecated and ignored: Polaris always appends a trailing slash to table and namespace base locations. Retained so existing configuration remains accepted rather than rejected.

- **Type:** `Boolean`
- **Default:** `true`
- **Catalog Config:** `polaris.config.add-trailing-slash-to-location`

---

##### `polaris.features."ALLOW_CLIENT_SPECIFIED_TABLE_LOCATION"`

If set to true (the default), Polaris honors a `location` (and the `write.data.path` / `write.metadata.path` properties) explicitly supplied in a create or update request, subject to the usual structured-location, allowed-location, metadata-location, and overlap validation. If set to false, such requests are rejected, regardless of the other location compatibility flags. This setting does not apply to federated catalogs.

- **Type:** `Boolean`
- **Default:** `true`
- **Catalog Config:** `polaris.config.allow.client-specified.table.location`

---

##### `polaris.features."ALLOW_DROPPING_NON_EMPTY_PASSTHROUGH_FACADE_CATALOG"`

If enabled, allow dropping a passthrough-facade catalog even if it contains namespaces or tables. passthrough-facade catalogs may contain leftover entities when syncing with source catalog. In the short term these entities will be ignored, in the long term there will be method/background job to clean them up.

- **Type:** `Boolean`
- **Default:** `false`
- **Catalog Config:** `polaris.config.allow-dropping-non-empty-passthrough-facade-catalog`

---

##### `polaris.features."ALLOW_EXTERNAL_CATALOG_CREDENTIAL_VENDING"`

If set to true, allow credential vending for external catalogs.

- **Type:** `Boolean`
- **Default:** `true`
- **Catalog Config:** `polaris.config.enable.credential.vending`

---

##### `polaris.features."ALLOW_EXTERNAL_METADATA_FILE_LOCATION"`

If set to true, Polaris allows metadata files to be located outside the table's default metadata directory. This relaxes the normal check that metadata stays under the table location and should only be used when metadata is intentionally stored in separately controlled locations.

- **Type:** `Boolean`
- **Default:** `false`
- **Catalog Config:** `polaris.config.allow.external.metadata.file.location`

---

##### `polaris.features."ALLOW_FEDERATED_CATALOGS_CREDENTIAL_VENDING"`

If set to true (default), allow credential vending for external catalogs. Note this requires ALLOW_EXTERNAL_CATALOG_CREDENTIAL_VENDING to be true first.

- **Type:** `Boolean`
- **Default:** `true`
- **Catalog Config:** `polaris.config.allow-federated-catalogs-credential-vending`

---

##### `polaris.features."ALLOW_INSECURE_STORAGE_TYPES"`

Allow usage of FileIO implementations that are considered insecure. Enabling this setting may expose the service to possibly severe security risks! This should only be set to 'true' for tests!

- **Type:** `Boolean`
- **Default:** `false`

---

##### `polaris.features."ALLOW_NAMESPACE_CUSTOM_LOCATION"`

If set to true, allow namespaces with completely arbitrary locations. This should not affect credential vending.

- **Type:** `Boolean`
- **Default:** `false`
- **Catalog Config:** `polaris.config.namespace-custom-location.enabled`

---

##### `polaris.features."ALLOW_NAMESPACE_LOCATION_OVERLAP"`

If set to true, allow one namespace's location to reside within another namespace's location. This is only enforced within a parent catalog or namespace.

- **Type:** `Boolean`
- **Default:** `false`

---

##### `polaris.features."ALLOW_OPTIMIZED_SIBLING_CHECK"`

When set to true, Polaris permits OPTIMIZED_SIBLING_CHECK to be enabled after explicit operator acknowledgment. Only acknowledge this when the realm has the required index and backfill state; enabling the check in previously used realms without that state may lead to incorrect overlap validation. This flag is temporary and will be removed when Polaris can backfill the required data automatically.

- **Type:** `Boolean`
- **Default:** `false`

---

##### `polaris.features."ALLOW_OVERLAPPING_CATALOG_URLS"`

If set to true, allows catalog URLs to overlap.

- **Type:** `Boolean`
- **Default:** `false`

---

##### `polaris.features."ALLOW_SETTING_S3_ENDPOINTS"`

If set to true (default), Polaris will permit S3 storage configurations to have custom endpoints, and SigV4 connection configurations to set a custom STS endpoint used for credential vending. If set to false, Polaris will reject catalog create and update requests for catalogs that have S3 endpoint properties (endpoint, endpointInternal or stsEndpoint), a SigV4 connection STS endpoint, or STS disabled (stsUnavailable). This also applies to updates that do not change those settings.

- **Type:** `Boolean`
- **Default:** `true`

---

##### `polaris.features."ALLOW_SETTING_SUB_CATALOG_RBAC_FOR_FEDERATED_CATALOGS"`

If set to true (default), Polaris will allow setting or changing catalog property polaris.config.enable-sub-catalog-rbac-for-federated-catalogs. If set to false, Polaris will disallow setting or changing the above catalog property

- **Type:** `Boolean`
- **Default:** `true`

---

##### `polaris.features."ALLOW_SPECIFYING_FILE_IO_IMPL"`

Config key for whether to allow setting the FILE_IO_IMPL using catalog properties. Must only be enabled in dev/test environments, should not be in production systems.

- **Type:** `Boolean`
- **Default:** `false`

---

##### `polaris.features."ALLOW_TABLE_LOCATION_OVERLAP"`

If set to true, Polaris allows table or view locations to overlap existing table or namespace locations. This disables Polaris location-overlap protection for table-like objects in the catalog and should only be used for compatibility cases where storage isolation is enforced outside Polaris.

- **Type:** `Boolean`
- **Default:** `false`
- **Catalog Config:** `polaris.config.allow.overlapping.table.location`

---

##### `polaris.features."ALLOW_UNRESTRICTED_STORAGE_CONFIG_ROLE_CHANGES"`

If set to true, allows unrestricted changes to storage configuration role properties when updating a catalog, including changing the role ARN, external ID, or Azure tenant ID. When false (default), the external ID and Azure tenant ID cannot change, including from unset to a value. The AWS account ID comes from the role ARN, so the role ARN can only change within the same account and cannot be added or removed.

- **Type:** `Boolean`
- **Default:** `false`

---

##### `polaris.features."ALLOW_UNSTRUCTURED_TABLE_LOCATION"`

If set to true, Polaris allows caller-specified table and view locations outside the structured namespace layout. This removes the default constraint that confines new table locations to the parent namespace location. Allowed-location validation still applies, but this should only be enabled for catalogs that must support externally managed or migrated table locations.

- **Type:** `Boolean`
- **Default:** `false`
- **Catalog Config:** `polaris.config.allow.unstructured.table.location`

---

##### `polaris.features."ALLOW_WILDCARD_LOCATION"`

Indicates whether asterisks ('*') in configured allowed locations are processed as meaning 'any location'. If enabled and '*' is present in an allowed-locations list, Polaris accepts every requested location. This removes the normal location allowlist boundary and should only be used for tightly controlled compatibility or test scenarios.

- **Type:** `Boolean`
- **Default:** `false`

---

##### `polaris.features."AZURE_RETRY_COUNT"`

Number of retry attempts for Azure API requests. Uses exponential backoff with jitter to handle transient failures.

- **Type:** `Integer`
- **Default:** `3`

---

##### `polaris.features."AZURE_RETRY_DELAY_MILLIS"`

Initial delay in milliseconds before first retry for Azure API requests. Delay doubles with each retry (exponential backoff).

- **Type:** `Integer`
- **Default:** `2000`

---

##### `polaris.features."AZURE_RETRY_JITTER_FACTOR"`

Jitter factor (0.0 to 1.0) applied to retry delays for Azure API requests. The jitter is applied as a random percentage of the computed exponential backoff delay. For example, 0.5 means up to 50% random jitter will be added to each retry delay. Helps prevent thundering herd when multiple requests fail simultaneously.

- **Type:** `Double`
- **Default:** `0.5`

---

##### `polaris.features."AZURE_TIMEOUT_MILLIS"`

Timeout in milliseconds for Azure API requests. Prevents indefinite blocking when Azure endpoints are slow or unresponsive. Used internally by Azure storage integration for credential vending and other operations.

- **Type:** `Integer`
- **Default:** `15000`

---

##### `polaris.features."CLEANUP_ON_CATALOG_DROP"`

If set to true, clean up data when a catalog is dropped

- **Type:** `Boolean`
- **Default:** `false`
- **Catalog Config:** `polaris.config.cleanup.on.catalog.drop`

---

##### `polaris.features."CLEANUP_ON_NAMESPACE_DROP"`

If set to true, clean up data when a namespace is dropped

- **Type:** `Boolean`
- **Default:** `false`
- **Catalog Config:** `polaris.config.cleanup.on.namespace.drop`

---

##### `polaris.features."DEFAULT_LOCATION_OBJECT_STORAGE_PREFIX_ENABLED"`

When enabled, Iceberg tables and views created without a location specified will have a prefix applied to the location within the catalog's base location, rather than a location directly inside the parent namespace. Note that this requires ALLOW_UNSTRUCTURED_TABLE_LOCATION to be enabled, but with OPTIMIZED_SIBLING_CHECK enabled it is still possible to enforce the uniqueness of table locations within a catalog.

- **Type:** `Boolean`
- **Default:** `false`
- **Catalog Config:** `polaris.config.default-table-location-object-storage-prefix.enabled`

---

##### `polaris.features."DEFAULT_UNIQUE_TABLE_LOCATION_ENABLED"`

When enabled, a managed location generated for a table or view created without an explicit location is given a unique, unpredictable suffix, so that no two tables share a path prefix. When disabled (the default), the generated location is the legacy `<namespace location>/<table name>` form.

- **Type:** `Boolean`
- **Default:** `false`
- **Catalog Config:** `polaris.config.default-unique-table-location.enabled`

---

##### `polaris.features."DROP_WITH_PURGE_ENABLED"`

If set to true, allows Iceberg tables to be dropped with the purge parameter set to true.

- **Type:** `Boolean`
- **Default:** `false`
- **Catalog Config:** `polaris.config.drop-with-purge.enabled`

---

##### `polaris.features."ENABLE_CATALOG_FEDERATION"`

If true, allows creating and using ExternalCatalogs containing ConnectionConfigInfos to perform federation to remote catalogs.

- **Type:** `Boolean`
- **Default:** `false`

---

##### `polaris.features."ENABLE_CREDENTIAL_RESET"`

Flag to enable or disable the API to reset principal credentials. Defaults to enabled, but service providers may want to disable it.

- **Type:** `Boolean`
- **Default:** `true`

---

##### `polaris.features."ENABLE_ENTITY_LEVEL_LIST_FILTERING"`

When true, listNamespaces, listTables and listViews no longer return 403 to a caller who lacks the matching *_LIST privilege on the parent. Instead, the caller receives only the children it has access to. Under the built-in RBAC authorizer, a child is accessible if the caller holds *_READ_PROPERTIES (or a stronger privilege that implies it, such as TABLE_READ_DATA for tables) on the child or one of its parents. Callers holding *_LIST on the parent are unaffected and still see every child. When false (default), callers without *_LIST on the parent receive a 403.

- **Type:** `Boolean`
- **Default:** `false`
- **Catalog Config:** `polaris.config.enable-entity-level-list-filtering`

---

##### `polaris.features."ENABLE_FINE_GRAINED_UPDATE_TABLE_PRIVILEGES"`

When true, enables finer grained update table privileges which are passed to the authorizer for update table operations

- **Type:** `Boolean`
- **Default:** `true`
- **Catalog Config:** `polaris.config.enable-fine-grained-update-table-privileges`

---

##### `polaris.features."ENABLE_GENERIC_TABLES"`

If true, the generic-tables endpoints are enabled

- **Type:** `Boolean`
- **Default:** `true`

---

##### `polaris.features."ENABLE_OPENLINEAGE_INGEST"`

If true, the OpenLineage ingest endpoints are enabled and advertised to clients in the catalog configuration response during endpoint discovery. If false, the endpoints return 501 Not Implemented and are not advertised. The routes are always mounted when the OpenLineage extension is assembled into the server; this flag is the runtime switch that turns the feature on or off. This is an experimental feature: the API is under active development and may change in a backward-incompatible way. The bundled ingest provider accepts and discards every event, so nothing is stored or forwarded. It is disabled by default.

- **Type:** `Boolean`
- **Default:** `false`

---

##### `polaris.features."ENABLE_POLICY_STORE"`

If true, the policy-store endpoints are enabled

- **Type:** `Boolean`
- **Default:** `true`

---

##### `polaris.features."ENABLE_SEMANTIC_MODELS"`

If true, the semantic-model (Apache Ossie) endpoints are enabled. This is a beta feature: the API is under active development and may change in a backward-incompatible way. It is disabled by default; enable it with caution and report any issues encountered.

- **Type:** `Boolean`
- **Default:** `false`

---

##### `polaris.features."ENABLE_SUB_CATALOG_RBAC_FOR_FEDERATED_CATALOGS"`

When enabled, allows RBAC operations to create synthetic entities for entities in federated catalogs that don't exist in the local metastore.

- **Type:** `Boolean`
- **Default:** `false`
- **Catalog Config:** `polaris.config.enable-sub-catalog-rbac-for-federated-catalogs`

---

##### `polaris.features."ENFORCE_CATALOG_CONFIG_AUTHORIZATION"`

When true, Iceberg REST GET /v1/config requires CATALOG_READ_CONFIG (or a catalog-level privilege that subsumes it); unauthorized callers get 403. Namespace- or table-scoped grants are not enough; grant CATALOG_READ_CONFIG on the catalog. When false (default), the endpoint is not authorization-gated so upgrades do not 403 bootstrap. Enable after granting CATALOG_READ_CONFIG (or catalog-level content privileges) and after updating Ranger/OPA policies for GET_CATALOG_CONFIG. Ranger maps GET_CATALOG_CONFIG to catalog-config-read; catalog-properties-read implies catalog-config-read. Ranger operators must re-import polaris-ranger-servicedef.json (PUT the service definition) so the new access type exists in Ranger Admin; a Polaris upgrade does not update Ranger Admin. This flag is temporary. The default will not flip until client-facing catalog configuration is defined. A production-readiness warning is emitted while the flag remains false only when a realm uses the internal Polaris authorizer (`polaris.authorization.authorizer.type=internal`).

- **Type:** `Boolean`
- **Default:** `false`

---

##### `polaris.features."ENFORCE_PRINCIPAL_CREDENTIAL_ROTATION_REQUIRED_CHECKING"`

If set to true, require that principals must rotate their credentials before being used for anything else.

- **Type:** `Boolean`
- **Default:** `false`

---

##### `polaris.features."ENTITY_CACHE_SOFT_VALUES"`

Whether or not to use soft values in the entity cache

- **Type:** `Boolean`
- **Default:** `false`

---

##### `polaris.features."ENTITY_CACHE_WEIGHER_TARGET"`

The maximum weight for the entity cache. Weights approximate the size in bytes of the cached entities and of their grant records, so the default corresponds to roughly 100 MiB of entity data. This is a heuristic: actual heap usage is higher than the configured weight, and fine-tuning requires experimentation in the specific deployment environment.

- **Type:** `Long`
- **Default:** `104857600`

---

##### `polaris.features."GCS_HNS_PARENT_FOLDER_CREATION_ENABLED"`

Enables support for GCS buckets with hierarchical namespace (HNS). When true, vended GCS write credentials also cover the folders/ prefix of each write location, and before vending them Polaris creates the missing parent folders of each write location, using the identity it downscopes from, within a total time limit of 10 seconds. Polaris does not detect HNS, so this applies to every GCS bucket in the realm; buckets without HNS reject the folder requests, and a failure never blocks vending. The folders/ clauses count against Google's 2,048-character limit on access boundary conditions. When false (the default), vended credentials have no folders/ clause, and writes that create folders on HNS buckets fail. This flag is in beta: it is expected to be replaced by a per-catalog setting in the GCS storage configuration and removed in a future release.

- **Type:** `Boolean`
- **Default:** `false`

---

##### `polaris.features."GCS_PRINCIPAL_ATTRIBUTION_ENABLED"`

Enables GCS principal attribution via Workload Identity Federation. When true, credential vending chains a catalog-signed JWT through an STS token exchange and service-account impersonation so the Polaris principal appears in GCS Data Access audit logs (serviceAccountDelegationInfo.principalSubject). Requires GCS_PRINCIPAL_ATTRIBUTION_WIF_AUDIENCE, GCS_PRINCIPAL_ATTRIBUTION_TOKEN_ISSUER, and GCS_PRINCIPAL_ATTRIBUTION_SIGNING_KEY_FILE to also be set; a missing required value is a fatal configuration error. Also requires a gcpServiceAccount on the catalog StorageConfiguration. Default: false (attribution disabled).

- **Type:** `Boolean`
- **Default:** `false`

---

##### `polaris.features."GCS_PRINCIPAL_ATTRIBUTION_SIGNING_KEY_FILE"`

Filesystem path to the PKCS#8 PEM RSA private key used to sign GCS attribution JWTs (RS256). The corresponding public key must be published in the Workload Identity Pool provider's uploaded JWKS. Required when GCS_PRINCIPAL_ATTRIBUTION_ENABLED=true; ignored otherwise.

- **Type:** `String`
- **Default:** ``

---

##### `polaris.features."GCS_PRINCIPAL_ATTRIBUTION_SIGNING_KEY_ID"`

Key ID (kid) written into the header of GCS attribution JWTs so the Workload Identity Pool provider can select the right public key from its JWKS during key rotation (when the JWKS holds both the old and new keys). Must match the kid of the JWKS entry for the configured signing key. Empty omits the header (only safe with a single-key JWKS).

- **Type:** `String`
- **Default:** ``

---

##### `polaris.features."GCS_PRINCIPAL_ATTRIBUTION_TOKEN_ISSUER"`

Issuer (iss claim) of catalog-minted GCS attribution JWTs; must match the issuer configured on the Workload Identity Pool OIDC provider. The provider verifies signatures against its uploaded JWKS, so no public discovery endpoint is required. Required when GCS_PRINCIPAL_ATTRIBUTION_ENABLED=true; ignored otherwise.

- **Type:** `String`
- **Default:** ``

---

##### `polaris.features."GCS_PRINCIPAL_ATTRIBUTION_WIF_AUDIENCE"`

Full resource name of the Workload Identity Pool provider used for GCS principal attribution, e.g. //iam.googleapis.com/projects/<num>/locations/global/workloadIdentityPools/<pool>/providers/<provider>. Used as both the attribution JWT 'aud' claim and the STS token-exchange audience. Required when GCS_PRINCIPAL_ATTRIBUTION_ENABLED=true; ignored otherwise.

- **Type:** `String`
- **Default:** ``

---

##### `polaris.features."ICEBERG_COMMIT_MAX_RETRIES"`

The max number of times to try committing to an Iceberg table

- **Type:** `Integer`
- **Default:** `4`
- **Catalog Config:** `polaris.config.iceberg-commit-max-retries`

---

##### `polaris.features."ICEBERG_ROLLBACK_COMPACTION_ON_CONFLICTS"`

Rollback replace snapshots created by compaction which have polaris.internal.conflict-resolution.by-operation-type.replace property set to rollback in their snapshot summary

- **Type:** `Boolean`
- **Default:** `false`
- **Catalog Config:** `polaris.config.rollback.compaction.on-conflicts.enabled`

---

##### `polaris.features."INCLUDE_PRINCIPAL_NAME_IN_SUBSCOPED_CREDENTIAL"`

If set to true, principal name will be included in temporary subscoped credentials. Currently only AWS credentials are supported for which session name of the generated credentials will look like 'polaris-<principal>' rather than simple 'polaris'. Note that enabling this feature leads to degradation in temporary credential caching as catalog will no longer be able to reuse credentials for multiple principals.

- **Type:** `Boolean`
- **Default:** `false`

---

##### `polaris.features."LIST_PAGINATION_ENABLED"`

If set to true, pagination for APIs like listTables is enabled.

- **Type:** `Boolean`
- **Default:** `true`
- **Catalog Config:** `polaris.config.list-pagination-enabled`

---

##### `polaris.features."LIST_PAGINATION_MAX_PAGE_SIZE"`

The largest page size a client may request for APIs like listTables. Larger requested page sizes are reduced to this value. The Iceberg REST specification treats the requested page size as an upper bound. For local catalogs this takes effect only when LIST_PAGINATION_ENABLED is true; with pagination disabled the requested page size is ignored and the full result set is returned. For federated catalogs it always applies, because Polaris paginates those listings itself. Values <= 0 mean unlimited (no max page size enforced), which is the default. A request that supplies neither pageToken nor pageSize asks for the complete listing, so when the result does not fit the maximum it is rejected rather than truncated and answered with a continuation token. An empty pageToken starts a paginated listing and is capped like any other paginated request.

- **Type:** `Integer`
- **Default:** `-1`
- **Catalog Config:** `polaris.config.list-pagination-max-page-size`

---

##### `polaris.features."MAX_METADATA_REFRESH_RETRIES"`

How many times to retry refreshing metadata when the previous error was retryable

- **Type:** `Integer`
- **Default:** `2`

---

##### `polaris.features."METRICS_QUERY_DEFAULT_PAGE_SIZE"`

The page size used by the metrics reports query API when a request supplies neither a pageToken nor a pageSize. The metrics query API always paginates; it ignores LIST_PAGINATION_ENABLED. Values below 1 are treated as 1.

- **Type:** `Integer`
- **Default:** `100`

---

##### `polaris.features."METRICS_QUERY_DEFAULT_TIME_WINDOW_DAYS"`

The time window, in days, applied by the metrics reports query API when a request omits timestampFrom. The window ends at timestampTo, or at the current time when timestampTo is also omitted. Values below 1 are treated as 1.

- **Type:** `Integer`
- **Default:** `7`

---

##### `polaris.features."METRICS_QUERY_MAX_OBJECTS"`

The maximum number of entries allowed in the objects list of a single metrics reports query. Each entry selects one table, optionally restricted to one snapshot, so this also bounds the number of table/snapshot selectors sent to the metrics backend. Requests above the limit are rejected with a 400.

- **Type:** `Integer`
- **Default:** `100`

---

##### `polaris.features."METRICS_QUERY_MAX_PAGE_SIZE"`

The largest page size a client may request from the metrics reports query API. Larger requested page sizes are reduced to this value. Values below 1 are treated as 1.

- **Type:** `Integer`
- **Default:** `1000`

---

##### `polaris.features."OPTIMIZED_SIBLING_CHECK"`

When set, Polaris uses an index to check overlap against base locations of tables, views, and namespaces across the catalog. If ALLOW_UNSTRUCTURED_TABLE_LOCATION is enabled (or the catalog is external), siblings are still listed when the index finds no conflict, to check sibling tables' write.data.path and write.metadata.path properties. Only enable it when the required index and backfill state is known to be correct. Locations written by Polaris always end with a slash; locations stored by older versions without one are still handled. Supported by the JDBC and NoSQL metastore implementations.

- **Type:** `Boolean`
- **Default:** `false`

---

##### `polaris.features."POLARIS_TASK_TIMEOUT_MILLIS"`

Polaris task expiry timeout (milliseconds). Older unfinished tasks may not be processed.

- **Type:** `Long`
- **Default:** `300000`

---

##### `polaris.features."PURGE_VIEW_METADATA_ON_DROP"`

If set to true, Polaris will attempt to delete view metadata files when a view is dropped.

- **Type:** `Boolean`
- **Default:** `true`
- **Catalog Config:** `polaris.config.purge-view-metadata-on-drop`

---

##### `polaris.features."RESOLVE_CREDENTIALS_BY_STORAGE_NAME"`

If set to true, resolve AWS and Azure credentials based on the storageName field of the storage configuration. When disabled, the default credentials are used for all storages.

- **Type:** `Boolean`
- **Default:** `false`

---

##### `polaris.features."SESSION_NAME_FIELDS_IN_SUBSCOPED_CREDENTIAL"`

Ordered list of fields to include in the session name during credential vending. Applies to systems that support session-based sub-scoped credentials (e.g. S3 with STS). Fields are joined with '-' and prefixed with 'p-' by default. The result is truncated to 64 characters (the AWS STS session name limit); budget unused by a short field flows to subsequent fields. When empty (default), falls back to INCLUDE_PRINCIPAL_NAME_IN_SUBSCOPED_CREDENTIAL behaviour. Supported fields: realm, catalog, namespace, table, principal Field order is significant: fields appear in the session name in the order listed. Changing the order changes the session name structure and will affect CloudTrail queries. To customise the prefix, include a 'prefix-X' token (e.g. 'prefix-myorg' sets the prefix to 'myorg-'). Defaults to 'p-'. Example: ["realm","catalog","table","principal"] produces session names like 'p-acme-hr_catalog-employee-etl_writer' (truncated to 64 chars). Note: enabling this flag may reduce credential cache reuse when context-specific fields (e.g. table, namespace) are included, since credentials are keyed partly on session name.

- **Type:** `List<String>`
- **Default:** `[]`

---

##### `polaris.features."SESSION_TAGS_IN_SUBSCOPED_CREDENTIAL"`

A comma-separated list of fields to include as session tags in AWS STS AssumeRole requests for credential vending. These tags appear in CloudTrail events, enabling correlation between catalog operations and S3 data access. An empty list (default) disables session tags entirely. Requires the IAM role trust policy to allow sts:TagSession action. Supported fields: realm, catalog, namespace, table, principal, roles, trace_id Note: each additional field may contribute to AWS STS packed policy size (max 2048 characters). Fields with long values (e.g. deeply nested namespaces) can cause STS policy size limit errors. Choose only the fields needed for your CloudTrail correlation requirements. Tag values are sanitized to the STS charset and truncated to 256 characters, so they can differ from the corresponding entity names. The roles tag is a colon-separated list of activated principal role names. WARNING: Including 'trace_id' effectively eliminates credential cache reuse because every request has a unique trace ID. This may significantly increase latency and STS API costs.

- **Type:** `List<String>`
- **Default:** `[]`

---

##### `polaris.features."SKIP_CREDENTIAL_SUBSCOPING_INDIRECTION"`

Test/dev-only. If true, bypass credential subscoping entirely: FileIO falls back to the server's ambient credentials (pod IAM role, env vars, credential files). Intended for tests with fake storage paths (no real STS). NOT for production: those credentials are handed to every client, breaking defense-in-depth. For S3-compatible storage without STS, set stsUnavailable: true on the storage config instead.

- **Type:** `Boolean`
- **Default:** `false`

---

##### `polaris.features."STORAGE_CONFIGURATION_MAX_LOCATIONS"`

How many locations can be associated with a storage configuration, or -1 for unlimited locations

- **Type:** `Integer`
- **Default:** `-1`

---

##### `polaris.features."STORAGE_CREDENTIAL_CACHE_DURATION_SECONDS"`

How long to store storage credentials in the local cache. This should be less than STORAGE_CREDENTIAL_DURATION_SECONDS

- **Type:** `Integer`
- **Default:** `1800`

---

##### `polaris.features."STORAGE_CREDENTIAL_DURATION_SECONDS"`

Requested lifetime of vended storage credentials in seconds. Supported durations depend on the storage provider. For GCS, this sets the source token lifetime requested when impersonating a service account, up to one hour. Google determines the expiration of the downscoped token returned to clients.

- **Type:** `Integer`
- **Default:** `3600`

---

##### `polaris.features."SUPPORTED_CATALOG_CONNECTION_TYPES"`

The list of supported catalog connection types for federation

- **Type:** `List<String>`
- **Default:** `[ICEBERG_REST]`

---

##### `polaris.features."SUPPORTED_CATALOG_STORAGE_TYPES"`

The list of supported storage types for a catalog

- **Type:** `List<String>`
- **Default:** `[S3, AZURE, GCS]`
- **Catalog Config:** `polaris.config.supported.storage.types`

---

##### `polaris.features."SUPPORTED_EXTERNAL_CATALOG_AUTHENTICATION_TYPES"`

The list of supported authentication types for catalog federation

- **Type:** `List<String>`
- **Default:** `[OAUTH, BEARER, GCP, SIGV4]`

---

##### `polaris.features."SUPPORTED_S3_CREDENTIAL_VENDING_MECHANISMS"`

The credential vending mechanisms an S3 catalog in this realm may name explicitly. Names are case-sensitive and must match a mechanism's identifier exactly, for example STS. Apache Polaris supports STS, which is STS AssumeRole, and R2_LOCAL_SIGNING, which the Cloudflare R2 storage extension provides. A catalog that leaves credentialVendingMechanism empty uses the server's default mechanism and is always allowed. Realm-level only; catalog properties cannot widen it. Enforced at catalog create and update, and when the server builds the storage integration that vends credentials for a catalog. A listed mechanism with no implementation in this server is reported at startup and refused at catalog create and update and whenever a credential is vended for a catalog that names it.

- **Type:** `List<String>`
- **Default:** `[STS]`

---

##### `polaris.features."TABLE_METADATA_CLEANUP_BATCH_SIZE"`

Metadata batch size for tasks that clean up dropped tables' files.

- **Type:** `Integer`
- **Default:** `10`

---

##### `polaris.features."TABLE_OPERATIONS_MAKE_METADATA_CURRENT_ON_COMMIT"`

If true, BasePolarisTableOperations should mark the metadata that is passed into `commit` as current, and reuse it to skip a trip to object storage to re-construct the committed metadata again.

- **Type:** `Boolean`
- **Default:** `true`

---

##### `polaris.features."TABLE_SOFT_DELETE_ENABLED"`

If set to true, DROP TABLE without purge marks an INTERNAL Iceberg table as soft-deleted for a hold period instead of permanently removing it. Soft-deleted tables are hidden from Iceberg REST list/load/HEAD, the identifier stays reserved until permanent delete, and data files are not deleted. Default is false (hard DROP). DROP TABLE with purge remains an immediate permanent delete.

- **Type:** `Boolean`
- **Default:** `false`
- **Catalog Config:** `polaris.config.table-soft-delete.enabled`

---

##### `polaris.features."TABLE_SOFT_DELETE_HOLD_PERIOD"`

ISO-8601 duration to retain a soft-deleted Iceberg table before it becomes eligible for permanent delete. Used only when TABLE_SOFT_DELETE_ENABLED is true. Default is P7D (seven days). After the hold, run the Admin Tool expire-soft-deleted-tables command to permanently remove catalog state. List, create, and drop-namespace do not expire held tables. When the feature is off, this is a no-op.

- **Type:** `String`
- **Default:** `P7D`
- **Catalog Config:** `polaris.config.table-soft-delete.hold-period`

---

##### `polaris.features."TABLE_SOFT_DELETE_PURGE_DATA_ON_PERMANENT_DELETE"`

If set to true, permanent delete of a previously soft-deleted Iceberg table enqueues the existing entity-cleanup task so data and metadata files may be removed. Used only when TABLE_SOFT_DELETE_ENABLED is true. Default is false (catalog state is removed; files are left in place).

- **Type:** `Boolean`
- **Default:** `false`
- **Catalog Config:** `polaris.config.table-soft-delete.purge-data-on-permanent-delete`

---

##### `polaris.features."VALIDATE_VIEW_LOCATION_OVERLAP"`

If true, validate that view locations don't overlap when views are created

- **Type:** `Boolean`
- **Default:** `true`

---

##### `polaris.features."VIEW_OPERATIONS_MAKE_METADATA_CURRENT_ON_COMMIT"`

If true, BasePolarisViewOperations should mark the metadata that is passed into `commit` as current, and reuse it to skip a trip to object storage to re-construct the committed metadata again.

- **Type:** `Boolean`
- **Default:** `true`

---
