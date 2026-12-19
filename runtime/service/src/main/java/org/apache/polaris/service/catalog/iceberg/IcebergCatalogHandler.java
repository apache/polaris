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
package org.apache.polaris.service.catalog.iceberg;

import static java.util.Objects.requireNonNull;
import static org.apache.polaris.core.config.FeatureConfiguration.ALLOW_FEDERATED_CATALOGS_CREDENTIAL_VENDING;
import static org.apache.polaris.core.config.FeatureConfiguration.ENABLE_ENTITY_LEVEL_LIST_FILTERING;
import static org.apache.polaris.service.catalog.AccessDelegationMode.VENDED_CREDENTIALS;
import static org.apache.polaris.service.catalog.common.ExceptionUtils.alreadyExistsExceptionForTableLikeEntity;
import static org.apache.polaris.service.catalog.common.ExceptionUtils.noSuchNamespaceException;
import static org.apache.polaris.service.catalog.common.ExceptionUtils.notFoundExceptionForTableLikeEntity;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.collect.Maps;
import io.smallrye.common.annotation.Identifier;
import jakarta.enterprise.inject.Instance;
import java.io.Closeable;
import java.time.Clock;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.iceberg.BaseMetadataTable;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RetryableValidationException;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.catalog.ViewCatalog;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.metrics.ScanReport;
import org.apache.iceberg.rest.credentials.ImmutableCredential;
import org.apache.iceberg.rest.requests.CommitTransactionRequest;
import org.apache.iceberg.rest.requests.CreateNamespaceRequest;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.CreateViewRequest;
import org.apache.iceberg.rest.requests.RegisterTableRequest;
import org.apache.iceberg.rest.requests.RegisterViewRequest;
import org.apache.iceberg.rest.requests.RenameTableRequest;
import org.apache.iceberg.rest.requests.ReportMetricsRequest;
import org.apache.iceberg.rest.requests.UpdateNamespacePropertiesRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.CreateNamespaceResponse;
import org.apache.iceberg.rest.responses.GetNamespaceResponse;
import org.apache.iceberg.rest.responses.ImmutableLoadCredentialsResponse;
import org.apache.iceberg.rest.responses.ListNamespacesResponse;
import org.apache.iceberg.rest.responses.ListTablesResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.rest.responses.LoadViewResponse;
import org.apache.iceberg.rest.responses.UpdateNamespacePropertiesResponse;
import org.apache.polaris.core.PolarisDiagnostics;
import org.apache.polaris.core.StructuredLogKeys;
import org.apache.polaris.core.auth.AuthorizationBatchRequest;
import org.apache.polaris.core.auth.AuthorizationDecision;
import org.apache.polaris.core.auth.AuthorizationIntent;
import org.apache.polaris.core.auth.AuthorizationRequest;
import org.apache.polaris.core.auth.AuthorizationState;
import org.apache.polaris.core.auth.PathSegment;
import org.apache.polaris.core.auth.PolarisAuthorizableOperation;
import org.apache.polaris.core.auth.PolarisSecurable;
import org.apache.polaris.core.auth.SingleTargetAuthorizationIntent;
import org.apache.polaris.core.catalog.FederatedCatalogFactory;
import org.apache.polaris.core.catalog.LocalCatalogFactory;
import org.apache.polaris.core.catalog.PolarisCatalogHelpers;
import org.apache.polaris.core.collection.MutableAttributeMap;
import org.apache.polaris.core.config.FeatureConfiguration;
import org.apache.polaris.core.connection.ConnectionConfigInfoDpo;
import org.apache.polaris.core.connection.ConnectionType;
import org.apache.polaris.core.credentials.PolarisCredentialManager;
import org.apache.polaris.core.entity.CatalogEntity;
import org.apache.polaris.core.entity.PolarisEntity;
import org.apache.polaris.core.entity.PolarisEntitySubType;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.entity.table.IcebergTableLikeEntity;
import org.apache.polaris.core.persistence.PolarisResolvedPathWrapper;
import org.apache.polaris.core.persistence.TransactionWorkspaceMetaStoreManager;
import org.apache.polaris.core.persistence.dao.entity.EntitiesResult;
import org.apache.polaris.core.persistence.dao.entity.EntityWithPath;
import org.apache.polaris.core.persistence.pagination.PageToken;
import org.apache.polaris.core.persistence.pagination.PageTokenUtil;
import org.apache.polaris.core.persistence.resolver.PolarisResolutionManifest;
import org.apache.polaris.core.persistence.resolver.ResolvedPathKey;
import org.apache.polaris.core.persistence.resolver.ResolverFactory;
import org.apache.polaris.core.persistence.resolver.ResolverPath;
import org.apache.polaris.core.storage.PolarisStorageActions;
import org.apache.polaris.core.storage.StorageAccessConfig;
import org.apache.polaris.core.storage.StorageAccessProperty;
import org.apache.polaris.core.storage.StorageUtil;
import org.apache.polaris.core.storage.aws.AwsCredentialsStorageIntegration.StagedCredentialRequest;
import org.apache.polaris.core.storage.aws.AwsStorageConfigurationInfo;
import org.apache.polaris.core.storage.aws.S3CredentialVendingMechanism;
import org.apache.polaris.immutables.PolarisImmutable;
import org.apache.polaris.service.catalog.AccessDelegationMode;
import org.apache.polaris.service.catalog.AccessDelegationModeResolver;
import org.apache.polaris.service.catalog.CatalogPrefixParser;
import org.apache.polaris.service.catalog.SupportsNotifications;
import org.apache.polaris.service.catalog.common.CatalogHandler;
import org.apache.polaris.service.catalog.common.CatalogUtils;
import org.apache.polaris.service.catalog.common.PolarisSecurableMapper;
import org.apache.polaris.service.catalog.io.StorageAccessConfigProvider;
import org.apache.polaris.service.catalog.validation.EntityNameValidator;
import org.apache.polaris.service.config.ReservedProperties;
import org.apache.polaris.service.events.EventAttributes;
import org.apache.polaris.service.http.IcebergHttpUtil;
import org.apache.polaris.service.http.IfNoneMatch;
import org.apache.polaris.service.idempotency.EntityIdempotency;
import org.apache.polaris.service.idempotency.IdempotencyRequestContext;
import org.apache.polaris.service.metrics.IcebergMetricsReporter;
import org.apache.polaris.service.metrics.MetricType;
import org.apache.polaris.service.metrics.MetricsReportEnvelope;
import org.apache.polaris.service.types.NotificationRequest;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Authorization-aware adapter between REST stubs and shared Iceberg SDK CatalogHandlers.
 *
 * <p>We must make authorization decisions based on entity resolution at this layer instead of the
 * underlying PolarisIcebergCatalog layer, because this REST-adjacent layer captures intent of
 * different REST calls that share underlying catalog calls (e.g. updateTable will call loadTable
 * under the hood), and some features of the REST API aren't expressed at all in the underlying
 * Catalog interfaces (e.g. credential-vending in createTable/loadTable).
 *
 * <p>We also want this layer to be independent of API-endpoint-specific idioms, such as dealing
 * with jakarta.ws.rs.core.Response objects, and other implementations that expose different HTTP
 * stubs or even tunnel the protocol over something like gRPC can still normalize on the Iceberg
 * model objects used in this layer to still benefit from the shared implementation of
 * authorization-aware catalog protocols.
 */
@PolarisImmutable
@SuppressWarnings("immutables:incompat")
public abstract class IcebergCatalogHandler extends CatalogHandler implements AutoCloseable {
  private static final Logger LOGGER = LoggerFactory.getLogger(IcebergCatalogHandler.class);

  protected abstract PolarisDiagnostics diagnostics();

  protected abstract PolarisCredentialManager credentialManager();

  protected abstract Instance<FederatedCatalogFactory> federatedCatalogFactories();

  protected abstract CatalogPrefixParser prefixParser();

  protected abstract ResolverFactory resolverFactory();

  protected abstract LocalCatalogFactory localCatalogFactory();

  protected abstract ReservedProperties reservedProperties();

  protected abstract CatalogHandlerUtils catalogHandlerUtils();

  protected abstract StorageAccessConfigProvider storageAccessConfigProvider();

  protected abstract MutableAttributeMap eventAttributeMap();

  protected abstract IcebergMetricsReporter metricsReporter();

  protected abstract Clock clock();

  protected abstract AccessDelegationModeResolver accessDelegationModeResolver();

  protected abstract IdempotencyRequestContext idempotencyRequestContext();

  // Catalog instance will be initialized after authorizing resolver successfully resolves
  // the catalog entity.
  @SuppressWarnings("immutables:incompat")
  private Catalog baseCatalog = null;

  @SuppressWarnings("immutables:incompat")
  private SupportsNamespaces namespaceCatalog = null;

  @SuppressWarnings("immutables:incompat")
  private ViewCatalog viewCatalog = null;

  // Indicates whether the catalog is a federated catalog backed by an external connection.
  // Federated catalogs have limited capabilities compared to Polaris-managed catalogs,
  // e.g., no pagination, location transformation, or multi-table transactions.
  private boolean isFederated = false;

  private static final String SNAPSHOTS_ALL = "all";
  private static final String SNAPSHOTS_REFS = "refs";

  private CatalogEntity getResolvedCatalogEntity() {
    CatalogEntity catalogEntity = resolutionManifest.getResolvedCatalogEntity();
    diagnostics().checkNotNull(catalogEntity, "No catalog available");
    return catalogEntity;
  }

  @Override
  protected void initializeCatalog() {
    CatalogEntity resolvedCatalogEntity = getResolvedCatalogEntity();
    ConnectionConfigInfoDpo connectionConfigInfoDpo =
        resolvedCatalogEntity.getConnectionConfigInfoDpo();
    if (connectionConfigInfoDpo != null) {
      LOGGER
          .atInfo()
          .addKeyValue(StructuredLogKeys.REMOTE_URL, connectionConfigInfoDpo.getUri())
          .log("Initializing federated catalog");
      FeatureConfiguration.enforceFeatureEnabledOrThrow(
          realmConfig(), FeatureConfiguration.ENABLE_CATALOG_FEDERATION);

      Catalog federatedCatalog;
      ConnectionType connectionType =
          ConnectionType.fromCode(connectionConfigInfoDpo.getConnectionTypeCode());

      // Use the unified factory pattern for all federated catalog types
      Instance<FederatedCatalogFactory> federatedCatalogFactory =
          federatedCatalogFactories()
              .select(Identifier.Literal.of(connectionType.getFactoryIdentifier()));
      if (federatedCatalogFactory.isResolvable()) {
        // Pass through catalog properties (e.g., rest.client.proxy.*, timeout settings)
        // to the federated catalog factory for configuration of the underlying HTTP client
        Map<String, String> catalogProperties = resolvedCatalogEntity.getPropertiesAsMap();
        federatedCatalog =
            federatedCatalogFactory
                .get()
                .createCatalog(connectionConfigInfoDpo, credentialManager(), catalogProperties);
      } else {
        throw new UnsupportedOperationException(
            "External catalog factory for type '" + connectionType + "' is unavailable.");
      }
      // TODO: if the remote catalog is not RestCatalog, the corresponding table operation will use
      // environment to load the table metadata, the env may not contain credentials to access the
      // storage. In the future, we could leverage PolarisCredentialManager to inject storage
      // credentials for non-rest remote catalog
      this.baseCatalog = federatedCatalog;
      this.isFederated = true;
    } else {
      LOGGER.debug("Initializing non-federated catalog");
      this.baseCatalog = localCatalogFactory().createCatalog(resolutionManifest);
      this.isFederated = false;
    }
    this.namespaceCatalog =
        (baseCatalog instanceof SupportsNamespaces) ? (SupportsNamespaces) baseCatalog : null;
    this.viewCatalog = (baseCatalog instanceof ViewCatalog) ? (ViewCatalog) baseCatalog : null;
  }

  /**
   * Bounds the page size forwarded to a federated catalog, using the same rule as {@link
   * PageTokenUtil#boundPageSize}. An absent page size becomes the maximum, so the remote result set
   * is not returned whole.
   */
  private @Nullable Integer boundedPageSize(@Nullable Integer requestedPageSize) {
    OptionalInt requested =
        requestedPageSize == null ? OptionalInt.empty() : OptionalInt.of(requestedPageSize);
    OptionalInt bounded = PageTokenUtil.boundPageSize(requested, maxPageSize());
    return bounded.isPresent() ? bounded.getAsInt() : null;
  }

  /**
   * The page token forwarded to a federated catalog. {@code CatalogHandlerUtils} returns the whole
   * result set when no token is given, so when a maximum is configured the specification's initial
   * page token is supplied instead. That bounds the response and surfaces a continuation token when
   * the result would have overflowed, which {@link #rejectIncompleteListing} then turns into an
   * error for a request that asked for the complete listing.
   */
  private @Nullable String boundedPageToken(@Nullable String pageToken) {
    return pageToken == null && maxPageSize() > 0
        ? CatalogHandlerUtils.INITIAL_PAGE_TOKEN
        : pageToken;
  }

  public ListNamespacesResponse listNamespaces(
      Namespace parent, String pageToken, Integer pageSize) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.LIST_NAMESPACES;
    boolean filter = authorizeListOrRequireFiltering(op, parent);

    if (isFederated) {
      ListNamespacesResponse response =
          catalogHandlerUtils()
              .listNamespaces(
                  namespaceCatalog, parent, boundedPageToken(pageToken), boundedPageSize(pageSize));
      rejectIncompleteListing(pageToken, pageSize, response.nextPageToken());
      if (!filter) {
        return response;
      }
      List<Namespace> visible = filterNamespaces(response.namespaces(), op);
      return ListNamespacesResponse.builder()
          .addAll(visible)
          .nextPageToken(response.nextPageToken())
          .build();
    } else {
      PageToken pageRequest =
          PageToken.build(pageToken, pageSize, maxPageSize(), this::shouldDecodeToken);
      var results = ((LocalIcebergCatalog) baseCatalog).listNamespaces(parent, pageRequest);
      rejectIncompleteListing(pageToken, pageSize, results.encodedResponseToken());
      List<Namespace> items = filter ? filterNamespaces(results.items(), op) : results.items();
      return ListNamespacesResponse.builder()
          .addAll(items)
          .nextPageToken(results.encodedResponseToken())
          .build();
    }
  }

  public CreateNamespaceResponse createNamespace(CreateNamespaceRequest request) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.CREATE_NAMESPACE;

    Namespace namespace = request.namespace();
    if (namespace.isEmpty()) {
      throw new AlreadyExistsException(
          "Cannot create root namespace, as it already exists implicitly.");
    }
    authorizeCreateNamespaceUnderNamespaceOperationOrThrow(op, namespace);

    if (isFederated) {
      return catalogHandlerUtils().createNamespace(namespaceCatalog, request);
    } else {
      // Note: The CatalogHandlers' default implementation will non-atomically create the
      // namespace and then fetch its properties using loadNamespaceMetadata for the response.
      // However, the latest namespace metadata technically isn't the same authorized instance,
      // so we don't want all cals to loadNamespaceMetadata to automatically use the manifest
      // in "passthrough" mode.
      //
      // For CreateNamespace, we consider this a special case in that the creator is able to
      // retrieve the latest namespace metadata for the duration of the CreateNamespace
      // operation, even if the entityVersion and/or grantsVersion update in the interim.
      namespaceCatalog.createNamespace(
          namespace, reservedProperties().removeReservedProperties(request.properties()));
      Map<String, String> filteredProperties =
          reservedProperties()
              .removeReservedProperties(
                  resolutionManifest
                      .getPassthroughResolvedPath(ResolvedPathKey.ofNamespace(namespace))
                      .getRawLeafEntity()
                      .getPropertiesAsMap());
      return CreateNamespaceResponse.builder()
          .withNamespace(namespace)
          .setProperties(filteredProperties)
          .build();
    }
  }

  public GetNamespaceResponse loadNamespaceMetadata(Namespace namespace) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.LOAD_NAMESPACE_METADATA;
    authorizeBasicNamespaceOperationOrThrow(op, namespace);

    return catalogHandlerUtils().loadNamespace(namespaceCatalog, namespace);
  }

  public void namespaceExists(Namespace namespace) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.NAMESPACE_EXISTS;

    // TODO: This authz check doesn't accomplish true authz in terms of blocking the ability
    // for a caller to ascertain whether the namespace exists or not, but instead just behaves
    // according to convention -- if existence is going to be privileged, we must instead
    // add a base layer that throws NotFound exceptions instead of NotAuthorizedException
    // for *all* operations in which we determine that the basic privilege for determining
    // existence is also missing.
    authorizeBasicNamespaceOperationOrThrow(op, namespace);

    // Resolution above already established that the namespace exists, so a local catalog needs
    // no further check. A federated catalog serves it from the remote system, which therefore
    // has to answer.
    if (!(baseCatalog instanceof LocalIcebergCatalog)) {
      if (!namespaceCatalog.namespaceExists(namespace)) {
        throw noSuchNamespaceException(namespace);
      }
    }
  }

  public void dropNamespace(Namespace namespace) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.DROP_NAMESPACE;
    authorizeBasicNamespaceOperationOrThrow(op, namespace);

    catalogHandlerUtils().dropNamespace(namespaceCatalog, namespace);
  }

  public UpdateNamespacePropertiesResponse updateNamespaceProperties(
      Namespace namespace, UpdateNamespacePropertiesRequest request) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.UPDATE_NAMESPACE_PROPERTIES;
    authorizeBasicNamespaceOperationOrThrow(op, namespace);

    return catalogHandlerUtils().updateNamespaceProperties(namespaceCatalog, namespace, request);
  }

  public ListTablesResponse listTables(Namespace namespace, String pageToken, Integer pageSize) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.LIST_TABLES;
    boolean filter = authorizeListOrRequireFiltering(op, namespace);

    if (isFederated) {
      ListTablesResponse response =
          catalogHandlerUtils()
              .listTables(
                  baseCatalog, namespace, boundedPageToken(pageToken), boundedPageSize(pageSize));
      rejectIncompleteListing(pageToken, pageSize, response.nextPageToken());
      if (!filter) {
        return response;
      }
      List<TableIdentifier> visible = filterTableIdentifiers(response.identifiers(), op);
      return ListTablesResponse.builder()
          .addAll(visible)
          .nextPageToken(response.nextPageToken())
          .build();
    } else {
      PageToken pageRequest =
          PageToken.build(pageToken, pageSize, maxPageSize(), this::shouldDecodeToken);
      var results = ((LocalIcebergCatalog) baseCatalog).listTables(namespace, pageRequest);
      rejectIncompleteListing(pageToken, pageSize, results.encodedResponseToken());
      List<TableIdentifier> items =
          filter ? filterTableIdentifiers(results.items(), op) : results.items();
      return ListTablesResponse.builder()
          .addAll(items)
          .nextPageToken(results.encodedResponseToken())
          .build();
    }
  }

  public void authorizeCreateTableDirect(
      Namespace namespace, CreateTableRequest request, boolean delegationRequested) {
    if (delegationRequested) {
      authorizeCreateTableLikeUnderNamespaceOperationOrThrow(
          PolarisAuthorizableOperation.CREATE_TABLE_DIRECT_WITH_WRITE_DELEGATION,
          TableIdentifier.of(namespace, request.name()));
    } else {
      TableIdentifier identifier = TableIdentifier.of(namespace, request.name());
      authorizeCreateTableLikeUnderNamespaceOperationOrThrow(
          PolarisAuthorizableOperation.CREATE_TABLE_DIRECT, identifier);
    }

    CatalogEntity catalog = getResolvedCatalogEntity();
    if (catalog.isStaticFacade()) {
      throw new BadRequestException("Cannot create table on static-facade external catalogs.");
    }
  }

  /**
   * {@code createTableDirect} with entity-property idempotency support. When idempotency is active
   * for the request ({@link IdempotencyRequestContext#isActive()}), the key is embedded into the
   * new table entity's internal properties within the same transaction as the create (expiry comes
   * from {@code IdempotencyRequestContext}). A subsequent retry that arrives while the key is still
   * live replays the original success (rebuilding the load response from current catalog state)
   * instead of returning a 409 conflict.
   */
  public LoadTableResponse createTableDirect(
      Namespace namespace,
      CreateTableRequest request,
      EnumSet<AccessDelegationMode> delegationModes,
      Optional<String> refreshCredentialsEndpoint) {

    authorizeCreateTableDirect(
        namespace, request, AccessDelegationMode.requiresDelegation(delegationModes));
    AccessDelegationMode resolvedMode = resolveAccessDelegationModes(delegationModes);

    TableIdentifier tableIdentifier = TableIdentifier.of(namespace, request.name());

    // Idempotency replay: on a retry the table already exists and carries the key in its internal
    // properties (committed atomically with the original create). Rebuild the load response from
    // current catalog state rather than failing with AlreadyExists.
    if (idempotencyRequestContext().isActive()) {
      UUID idempotencyKey = requireNonNull(idempotencyRequestContext().pendingKey());
      IcebergTableLikeEntity existing =
          passthroughResolveTableEntityForIdempotency(tableIdentifier);
      if (existing != null
          && EntityIdempotency.hasLiveKey(
              existing.getInternalPropertiesAsMap(), idempotencyKey, clock().instant())) {
        Table table = baseCatalog.loadTable(tableIdentifier);
        if (table instanceof BaseTable baseTable) {
          return buildLoadTableResponseWithDelegationCredentials(
                  tableIdentifier,
                  baseTable.operations().current(),
                  resolvedMode,
                  Set.of(
                      PolarisStorageActions.READ,
                      PolarisStorageActions.WRITE,
                      PolarisStorageActions.LIST),
                  refreshCredentialsEndpoint)
              .build();
        }
        throw notFoundExceptionForTableLikeEntity(
            tableIdentifier, PolarisEntitySubType.ICEBERG_TABLE);
      }
    }

    if (baseCatalog.tableExists(tableIdentifier)) {
      throw alreadyExistsExceptionForTableLikeEntity(
          tableIdentifier, PolarisEntitySubType.ICEBERG_TABLE);
    }

    rejectClientSpecifiedLocationIfDisallowed(request.location(), request.properties());

    Map<String, String> properties = Maps.newHashMap();
    properties.put("created-at", OffsetDateTime.now(ZoneOffset.UTC).toString());
    properties.putAll(reservedProperties().removeReservedProperties(request.properties()));

    Table table;
    try {
      table =
          baseCatalog
              .buildTable(tableIdentifier, request.schema())
              .withLocation(request.location())
              .withPartitionSpec(request.spec())
              .withSortOrder(request.writeOrder())
              .withProperties(properties)
              .create();
    } catch (AlreadyExistsException e) {
      // Concurrent same-key create: the race winner committed the key atomically with the table, so
      // a single fresh lookup (no polling/backoff) is enough to replay instead of returning 409.
      if (idempotencyRequestContext().isActive()) {
        UUID idempotencyKey = requireNonNull(idempotencyRequestContext().pendingKey());
        IcebergTableLikeEntity winner =
            passthroughResolveTableEntityForIdempotency(tableIdentifier);
        if (winner != null
            && EntityIdempotency.hasLiveKey(
                winner.getInternalPropertiesAsMap(), idempotencyKey, clock().instant())) {
          Table existingTable = baseCatalog.loadTable(tableIdentifier);
          if (existingTable instanceof BaseTable baseTable) {
            return buildLoadTableResponseWithDelegationCredentials(
                    tableIdentifier,
                    baseTable.operations().current(),
                    resolvedMode,
                    Set.of(
                        PolarisStorageActions.READ,
                        PolarisStorageActions.WRITE,
                        PolarisStorageActions.LIST),
                    refreshCredentialsEndpoint)
                .build();
          }
          throw notFoundExceptionForTableLikeEntity(
              tableIdentifier, PolarisEntitySubType.ICEBERG_TABLE);
        }
      }
      throw e;
    }

    if (table instanceof BaseTable baseTable) {
      TableMetadata tableMetadata = baseTable.operations().current();
      return buildLoadTableResponseWithDelegationCredentials(
              tableIdentifier,
              tableMetadata,
              resolvedMode,
              Set.of(
                  PolarisStorageActions.READ,
                  PolarisStorageActions.WRITE,
                  PolarisStorageActions.LIST),
              refreshCredentialsEndpoint)
          .build();
    } else if (table instanceof BaseMetadataTable) {
      // metadata tables are loaded on the client side, return NoSuchTableException for now
      throw notFoundExceptionForTableLikeEntity(
          tableIdentifier, PolarisEntitySubType.ICEBERG_TABLE);
    }

    throw new IllegalStateException("Cannot wrap catalog that does not produce BaseTable");
  }

  /**
   * Table/view properties through which a caller can specify a storage location, in addition to the
   * top-level {@code location} field. These redirect where data/metadata files are written, so they
   * are gated by the same configuration as an explicit location.
   */
  private static final List<String> CLIENT_LOCATION_PROPERTY_KEYS =
      List.of(
          IcebergTableLikeEntity.USER_SPECIFIED_WRITE_DATA_LOCATION_KEY,
          IcebergTableLikeEntity.USER_SPECIFIED_WRITE_METADATA_LOCATION_KEY);

  /**
   * Rejects a caller-supplied table or view location unless the catalog is configured to allow it.
   * Caller-specified locations are allowed by default and can be disabled with {@link
   * FeatureConfiguration#ALLOW_CLIENT_SPECIFIED_TABLE_LOCATION}. This covers both the top-level
   * {@code location} field and the {@code write.data.path} / {@code write.metadata.path}
   * properties.
   */
  private void rejectClientSpecifiedLocationIfDisallowed(
      String requestLocation, Map<String, String> requestProperties) {
    enforceClientSpecifiedLocationAllowed(
        clientSpecifiedLocationSource(requestLocation, requestProperties));
  }

  /**
   * Rejects an update that changes a table/view location (via {@code SetLocation} or the {@code
   * write.data.path} / {@code write.metadata.path} properties) unless the catalog is configured to
   * allow caller-specified locations.
   */
  private void rejectClientSpecifiedLocationIfDisallowed(UpdateTableRequest request) {
    enforceClientSpecifiedLocationAllowed(clientSpecifiedLocationSource(request));
  }

  private void enforceClientSpecifiedLocationAllowed(String specifiedBy) {
    // Federated catalogs delegate location handling to the remote catalog, so this constraint
    // only applies to Polaris-managed catalogs.
    if (specifiedBy == null || isFederated) {
      return;
    }
    if (!realmConfig()
        .getConfig(
            FeatureConfiguration.ALLOW_CLIENT_SPECIFIED_TABLE_LOCATION,
            getResolvedCatalogEntity())) {
      throw new BadRequestException(
          "Specifying a table or view location using %s is not allowed.", specifiedBy);
    }
  }

  /**
   * Returns a human-readable description of how a create request specified a location (the {@code
   * location} field or a write-path property), or {@code null} if none was specified.
   */
  private static String clientSpecifiedLocationSource(
      String requestLocation, Map<String, String> requestProperties) {
    if (requestLocation != null) {
      return "the location field";
    }
    return firstClientLocationProperty(requestProperties);
  }

  /**
   * Returns a human-readable description of how an update request changes a location (a {@code
   * SetLocation} update or a write-path property), or {@code null} if none does.
   */
  private static String clientSpecifiedLocationSource(UpdateTableRequest request) {
    for (MetadataUpdate update : request.updates()) {
      if (update instanceof MetadataUpdate.SetLocation) {
        return "the location field";
      }
      if (update instanceof MetadataUpdate.SetProperties setProperties) {
        String key = firstClientLocationProperty(setProperties.updated());
        if (key != null) {
          return key;
        }
      }
    }
    return null;
  }

  private static String firstClientLocationProperty(Map<String, String> properties) {
    if (properties != null) {
      for (String key : CLIENT_LOCATION_PROPERTY_KEYS) {
        if (properties.containsKey(key)) {
          return key;
        }
      }
    }
    return null;
  }

  private TableMetadata stageTableCreateHelper(Namespace namespace, CreateTableRequest request) {
    TableIdentifier ident = TableIdentifier.of(namespace, request.name());
    if (baseCatalog.tableExists(ident)) {
      throw alreadyExistsExceptionForTableLikeEntity(ident, PolarisEntitySubType.ICEBERG_TABLE);
    }

    rejectClientSpecifiedLocationIfDisallowed(request.location(), request.properties());

    Map<String, String> properties = Maps.newHashMap();
    properties.put("created-at", OffsetDateTime.now(ZoneOffset.UTC).toString());
    properties.putAll(reservedProperties().removeReservedProperties(request.properties()));

    String location;
    if (isFederated) {
      location =
          request.location() != null
              ? request.location()
              : baseCatalog
                  .buildTable(ident, request.schema())
                  .withPartitionSpec(request.spec())
                  .withSortOrder(request.writeOrder())
                  .withProperties(properties)
                  .createTransaction()
                  .table()
                  .location();
    } else {
      location =
          ((LocalIcebergCatalog) baseCatalog).resolveTableLikeLocation(ident, request.location());
    }

    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            request.schema(),
            request.spec() != null ? request.spec() : PartitionSpec.unpartitioned(),
            request.writeOrder() != null ? request.writeOrder() : SortOrder.unsorted(),
            location,
            properties);
    return metadata;
  }

  private void authorizeCreateTableStaged(
      Namespace namespace, CreateTableRequest request, boolean delegationRequested) {
    if (delegationRequested) {
      authorizeCreateTableLikeUnderNamespaceOperationOrThrow(
          PolarisAuthorizableOperation.CREATE_TABLE_STAGED_WITH_WRITE_DELEGATION,
          TableIdentifier.of(namespace, request.name()));
    } else {
      authorizeCreateTableLikeUnderNamespaceOperationOrThrow(
          PolarisAuthorizableOperation.CREATE_TABLE_STAGED,
          TableIdentifier.of(namespace, request.name()));
    }

    CatalogEntity catalog = getResolvedCatalogEntity();
    if (catalog.isStaticFacade()) {
      throw new BadRequestException("Cannot create table on static-facade external catalogs.");
    }
  }

  public LoadTableResponse createTableStaged(
      Namespace namespace,
      CreateTableRequest request,
      EnumSet<AccessDelegationMode> delegationModes,
      Optional<String> refreshCredentialsEndpoint) {
    return createTableStaged(namespace, request, delegationModes, refreshCredentialsEndpoint, null);
  }

  LoadTableResponse createTableStaged(
      Namespace namespace,
      CreateTableRequest request,
      EnumSet<AccessDelegationMode> delegationModes,
      Optional<String> refreshCredentialsEndpoint,
      @Nullable StagedCredentialTokens tokens) {
    authorizeCreateTableStaged(
        namespace, request, AccessDelegationMode.requiresDelegation(delegationModes));

    TableIdentifier ident = TableIdentifier.of(namespace, request.name());
    TableMetadata metadata = stageTableCreateHelper(namespace, request);

    if (baseCatalog instanceof LocalIcebergCatalog polarisCatalog) {
      polarisCatalog.validateStagedTableCreate(ident, metadata);
    }

    AccessDelegationMode resolvedMode = resolveAccessDelegationModes(delegationModes);

    if (tokens != null
        && refreshCredentialsEndpoint.isPresent()
        && resolvedMode == VENDED_CREDENTIALS
        && baseCatalog instanceof LocalIcebergCatalog localCatalog
        && supportsStagedRefresh()
        && clientSpecifiedLocationSource(request.location(), request.properties()) == null
        && !request.properties().containsKey(TableProperties.WRITE_LOCATION_PROVIDER_IMPL)) {
      var actor = StagedCredentialTokens.actor(polarisPrincipal());
      if (actor.isPresent()) {
        return stageCredentials(
            localCatalog,
            ident,
            metadata,
            refreshCredentialsEndpoint.orElseThrow(),
            tokens,
            actor.get());
      }
    }

    return buildLoadTableResponseWithDelegationCredentials(
            ident,
            metadata,
            resolvedMode,
            Set.of(PolarisStorageActions.ALL),
            refreshCredentialsEndpoint)
        .build();
  }

  private LoadTableResponse stageCredentials(
      LocalIcebergCatalog localCatalog,
      TableIdentifier identifier,
      TableMetadata metadata,
      String refreshEndpoint,
      StagedCredentialTokens tokens,
      List<String> actor) {
    PolarisResolvedPathWrapper parent = stagedTargetNamespace(identifier);
    rejectOccupiedStagedTarget(identifier);
    StagedCredentialTokens.Target target = stagedTokenTarget(identifier, parent, actor);
    String location = metadata.location();
    localCatalog.validateStagedCredentialLocation(identifier, location, parent);
    StagedCredentialRequest vendingRequest =
        new StagedCredentialRequest(UUID.randomUUID(), target.actor(), tokens.deadline());
    StorageAccessConfig access =
        storageAccessConfigProvider()
            .getStagedStorageAccessConfig(identifier, location, parent, vendingRequest);
    String token =
        tokens.issue(target, location, vendingRequest.attemptId(), vendingRequest.deadline());
    return LoadTableResponse.builder()
        .withTableMetadata(metadata)
        .addAllConfig(access.credentials())
        .addAllConfig(access.extraProperties())
        .addAllConfig(
            Map.of(
                StorageAccessProperty.AWS_REFRESH_CREDENTIALS_ENDPOINT.getPropertyName(),
                refreshEndpoint,
                StagedCredentialTokens.HEADER_CONFIG,
                token))
        .addCredential(stagedCredential(location, access))
        .build();
  }

  ImmutableLoadCredentialsResponse refreshStagedCredentials(
      TableIdentifier identifier, String token, StagedCredentialTokens tokens) {
    authorizeCreateTableLikeUnderNamespaceOperationOrThrow(
        PolarisAuthorizableOperation.CREATE_TABLE_STAGED_WITH_WRITE_DELEGATION, identifier);
    if (!(baseCatalog instanceof LocalIcebergCatalog localCatalog) || !supportsStagedRefresh()) {
      throw new UnsupportedOperationException(
          "Staged credential refresh is unavailable for this catalog");
    }
    PolarisResolvedPathWrapper parent = stagedTargetNamespace(identifier);
    var actor =
        StagedCredentialTokens.actor(polarisPrincipal())
            .orElseThrow(() ->
                new ForbiddenException(
                    "Staged credentials require a stable authenticated identity"));
    StagedCredentialTokens.Target target = stagedTokenTarget(identifier, parent, actor);
    StagedCredentialTokens.Grant grant = tokens.verify(token, target);
    rejectOccupiedStagedTarget(identifier);
    localCatalog.validateStagedCredentialLocation(identifier, grant.location(), parent);
    StorageAccessConfig access =
        storageAccessConfigProvider()
            .getStagedStorageAccessConfig(
                identifier,
                grant.location(),
                parent,
                new StagedCredentialRequest(grant.attemptId(), target.actor(), grant.deadline()));
    return ImmutableLoadCredentialsResponse.builder()
        .addCredentials(stagedCredential(grant.location(), access))
        .build();
  }

  private boolean supportsStagedRefresh() {
    CatalogEntity catalog = getResolvedCatalogEntity();
    return !catalog.isExternal()
        && realmConfig().getConfig(FeatureConfiguration.ENABLE_STAGED_CREDENTIAL_REFRESH, catalog)
        && realmConfig()
            .getConfig(FeatureConfiguration.DEFAULT_UNIQUE_TABLE_LOCATION_ENABLED, catalog)
        && !realmConfig().getConfig(FeatureConfiguration.ALLOW_TABLE_LOCATION_OVERLAP, catalog)
        && !realmConfig().getConfig(FeatureConfiguration.ALLOW_UNSTRUCTURED_TABLE_LOCATION, catalog)
        && !realmConfig().getConfig(FeatureConfiguration.SKIP_CREDENTIAL_SUBSCOPING_INDIRECTION)
        && catalog.getStorageConfigurationInfo() instanceof AwsStorageConfigurationInfo awsConfig
        && !Boolean.TRUE.equals(awsConfig.getStsUnavailable())
        && S3CredentialVendingMechanism.STS.equals(awsConfig.resolvedCredentialVendingMechanism());
  }

  private PolarisResolvedPathWrapper stagedTargetNamespace(TableIdentifier identifier) {
    PolarisResolvedPathWrapper parent =
        resolutionManifest.getResolvedPath(ResolvedPathKey.ofNamespace(identifier.namespace()));
    if (parent == null) {
      throw noSuchNamespaceException(identifier.namespace());
    }
    return parent;
  }

  private void rejectOccupiedStagedTarget(TableIdentifier identifier) {
    PolarisResolvedPathWrapper path =
        resolutionManifest.getPassthroughResolvedPath(ResolvedPathKey.ofTableLike(identifier));
    if (path != null
        && path.getRawLeafEntity() != null
        && path.getRawLeafEntity().getType() == PolarisEntityType.TABLE_LIKE) {
      throw new AlreadyExistsException("The staged target '%s' is occupied", identifier);
    }
  }

  private StagedCredentialTokens.Target stagedTokenTarget(
      TableIdentifier identifier, PolarisResolvedPathWrapper parent, List<String> actor) {
    return new StagedCredentialTokens.Target(
        realmContext().getRealmIdentifier(),
        getResolvedCatalogEntity().getId(),
        parent.getRawLeafEntity().getId(),
        identifier.name(),
        actor);
  }

  private static ImmutableCredential stagedCredential(String location, StorageAccessConfig access) {
    return ImmutableCredential.builder().prefix(location).config(access.credentials()).build();
  }

  /**
   * Register a table.
   *
   * @param namespace The namespace to register the table in
   * @param request the register table request
   * @param delegationModes the access delegation modes to use
   * @param refreshCredentialsEndpoint the refresh credentials endpoint to use
   * @return ETagged {@link LoadTableResponse} to uniquely identify the table metadata
   */
  public LoadTableResponse registerTable(
      Namespace namespace,
      RegisterTableRequest request,
      EnumSet<AccessDelegationMode> delegationModes,
      Optional<String> refreshCredentialsEndpoint) {

    request.validate();
    TableIdentifier identifier = TableIdentifier.of(namespace, request.name());
    boolean overwrite = request.overwrite();

    Set<PolarisStorageActions> actionsRequested =
        authorizeRegisterTable(identifier, delegationModes, overwrite);

    if (overwrite) {
      // For non-Polaris/federated catalogs, reject overwrite until this is
      // supported by a common catalog contract.
      CatalogEntity catalogEntity = getResolvedCatalogEntity();
      if (catalogEntity.isExternal()) {
        throw new BadRequestException(
            "Register table overwrite is only supported for internal Polaris catalogs");
      }
    }

    // Resolve the mode before registering the table to avoid registering a table and then failing
    // to return credentials if the mode is invalid
    AccessDelegationMode resolvedMode = resolveAccessDelegationModes(delegationModes);

    Table table = baseCatalog.registerTable(identifier, request.metadataLocation(), overwrite);

    if (table instanceof BaseTable baseTable) {
      TableMetadata tableMetadata = baseTable.operations().current();
      return buildLoadTableResponseWithDelegationCredentials(
              identifier, tableMetadata, resolvedMode, actionsRequested, refreshCredentialsEndpoint)
          .build();
    }

    throw new IllegalStateException(
        "Cannot register table %s: unknown table format".formatted(identifier));
  }

  public boolean sendNotification(TableIdentifier identifier, NotificationRequest request) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.SEND_NOTIFICATIONS;

    // For now, just require the full set of privileges on the base Catalog entity, which we can
    // also express just as the "root" Namespace for purposes of the PolarisIcebergCatalog being
    // able to fetch Namespace.empty() as path key.
    List<TableIdentifier> extraPassthroughTableLikes = List.of(identifier);
    List<Namespace> extraPassthroughNamespaces = new ArrayList<>();
    extraPassthroughNamespaces.add(Namespace.empty());
    for (int i = 1; i <= identifier.namespace().length(); i++) {
      Namespace nsLevel =
          Namespace.of(
              Arrays.stream(identifier.namespace().levels()).limit(i).toArray(String[]::new));
      extraPassthroughNamespaces.add(nsLevel);
    }
    authorizeBasicNamespaceOperationOrThrow(
        op, Namespace.empty(), extraPassthroughNamespaces, extraPassthroughTableLikes, null);

    CatalogEntity catalog = getResolvedCatalogEntity();
    if (catalog
        .getCatalogType()
        .equals(org.apache.polaris.core.admin.model.Catalog.TypeEnum.INTERNAL)) {
      LOGGER
          .atWarn()
          .addKeyValue(StructuredLogKeys.CATALOG, catalog)
          .addKeyValue(StructuredLogKeys.NOTIFICATION, request)
          .log("Attempted notification on internal catalog");
      throw new BadRequestException("Cannot update internal catalog via notifications");
    }
    return baseCatalog instanceof SupportsNotifications notificationCatalog
        && notificationCatalog.sendNotification(identifier, request);
  }

  public void reportMetrics(TableIdentifier identifier, ReportMetricsRequest request) {

    PolarisAuthorizableOperation op =
        request.report() instanceof ScanReport
            ? PolarisAuthorizableOperation.REPORT_READ_METRICS
            : PolarisAuthorizableOperation.REPORT_WRITE_METRICS;

    resolveAndAuthorizeBasicTableLikeOperationOrThrow(
        op, PolarisEntitySubType.ICEBERG_TABLE, identifier);

    // Get catalog and table IDs from resolved entities (already resolved during authorization)
    CatalogEntity catalogEntity = getResolvedCatalogEntity();
    long catalogId = catalogEntity.getId();

    // Get the table ID from the resolved path
    PolarisResolvedPathWrapper resolvedTable =
        resolutionManifest.getResolvedPath(ResolvedPathKey.ofTableLike(identifier));
    PolarisEntity tableEntity = resolvedTable.getRawLeafEntity();
    long tableId = tableEntity.getId();

    MetricType metricType =
        request.report() instanceof ScanReport ? MetricType.SCAN : MetricType.COMMIT;
    metricsReporter()
        .reportMetric(
            new MetricsReportEnvelope(
                catalogName(),
                catalogId,
                identifier,
                tableId,
                metricType,
                request.report(),
                clock().instant()));
  }

  /**
   * Fetch the metastore table entity for the given table identifier
   *
   * @param tableIdentifier The identifier of the table
   * @return the Polaris table entity for the table or null for external catalogs
   */
  private @Nullable IcebergTableLikeEntity getTableEntity(TableIdentifier tableIdentifier) {
    PolarisResolvedPathWrapper target =
        resolutionManifest.getResolvedPath(ResolvedPathKey.ofTableLike(tableIdentifier));
    PolarisEntity rawLeafEntity = target.getRawLeafEntity();
    if (rawLeafEntity.getType() == PolarisEntityType.TABLE_LIKE) {
      return IcebergTableLikeEntity.of(rawLeafEntity);
    }
    return null; // could be an external catalog
  }

  /**
   * Resolve the table entity from persistence for idempotency replay, or {@code null} if it does
   * not exist.
   *
   * <p>Uses {@link
   * PolarisResolutionManifestCatalogView#getPassthroughResolvedPath(ResolvedPathKey)}, which runs a
   * new {@code Resolver} and loads entities from the metastore (via {@code getOrLoadEntityByName} /
   * {@code loadResolvedEntityByName}). This is not the authorization-time snapshot from {@link
   * PolarisResolutionManifestCatalogView#getResolvedPath(ResolvedPathKey)}.
   */
  private @Nullable IcebergTableLikeEntity passthroughResolveTableEntityForIdempotency(
      TableIdentifier tableIdentifier) {
    PolarisResolvedPathWrapper target =
        resolutionManifest.getPassthroughResolvedPath(ResolvedPathKey.ofTableLike(tableIdentifier));
    if (target == null) {
      return null;
    }
    PolarisEntity leaf = target.getRawLeafEntity();
    if (leaf == null || leaf.getType() != PolarisEntityType.TABLE_LIKE) {
      return null;
    }
    return IcebergTableLikeEntity.of(leaf);
  }

  /**
   * Vend credentials for a table using location data from entity internal properties, avoiding a
   * full table metadata read from object storage. Falls back to the full loadTable path if the
   * entity lacks the required location properties.
   */
  public ImmutableLoadCredentialsResponse loadCredentials(
      TableIdentifier tableIdentifier, Optional<String> refreshCredentialsEndpoint) {

    return loadCredentials(
        tableIdentifier, refreshCredentialsEndpoint, authorizeLoadTable(tableIdentifier, true));
  }

  ImmutableLoadCredentialsResponse loadCredentials(
      TableIdentifier tableIdentifier,
      Optional<String> refreshCredentialsEndpoint,
      List<String> stagedTokens,
      StagedCredentialTokens tokens) {
    Set<PolarisStorageActions> actionsRequested;
    try {
      actionsRequested = authorizeLoadTable(tableIdentifier, true);
    } catch (NoSuchTableException e) {
      if (stagedTokens.size() != 1
          || stagedTokens.getFirst().isBlank()
          || stagedTokens.getFirst().contains(",")) {
        throw new ValidationException("Supply exactly one X-Polaris-Staging-Token header value");
      }
      EntityNameValidator.validateIdentifier(tableIdentifier);
      return refreshStagedCredentials(tableIdentifier, stagedTokens.getFirst(), tokens);
    }
    return loadCredentials(tableIdentifier, refreshCredentialsEndpoint, actionsRequested);
  }

  private ImmutableLoadCredentialsResponse loadCredentials(
      TableIdentifier tableIdentifier,
      Optional<String> refreshCredentialsEndpoint,
      Set<PolarisStorageActions> actionsRequested) {
    // Optimized credential vending is only supported for native Polaris catalogs.
    // Federated/external catalogs are passthrough — writes happen directly on the
    // remote catalog independently of Polaris, so there is no guarantee that entity
    // internal properties (e.g. location) in the Polaris metastore are in sync with
    // the remote catalog's actual table metadata.
    // Note: this check must come after authorizeLoadTable because baseCatalog is
    // initialized lazily during authorization.
    if (!(baseCatalog instanceof LocalIcebergCatalog)) {
      return fallbackToFullLoadTable(tableIdentifier, refreshCredentialsEndpoint, actionsRequested);
    }

    IcebergTableLikeEntity entity = getTableEntity(tableIdentifier);
    if (entity == null) {
      throw new NoSuchTableException("Table does not exist: %s", tableIdentifier);
    }

    Map<String, String> internalProperties = entity.getInternalPropertiesAsMap();
    String baseLocation = internalProperties.get(IcebergTableLikeEntity.LOCATION);

    if (baseLocation == null) {
      LOGGER
          .atDebug()
          .addKeyValue(StructuredLogKeys.TABLE_IDENTIFIER, tableIdentifier)
          .log(
              "Entity missing location in internal properties, requires backfill "
                  + "as it was likely not updated with stored property changes. "
                  + "Falling back to full loadTable path");
      return fallbackToFullLoadTable(tableIdentifier, refreshCredentialsEndpoint, actionsRequested);
    }

    Set<String> tableLocations =
        StorageUtil.getLocationsUsedByTable(baseLocation, internalProperties);

    StorageAccessConfig storageAccessConfig =
        vendCredentials(
            tableIdentifier,
            baseLocation,
            tableLocations,
            actionsRequested,
            refreshCredentialsEndpoint);
    if (storageAccessConfig == null) {
      storageAccessConfig = StorageAccessConfig.builder().build();
    }

    Map<String, String> credentialConfig = storageAccessConfig.credentials();
    ImmutableLoadCredentialsResponse.Builder responseBuilder =
        ImmutableLoadCredentialsResponse.builder();

    if (!credentialConfig.isEmpty()) {
      responseBuilder.addCredentials(
          ImmutableCredential.builder().prefix(baseLocation).config(credentialConfig).build());
    } else {
      Boolean skipCredIndirection =
          realmConfig().getConfig(FeatureConfiguration.SKIP_CREDENTIAL_SUBSCOPING_INDIRECTION);
      Preconditions.checkArgument(
          !storageAccessConfig.supportsCredentialVending() || skipCredIndirection,
          "Credential vending was requested for table %s, but no credentials are available",
          tableIdentifier);
    }

    return responseBuilder.build();
  }

  private Set<PolarisStorageActions> authorizeLoadTable(
      TableIdentifier tableIdentifier, boolean delegationRequested) {
    if (!delegationRequested) {
      resolveAndAuthorizeBasicTableLikeOperationOrThrow(
          PolarisAuthorizableOperation.LOAD_TABLE,
          PolarisEntitySubType.ICEBERG_TABLE,
          tableIdentifier);
      return Set.of();
    }

    // Here we have a single method that falls through multiple candidate
    // PolarisAuthorizableOperations because instead of identifying the desired operation up-front
    // and
    // failing the authz check if grants aren't found, we find the first most-privileged authz match
    // and respond according to that.
    PolarisAuthorizableOperation read =
        PolarisAuthorizableOperation.LOAD_TABLE_WITH_READ_DELEGATION;
    PolarisAuthorizableOperation write =
        PolarisAuthorizableOperation.LOAD_TABLE_WITH_WRITE_DELEGATION;

    ensureResolutionManifestForTable(tableIdentifier);
    AuthorizationState authorizationState = new AuthorizationState(resolutionManifest);
    resolveBasicTableLikeTargetOrThrow(authorizationState, write, tableIdentifier);

    Set<PolarisStorageActions> actionsRequested =
        new HashSet<>(Set.of(PolarisStorageActions.READ, PolarisStorageActions.LIST));
    try {
      authorizeResolvedBasicTableLikeOperationOrThrow(
          authorizationState, write, PolarisEntitySubType.ICEBERG_TABLE, tableIdentifier);
      actionsRequested.add(PolarisStorageActions.WRITE);
    } catch (ForbiddenException e) {
      // Reuse the already-resolved table view for the read-delegation fallback.
      authorizeResolvedBasicTableLikeOperationOrThrow(
          authorizationState, read, PolarisEntitySubType.ICEBERG_TABLE, tableIdentifier);
    }

    return actionsRequested;
  }

  private Set<PolarisStorageActions> authorizeRegisterTable(
      TableIdentifier tableIdentifier,
      EnumSet<AccessDelegationMode> delegationModes,
      boolean overwrite) {

    if (!AccessDelegationMode.requiresDelegation(delegationModes)) {

      if (overwrite) {
        authorizeRegisterTableOverwriteOrThrow(
            PolarisAuthorizableOperation.REGISTER_TABLE_OVERWRITE,
            PolarisAuthorizableOperation.REGISTER_TABLE,
            tableIdentifier);
      } else {
        authorizeCreateTableLikeUnderNamespaceOperationOrThrow(
            PolarisAuthorizableOperation.REGISTER_TABLE, tableIdentifier);
      }

      return Set.of();

    } else {

      Set<PolarisStorageActions> actionsRequested =
          EnumSet.of(PolarisStorageActions.READ, PolarisStorageActions.LIST);

      Namespace namespace = tableIdentifier.namespace();
      resolutionManifest = newResolutionManifest();
      resolutionManifest.addPath(
          new ResolverPath(Arrays.asList(namespace.levels()), PolarisEntityType.NAMESPACE));
      resolutionManifest.addPassthroughPath(
          new ResolverPath(
              PolarisCatalogHelpers.tableIdentifierToList(tableIdentifier),
              PolarisEntityType.TABLE_LIKE,
              true /* optional */));

      AuthorizationState authorizationState = new AuthorizationState(resolutionManifest);

      if (overwrite) {
        AuthorizationRequest writeOverwriteRequest =
            new AuthorizationRequest(
                polarisPrincipal(),
                List.of(
                    new SingleTargetAuthorizationIntent(
                        PolarisAuthorizableOperation.REGISTER_TABLE_OVERWRITE_WITH_WRITE_DELEGATION,
                        PolarisSecurableMapper.tableLike(catalogName(), tableIdentifier))));
        AuthorizationRequest writeFallbackRequest =
            new AuthorizationRequest(
                polarisPrincipal(),
                List.of(
                    new SingleTargetAuthorizationIntent(
                        PolarisAuthorizableOperation.REGISTER_TABLE_WITH_WRITE_DELEGATION,
                        PolarisSecurableMapper.namespace(
                            catalogName(), tableIdentifier.namespace()))));
        AuthorizationRequest readOverwriteRequest =
            new AuthorizationRequest(
                polarisPrincipal(),
                List.of(
                    new SingleTargetAuthorizationIntent(
                        PolarisAuthorizableOperation.REGISTER_TABLE_OVERWRITE_WITH_READ_DELEGATION,
                        PolarisSecurableMapper.tableLike(catalogName(), tableIdentifier))));
        AuthorizationRequest readFallbackRequest =
            new AuthorizationRequest(
                polarisPrincipal(),
                List.of(
                    new SingleTargetAuthorizationIntent(
                        PolarisAuthorizableOperation.REGISTER_TABLE_WITH_READ_DELEGATION,
                        PolarisSecurableMapper.namespace(
                            catalogName(), tableIdentifier.namespace()))));

        // Resolve every write/read and overwrite/fallback intent that may be authorized from this
        // shared AuthorizationState. A request-selective authorizer may use the operation, not just
        // the target securable, to decide what inputs to resolve.
        authorizer()
            .resolveAuthorizationInputs(
                authorizationState,
                new AuthorizationRequest(
                    polarisPrincipal(),
                    List.of(
                        writeOverwriteRequest.intents().getFirst(),
                        writeFallbackRequest.intents().getFirst(),
                        readOverwriteRequest.intents().getFirst(),
                        readFallbackRequest.intents().getFirst())));

        try {
          authorizeResolvedRegisterTableOverwriteOrThrow(
              authorizationState, writeOverwriteRequest, writeFallbackRequest, tableIdentifier);
          actionsRequested.add(PolarisStorageActions.WRITE);
        } catch (ForbiddenException e) {
          authorizeResolvedRegisterTableOverwriteOrThrow(
              authorizationState, readOverwriteRequest, readFallbackRequest, tableIdentifier);
        }
      } else {
        AuthorizationRequest writeCreateRequest =
            new AuthorizationRequest(
                polarisPrincipal(),
                List.of(
                    new SingleTargetAuthorizationIntent(
                        PolarisAuthorizableOperation.REGISTER_TABLE_WITH_WRITE_DELEGATION,
                        PolarisSecurableMapper.namespace(
                            catalogName(), tableIdentifier.namespace()))));
        AuthorizationRequest readCreateRequest =
            new AuthorizationRequest(
                polarisPrincipal(),
                List.of(
                    new SingleTargetAuthorizationIntent(
                        PolarisAuthorizableOperation.REGISTER_TABLE_WITH_READ_DELEGATION,
                        PolarisSecurableMapper.namespace(
                            catalogName(), tableIdentifier.namespace()))));

        // Resolve both delegation intents before authorization so the read fallback can reuse the
        // same AuthorizationState without assuming operation-independent resolution.
        authorizer()
            .resolveAuthorizationInputs(
                authorizationState,
                new AuthorizationRequest(
                    polarisPrincipal(),
                    List.of(
                        writeCreateRequest.intents().getFirst(),
                        readCreateRequest.intents().getFirst())));

        try {
          authorizeResolvedCreateTableLikeUnderNamespaceOperationOrThrow(
              authorizationState, writeCreateRequest, tableIdentifier);
          actionsRequested.add(PolarisStorageActions.WRITE);
        } catch (ForbiddenException e) {
          authorizeResolvedCreateTableLikeUnderNamespaceOperationOrThrow(
              authorizationState, readCreateRequest, tableIdentifier);
        }
      }

      return actionsRequested;
    }
  }

  public Optional<LoadTableResponse> loadTable(
      TableIdentifier tableIdentifier,
      String snapshots,
      IfNoneMatch ifNoneMatch,
      EnumSet<AccessDelegationMode> delegationModes,
      Optional<String> refreshCredentialsEndpoint) {

    Set<PolarisStorageActions> actionsRequested =
        authorizeLoadTable(
            tableIdentifier, AccessDelegationMode.requiresDelegation(delegationModes));
    AccessDelegationMode resolvedMode = resolveAccessDelegationModes(delegationModes);

    return loadTableWithResolvedAuthorization(
        tableIdentifier,
        snapshots,
        ifNoneMatch,
        actionsRequested,
        resolvedMode,
        refreshCredentialsEndpoint);
  }

  private Optional<LoadTableResponse> loadTableWithResolvedAuthorization(
      TableIdentifier tableIdentifier,
      String snapshots,
      IfNoneMatch ifNoneMatch,
      Set<PolarisStorageActions> actionsRequested,
      AccessDelegationMode resolvedMode,
      Optional<String> refreshCredentialsEndpoint) {
    if (ifNoneMatch != null) {
      // Perform freshness-aware table loading if caller specified ifNoneMatch.
      IcebergTableLikeEntity tableEntity = getTableEntity(tableIdentifier);
      if (tableEntity == null || tableEntity.getMetadataLocation() == null) {
        LOGGER
            .atWarn()
            .addKeyValue(StructuredLogKeys.TABLE_IDENTIFIER, tableIdentifier)
            .addKeyValue(StructuredLogKeys.TABLE_ENTITY, tableEntity)
            .log("Failed to getMetadataLocation to generate ETag when loading table");
      } else {
        // TODO: Refactor null-checking into the helper method once we create a more canonical
        // interface for associate etags with entities.
        String tableETag =
            IcebergHttpUtil.generateETagForMetadataFileLocation(tableEntity.getMetadataLocation());
        if (ifNoneMatch.anyMatch(tableETag)) {
          return Optional.empty();
        }
      }
    }

    // TODO: Find a way for the configuration or caller to better express whether to fail or omit
    // when data-access is specified but access delegation grants are not found.
    Table table = baseCatalog.loadTable(tableIdentifier);

    if (table instanceof BaseTable baseTable) {
      TableMetadata tableMetadata = baseTable.operations().current();
      LoadTableResponse response =
          buildLoadTableResponseWithDelegationCredentials(
                  tableIdentifier,
                  tableMetadata,
                  resolvedMode,
                  actionsRequested,
                  refreshCredentialsEndpoint)
              .build();
      return Optional.of(filterResponseToSnapshots(response, snapshots));
    } else if (table instanceof BaseMetadataTable) {
      // metadata tables are loaded on the client side, return NoSuchTableException for now
      throw notFoundExceptionForTableLikeEntity(
          tableIdentifier, PolarisEntitySubType.ICEBERG_TABLE);
    }

    throw new IllegalStateException("Cannot wrap catalog that does not produce BaseTable");
  }

  private LoadTableResponse.Builder buildLoadTableResponseWithDelegationCredentials(
      TableIdentifier tableIdentifier,
      TableMetadata tableMetadata,
      AccessDelegationMode delegationMode,
      Set<PolarisStorageActions> actions,
      Optional<String> refreshCredentialsEndpoint) {
    LoadTableResponse.Builder responseBuilder =
        LoadTableResponse.builder().withTableMetadata(tableMetadata);
    PolarisResolvedPathWrapper resolvedStoragePath =
        CatalogUtils.findResolvedStorageEntity(resolutionManifest, tableIdentifier);

    if (resolvedStoragePath == null) {
      LOGGER.debug(
          "Unable to find storage configuration information for table {}", tableIdentifier);
      return responseBuilder;
    }

    if (!isFederated
        || realmConfig()
            .getConfig(ALLOW_FEDERATED_CATALOGS_CREDENTIAL_VENDING, getResolvedCatalogEntity())) {

      Set<String> tableLocations = StorageUtil.getLocationsUsedByTable(tableMetadata);

      // Validate that the table's locations are still within the catalog's current
      // allowedLocations before vending credentials. This protects against cases where
      // allowedLocations were tightened after the table was created.
      validateTableLocations(tableIdentifier, tableLocations, resolvedStoragePath);
      boolean vendingCredentials = delegationMode == VENDED_CREDENTIALS;
      if (vendingCredentials && baseCatalog instanceof LocalIcebergCatalog localCatalog) {
        localCatalog.validateNoLocationOverlapForCredentialVending(
            tableIdentifier, tableMetadata.location(), tableLocations, resolvedStoragePath);
      }

      // The storage integration decides whether the refresh endpoint ends up in the response, based
      // on whether it vended credentials. Only offer it when this request resolves to credential
      // vending, so a plain metadata load never advertises the credentials endpoint.
      StorageAccessConfig storageAccessConfig =
          storageAccessConfigProvider()
              .getStorageAccessConfig(
                  tableIdentifier,
                  tableLocations,
                  actions,
                  vendingCredentials ? refreshCredentialsEndpoint : Optional.empty(),
                  resolvedStoragePath);
      Map<String, String> credentialConfig = storageAccessConfig.credentials();
      if (vendingCredentials) {
        if (!credentialConfig.isEmpty()) {
          responseBuilder.addAllConfig(credentialConfig);
          responseBuilder.addCredential(
              ImmutableCredential.builder()
                  .prefix(tableMetadata.location())
                  .config(credentialConfig)
                  .build());
        } else {
          Boolean skipCredIndirection =
              realmConfig().getConfig(FeatureConfiguration.SKIP_CREDENTIAL_SUBSCOPING_INDIRECTION);
          Preconditions.checkArgument(
              !storageAccessConfig.supportsCredentialVending() || skipCredIndirection,
              "Credential vending was requested for table %s, but no credentials are available",
              tableIdentifier);
        }
      }
      responseBuilder.addAllConfig(storageAccessConfig.extraProperties());
    }

    return responseBuilder;
  }

  private void validateTableLocations(
      TableIdentifier tableIdentifier,
      Set<String> tableLocations,
      PolarisResolvedPathWrapper resolvedStoragePath) {

    try {
      // Delegate to common validation logic. This is called for both native and federated
      // catalogs before vending credentials to ensure locations are still within the
      // current catalog's allowedLocations (defense against policy changes after table creation).
      CatalogUtils.validateLocationsForTableLike(
          realmConfig(), tableIdentifier, tableLocations, resolvedStoragePath.getRawFullPath());

      LOGGER
          .atInfo()
          .addKeyValue(StructuredLogKeys.TABLE_IDENTIFIER, tableIdentifier)
          .addKeyValue(StructuredLogKeys.TABLE_LOCATIONS, tableLocations)
          .log("Validated table locations for credential vending");
    } catch (ForbiddenException e) {
      LOGGER
          .atError()
          .addKeyValue(StructuredLogKeys.TABLE_IDENTIFIER, tableIdentifier)
          .addKeyValue(StructuredLogKeys.TABLE_LOCATIONS, tableLocations)
          .log("Table locations validation failed for credential vending");
      throw new ForbiddenException(
          "Table '%s' has locations outside the catalog's current allowed locations: %s",
          tableIdentifier, e.getMessage());
    }
  }

  private UpdateTableRequest applyUpdateFilters(UpdateTableRequest request) {
    // Certain MetadataUpdates need to be explicitly transformed to achieve the same behavior
    // as using a local Catalog client via TableBuilder.
    TableIdentifier identifier = request.identifier();
    List<UpdateRequirement> requirements = request.requirements();
    List<MetadataUpdate> updates =
        request.updates().stream()
            .map(update -> {
              if (!isFederated && update instanceof MetadataUpdate.SetLocation setLocation) {
                String requestedLocation = setLocation.location();
                String filteredLocation =
                    ((LocalIcebergCatalog) baseCatalog)
                        .transformTableLikeLocation(identifier, requestedLocation);
                return new MetadataUpdate.SetLocation(filteredLocation);
              } else {
                return update;
              }
            })
            .toList();
    return UpdateTableRequest.create(identifier, requirements, updates);
  }

  public LoadTableResponse updateTable(
      TableIdentifier tableIdentifier, UpdateTableRequest request) {
    ensureResolutionManifestForTable(tableIdentifier);
    // Pre-resolve once so we can read catalog-scoped config from the shared manifest before
    // deriving the final per-update operation set.
    AuthorizationState authorizationState = new AuthorizationState(resolutionManifest);
    authorizer()
        .resolveAuthorizationInputs(
            authorizationState,
            new AuthorizationRequest(
                polarisPrincipal(),
                List.of(
                    new SingleTargetAuthorizationIntent(
                        PolarisAuthorizableOperation.UPDATE_TABLE,
                        PolarisSecurableMapper.tableLike(catalogName(), tableIdentifier)))));

    EnumSet<PolarisAuthorizableOperation> authorizableOperations =
        getUpdateTableAuthorizableOperations(request, getResolvedCatalogEntity());

    authorizeBasicTableLikeOperationsOrThrow(
        authorizationState,
        authorizableOperations,
        PolarisEntitySubType.ICEBERG_TABLE,
        tableIdentifier);

    CatalogEntity catalog = getResolvedCatalogEntity();
    if (catalog.isStaticFacade()) {
      throw new BadRequestException("Cannot update table on static-facade external catalogs.");
    }
    rejectClientSpecifiedLocationIfDisallowed(request);

    // Idempotency replay: on a retry the update already committed and stamped the key onto the
    // table entity's internal properties (atomically with the metadata change). Re-applying would
    // fail the request's requirements against the already-advanced table, so replay the success by
    // returning current catalog state instead.
    if (idempotencyRequestContext().isActive()) {
      UUID idempotencyKey = requireNonNull(idempotencyRequestContext().pendingKey());
      LoadTableResponse replay = replayIfKeyLive(tableIdentifier, idempotencyKey);
      if (replay != null) {
        return replay;
      }
      try {
        return catalogHandlerUtils()
            .updateTable(baseCatalog, tableIdentifier, applyUpdateFilters(request));
      } catch (CommitFailedException e) {
        // Concurrent same-key update: the race winner committed the key atomically with its
        // metadata change, so a single fresh lookup is enough to replay instead of surfacing 409.
        LoadTableResponse raceReplay = replayIfKeyLive(tableIdentifier, idempotencyKey);
        if (raceReplay != null) {
          return raceReplay;
        }
        throw e;
      }
    }

    return catalogHandlerUtils()
        .updateTable(baseCatalog, tableIdentifier, applyUpdateFilters(request));
  }

  /**
   * Returns the current table state when {@code idempotencyKey} is already recorded live on the
   * table entity (i.e. a prior request with this key already committed), so the caller can replay
   * that success instead of re-applying the update; returns {@code null} when the key is not live
   * and the update should proceed normally.
   */
  private @Nullable LoadTableResponse replayIfKeyLive(
      TableIdentifier tableIdentifier, UUID idempotencyKey) {
    IcebergTableLikeEntity entity = passthroughResolveTableEntityForIdempotency(tableIdentifier);
    if (entity != null
        && EntityIdempotency.hasLiveKey(
            entity.getInternalPropertiesAsMap(), idempotencyKey, clock().instant())) {
      return catalogHandlerUtils().loadTable(baseCatalog, tableIdentifier);
    }
    return null;
  }

  public LoadTableResponse updateTableForStagedCreate(
      TableIdentifier tableIdentifier, UpdateTableRequest request) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.UPDATE_TABLE_FOR_STAGED_CREATE;
    authorizeCreateTableLikeUnderNamespaceOperationOrThrow(op, tableIdentifier);

    CatalogEntity catalog = getResolvedCatalogEntity();
    if (catalog.isStaticFacade()) {
      throw new BadRequestException("Cannot update table on static-facade external catalogs.");
    }
    return catalogHandlerUtils()
        .updateTable(baseCatalog, tableIdentifier, applyUpdateFilters(request));
  }

  public void dropTableWithoutPurge(TableIdentifier tableIdentifier) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.DROP_TABLE_WITHOUT_PURGE;
    resolveAndAuthorizeBasicTableLikeOperationOrThrow(
        op, PolarisEntitySubType.ICEBERG_TABLE, tableIdentifier);

    catalogHandlerUtils().dropTable(baseCatalog, tableIdentifier);
  }

  public void dropTableWithPurge(TableIdentifier tableIdentifier) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.DROP_TABLE_WITH_PURGE;
    resolveAndAuthorizeBasicTableLikeOperationOrThrow(
        op, PolarisEntitySubType.ICEBERG_TABLE, tableIdentifier);

    CatalogEntity catalog = getResolvedCatalogEntity();
    if (catalog.isStaticFacade()) {
      throw new BadRequestException("Cannot drop table on static-facade external catalogs.");
    }
    catalogHandlerUtils().purgeTable(baseCatalog, tableIdentifier);
  }

  public void tableExists(TableIdentifier tableIdentifier) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.TABLE_EXISTS;
    resolveAndAuthorizeBasicTableLikeOperationOrThrow(
        op, PolarisEntitySubType.ICEBERG_TABLE, tableIdentifier);

    // Resolution above already established that the table exists, so a local catalog needs no
    // further check. A federated catalog serves it from the remote system, which therefore has
    // to answer.
    if (!(baseCatalog instanceof LocalIcebergCatalog)) {
      // tableExists cannot answer for an identifier that could name a synthetic metadata table:
      // Hadoop and Hive report ns.orders.snapshots as present while loadTable rejects it as not
      // found, so HEAD would answer 204 where GET answers 404. A metadata table always ends in a
      // MetadataTableType name, and nothing stops an ordinary table from carrying one of those
      // names too, so only a load can tell the two apart.
      if (MetadataTableType.from(tableIdentifier.name()) != null) {
        catalogHandlerUtils().loadTable(baseCatalog, tableIdentifier);
      } else if (!baseCatalog.tableExists(tableIdentifier)) {
        throw notFoundExceptionForTableLikeEntity(
            tableIdentifier, PolarisEntitySubType.ICEBERG_TABLE);
      }
    }
  }

  public void renameTable(RenameTableRequest request) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.RENAME_TABLE;
    authorizeRenameTableLikeOperationOrThrow(
        op, PolarisEntitySubType.ICEBERG_TABLE, request.source(), request.destination());

    CatalogEntity catalog = getResolvedCatalogEntity();
    if (catalog.isStaticFacade()) {
      throw new BadRequestException("Cannot rename table on static-facade external catalogs.");
    }
    catalogHandlerUtils().renameTable(baseCatalog, request);
  }

  public void commitTransaction(CommitTransactionRequest commitTransactionRequest) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.COMMIT_TRANSACTION;
    // TODO: The authz actually needs to detect hidden updateForStagedCreate UpdateTableRequests
    // and have some kind of per-item conditional privilege requirement if we want to make it
    // so that only the stageCreate updates need TABLE_CREATE whereas everything else only
    // needs TABLE_WRITE_PROPERTIES.
    authorizeCollectionOfTableLikeOperationOrThrow(
        op,
        PolarisEntitySubType.ICEBERG_TABLE,
        commitTransactionRequest.tableChanges().stream()
            .map(UpdateTableRequest::identifier)
            .toList());
    CatalogEntity catalog = getResolvedCatalogEntity();
    if (catalog.isStaticFacade()) {
      throw new BadRequestException("Cannot update table on static-facade external catalogs.");
    }

    if (isFederated) {
      throw new BadRequestException(
          "Unsupported operation: commitTransaction with baseCatalog type: %s",
          baseCatalog.getClass().getName());
    }

    // Swap in TransactionWorkspaceMetaStoreManager for all mutations made by this baseCatalog to
    // only go into an in-memory collection that we can commit as a single atomic unit after all
    // validations.
    TransactionWorkspaceMetaStoreManager transactionMetaStoreManager =
        new TransactionWorkspaceMetaStoreManager(diagnostics(), metaStoreManager());

    List<MetadataFileCleanup> pendingCleanups = new ArrayList<>();

    ((LocalIcebergCatalog) baseCatalog)
        .setMetaStoreManager(transactionMetaStoreManager, pendingCleanups::add);

    // Group all changes by table identifier to handle them atomically.
    // This prevents conflicts when multiple changes target the same table entity.
    // LinkedHashMap preserves insertion order for deterministic processing.
    Map<TableIdentifier, List<UpdateTableRequest>> changesByTable = new LinkedHashMap<>();
    for (UpdateTableRequest change : commitTransactionRequest.tableChanges()) {
      if (CatalogHandlerUtils.isCreate(change)) {
        throw new BadRequestException(
            "Unsupported operation: commitTranaction with updateForStagedCreate: %s", change);
      }
      changesByTable.computeIfAbsent(change.identifier(), k -> new ArrayList<>()).add(change);
    }

    // Process each table's changes in order.
    // Note: All UpdateTableRequests for a given table are coalesced into a single metadata
    // update and a single tableOps.commit(), which results in one Polaris entity update per
    // table. This is subtly different from applying each UpdateTableRequest as an independent
    // commit (as if each were under a lock). Requirements are still validated sequentially
    // against the evolving metadata, so conflicts are detected correctly.
    // See also the TODO in TransactionWorkspaceMetaStoreManager for a more general (but more
    // complex) alternative that would intercept at the MetaStoreManager layer.
    Map<TableIdentifier, TableMetadata> tableMetadataByIdentifier = new LinkedHashMap<>();
    Map<TableIdentifier, FileIO> tableFileIOs = new HashMap<>();
    boolean persistenceAttempted = false;
    try {
      changesByTable.forEach((tableIdentifier, changes) -> {
        Table table = baseCatalog.loadTable(tableIdentifier);
        if (!(table instanceof BaseTable baseTable)) {
          throw new IllegalStateException("Cannot wrap catalog that does not produce BaseTable");
        }

        TableOperations tableOps = baseTable.operations();
        TableMetadata baseMetadata = tableOps.current();

        // Apply each change sequentially: validate requirements against current state,
        // then apply updates. This ensures conflicts are detected (e.g., if two changes
        // both expect schema ID 0, the second will fail after the first increments it).
        TableMetadata currentMetadata = baseMetadata;
        for (UpdateTableRequest change : changes) {
          // A multi-table transaction must not be a way to bypass the caller-specified-location
          // gate enforced on the single-table updateTable path.
          rejectClientSpecifiedLocationIfDisallowed(change);

          // Validate requirements against the current metadata state
          final TableMetadata metadataForValidation = currentMetadata;
          change.requirements().forEach(requirement -> requirement.validate(metadataForValidation));

          // TODO: Refactor to share/reconcile the update-application logic below with
          // CatalogHandlerUtils to avoid divergence as complexity grows.
          TableMetadata.Builder metadataBuilder = TableMetadata.buildFrom(currentMetadata);
          for (MetadataUpdate singleUpdate : change.updates()) {
            // Apply updates to builder
            try {
              singleUpdate.applyTo(metadataBuilder);
            } catch (RetryableValidationException e) {
              // Surface as a retryable 409, matching CatalogHandlerUtils.commit.
              throw new CommitFailedException(
                  e, "Validation failed, please retry: %s", e.getMessage());
            }
          }

          // Update currentMetadata to reflect this change for subsequent requirement validation
          currentMetadata = metadataBuilder.build();
        }

        // Commit all accumulated changes for this table in a single atomic operation.
        // The delete logic (set above to collectCleanup) will record instead of delete.
        if (!currentMetadata.changes().isEmpty()) {
          tableOps.commit(baseMetadata, currentMetadata);
          tableFileIOs.put(tableIdentifier, tableOps.io());
        }

        tableMetadataByIdentifier.put(tableIdentifier, currentMetadata);
      });

      List<EntityWithPath> pendingUpdates = transactionMetaStoreManager.getPendingUpdates();
      persistenceAttempted = true;
      EntitiesResult result =
          metaStoreManager()
              .updateEntitiesPropertiesIfNotChanged(
                  callContext().getPolarisCallContext(), pendingUpdates);
      if (!result.isSuccess()) {
        // TODO: Retries on failure
        throw new CommitFailedException(
            "Transaction commit failed with status: %s, extraInfo: %s",
            result.getReturnStatus(), result.getExtraInformation());
      }
    } catch (RuntimeException e) {
      // No catalog entity is persisted until updateEntitiesPropertiesIfNotChanged is reached, so a
      // failure before it leaves a definite orphan whatever its type. Once it has been attempted,
      // only delete on known failures: an ambiguous outcome must leave the files in place. Same
      // rule as doCommit.
      if (!persistenceAttempted || LocalIcebergCatalog.shouldCleanupMetadataOnCommitFailure(e)) {
        cleanupWrittenMetadataFiles(
            writtenMetadataFiles(transactionMetaStoreManager.getPendingUpdates(), tableFileIOs));
      }
      throw e;
    }

    // It is now safe to delete removed metadata files for all tables that were part of
    // this transaction (if the table has write.metadata.delete-after-commit.enabled).
    // Because we reach here, the DB pointers have been updated to the new metadata.
    for (MetadataFileCleanup cleanup : pendingCleanups) {
      cleanup.deleteRemovedMetadataFiles();
    }

    eventAttributeMap().put(EventAttributes.TABLE_METADATAS, tableMetadataByIdentifier);
  }

  /**
   * Returns the metadata files written during a transaction, derived from the buffered entity
   * updates rather than from {@code tableOps.current()}: {@code requestRefresh()} triggers {@code
   * doRefresh()} against the store, where the entity has not been persisted yet.
   */
  private static List<FileToDelete> writtenMetadataFiles(
      List<EntityWithPath> pendingUpdates, Map<TableIdentifier, FileIO> tableFileIOs) {
    return pendingUpdates.stream()
        .map(ewp -> IcebergTableLikeEntity.of(ewp.entity()))
        .filter(entity -> entity != null && entity.getMetadataLocation() != null)
        .filter(entity -> tableFileIOs.containsKey(entity.getTableIdentifier()))
        .map(entity ->
            new FileToDelete(
                tableFileIOs.get(entity.getTableIdentifier()), entity.getMetadataLocation()))
        .toList();
  }

  record FileToDelete(FileIO io, String location) {
    void cleanup() {
      try {
        io.deleteFile(location);
      } catch (Exception e) {
        LOGGER.warn("Failed to clean up metadata file {} after commit failure", location, e);
      }
    }
  }

  static void cleanupWrittenMetadataFiles(List<FileToDelete> writtenMetadataFiles) {
    writtenMetadataFiles.forEach(FileToDelete::cleanup);
  }

  public ListTablesResponse listViews(Namespace namespace, String pageToken, Integer pageSize) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.LIST_VIEWS;
    boolean filter = authorizeListOrRequireFiltering(op, namespace);

    if (isFederated) {
      ListTablesResponse response =
          catalogHandlerUtils()
              .listViews(
                  viewCatalogOrThrow("listViews"),
                  namespace,
                  boundedPageToken(pageToken),
                  boundedPageSize(pageSize));
      rejectIncompleteListing(pageToken, pageSize, response.nextPageToken());
      if (!filter) {
        return response;
      }
      List<TableIdentifier> visible = filterTableIdentifiers(response.identifiers(), op);
      return ListTablesResponse.builder()
          .addAll(visible)
          .nextPageToken(response.nextPageToken())
          .build();
    } else {
      PageToken pageRequest =
          PageToken.build(pageToken, pageSize, maxPageSize(), this::shouldDecodeToken);
      var results = ((LocalIcebergCatalog) baseCatalog).listViews(namespace, pageRequest);
      rejectIncompleteListing(pageToken, pageSize, results.encodedResponseToken());
      List<TableIdentifier> items =
          filter ? filterTableIdentifiers(results.items(), op) : results.items();
      return ListTablesResponse.builder()
          .addAll(items)
          .nextPageToken(results.encodedResponseToken())
          .build();
    }
  }

  private ViewCatalog viewCatalogOrThrow(String operation) {
    if (viewCatalog == null) {
      throw new BadRequestException(
          "Unsupported operation: %s with baseCatalog type: %s",
          operation, baseCatalog.getClass().getName());
    }
    return viewCatalog;
  }

  public LoadViewResponse createView(Namespace namespace, CreateViewRequest request) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.CREATE_VIEW;
    authorizeCreateTableLikeUnderNamespaceOperationOrThrow(
        op, TableIdentifier.of(namespace, request.name()));

    rejectClientSpecifiedLocationIfDisallowed(request.location(), request.properties());

    CatalogEntity catalog = getResolvedCatalogEntity();
    if (catalog.isStaticFacade()) {
      throw new BadRequestException("Cannot create view on static-facade external catalogs.");
    }
    return catalogHandlerUtils().createView(viewCatalogOrThrow("createView"), namespace, request);
  }

  public LoadViewResponse registerView(Namespace namespace, RegisterViewRequest request) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.REGISTER_VIEW;
    authorizeCreateTableLikeUnderNamespaceOperationOrThrow(
        op, TableIdentifier.of(namespace, request.name()));

    return catalogHandlerUtils()
        .registerView(viewCatalogOrThrow("registerView"), namespace, request);
  }

  public LoadViewResponse loadView(TableIdentifier viewIdentifier) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.LOAD_VIEW;
    resolveAndAuthorizeBasicTableLikeOperationOrThrow(
        op, PolarisEntitySubType.ICEBERG_VIEW, viewIdentifier);

    return catalogHandlerUtils().loadView(viewCatalogOrThrow("loadView"), viewIdentifier);
  }

  public LoadViewResponse replaceView(TableIdentifier viewIdentifier, UpdateTableRequest request) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.REPLACE_VIEW;
    resolveAndAuthorizeBasicTableLikeOperationOrThrow(
        op, PolarisEntitySubType.ICEBERG_VIEW, viewIdentifier);

    CatalogEntity catalog = getResolvedCatalogEntity();
    if (catalog.isStaticFacade()) {
      throw new BadRequestException("Cannot replace view on static-facade external catalogs.");
    }
    rejectClientSpecifiedLocationIfDisallowed(request);
    return catalogHandlerUtils()
        .updateView(viewCatalogOrThrow("replaceView"), viewIdentifier, applyUpdateFilters(request));
  }

  public void dropView(TableIdentifier viewIdentifier) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.DROP_VIEW;
    resolveAndAuthorizeBasicTableLikeOperationOrThrow(
        op, PolarisEntitySubType.ICEBERG_VIEW, viewIdentifier);

    catalogHandlerUtils().dropView(viewCatalogOrThrow("dropView"), viewIdentifier);
  }

  public void viewExists(TableIdentifier viewIdentifier) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.VIEW_EXISTS;
    resolveAndAuthorizeBasicTableLikeOperationOrThrow(
        op, PolarisEntitySubType.ICEBERG_VIEW, viewIdentifier);

    // Resolution above already established that the view exists, so a local catalog needs no
    // further check. A federated catalog serves it from the remote system, which therefore has
    // to answer.
    if (!(baseCatalog instanceof LocalIcebergCatalog)) {
      if (!viewCatalogOrThrow("viewExists").viewExists(viewIdentifier)) {
        throw notFoundExceptionForTableLikeEntity(
            viewIdentifier, PolarisEntitySubType.ICEBERG_VIEW);
      }
    }
  }

  public void renameView(RenameTableRequest request) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.RENAME_VIEW;
    authorizeRenameTableLikeOperationOrThrow(
        op, PolarisEntitySubType.ICEBERG_VIEW, request.source(), request.destination());

    CatalogEntity catalog = getResolvedCatalogEntity();
    if (catalog.isStaticFacade()) {
      throw new BadRequestException("Cannot rename view on static-facade external catalogs.");
    }
    catalogHandlerUtils().renameView(viewCatalogOrThrow("renameView"), request);
  }

  @VisibleForTesting
  @NonNull LoadTableResponse filterResponseToSnapshots(
      LoadTableResponse loadTableResponse, String snapshots) {
    if (snapshots == null || snapshots.equalsIgnoreCase(SNAPSHOTS_ALL)) {
      return loadTableResponse;
    } else if (snapshots.equalsIgnoreCase(SNAPSHOTS_REFS)) {
      TableMetadata metadata = loadTableResponse.tableMetadata();

      // suppressHistoricalSnapshots() preserves metadataLocation() while dropping unreferenced
      // snapshots, matching org.apache.iceberg.rest.CatalogHandlers#loadTable's REFS case.
      // Dropping a snapshot also drops its statistics and partition statistics, which the builder
      // records as RemoveStatistics/RemovePartitionStatistics changes; build() rejects any change
      // alongside a metadata location. The response is a view of the already-committed metadata
      // file, not a new commit, so the change log is discarded.
      TableMetadata filteredMetadata =
          TableMetadata.buildFrom(metadata)
              .withMetadataLocation(metadata.metadataFileLocation())
              .suppressHistoricalSnapshots()
              .discardChanges()
              .build();

      return LoadTableResponse.builder()
          .withTableMetadata(filteredMetadata)
          .addAllConfig(loadTableResponse.config())
          .addAllCredentials(loadTableResponse.credentials())
          .build();
    } else {
      throw new IllegalArgumentException("Unrecognized snapshots: " + snapshots);
    }
  }

  private EnumSet<PolarisAuthorizableOperation> getUpdateTableAuthorizableOperations(
      UpdateTableRequest request, CatalogEntity catalogEntity) {
    boolean useFineGrainedOperations =
        realmConfig()
            .getConfig(
                FeatureConfiguration.ENABLE_FINE_GRAINED_UPDATE_TABLE_PRIVILEGES, catalogEntity);

    if (useFineGrainedOperations) {
      EnumSet<PolarisAuthorizableOperation> actions =
          request.updates().stream()
              .map(update ->
                  switch (update) {
                    case MetadataUpdate.AssignUUID assignUuid ->
                        PolarisAuthorizableOperation.ASSIGN_TABLE_UUID;
                    case MetadataUpdate.UpgradeFormatVersion upgradeFormat ->
                        PolarisAuthorizableOperation.UPGRADE_TABLE_FORMAT_VERSION;
                    case MetadataUpdate.AddSchema addSchema ->
                        PolarisAuthorizableOperation.ADD_TABLE_SCHEMA;
                    case MetadataUpdate.SetCurrentSchema setCurrentSchema ->
                        PolarisAuthorizableOperation.SET_TABLE_CURRENT_SCHEMA;
                    case MetadataUpdate.AddPartitionSpec addPartitionSpec ->
                        PolarisAuthorizableOperation.ADD_TABLE_PARTITION_SPEC;
                    case MetadataUpdate.AddSortOrder addSortOrder ->
                        PolarisAuthorizableOperation.ADD_TABLE_SORT_ORDER;
                    case MetadataUpdate.SetDefaultSortOrder setDefaultSortOrder ->
                        PolarisAuthorizableOperation.SET_TABLE_DEFAULT_SORT_ORDER;
                    case MetadataUpdate.AddSnapshot addSnapshot ->
                        PolarisAuthorizableOperation.ADD_TABLE_SNAPSHOT;
                    case MetadataUpdate.SetSnapshotRef setSnapshotRef ->
                        PolarisAuthorizableOperation.SET_TABLE_SNAPSHOT_REF;
                    case MetadataUpdate.RemoveSnapshots removeSnapshots ->
                        PolarisAuthorizableOperation.REMOVE_TABLE_SNAPSHOTS;
                    case MetadataUpdate.RemoveSnapshotRef removeSnapshotRef ->
                        PolarisAuthorizableOperation.REMOVE_TABLE_SNAPSHOT_REF;
                    case MetadataUpdate.SetLocation setLocation ->
                        PolarisAuthorizableOperation.SET_TABLE_LOCATION;
                    case MetadataUpdate.SetProperties setProperties ->
                        PolarisAuthorizableOperation.SET_TABLE_PROPERTIES;
                    case MetadataUpdate.RemoveProperties removeProperties ->
                        PolarisAuthorizableOperation.REMOVE_TABLE_PROPERTIES;
                    case MetadataUpdate.SetStatistics setStatistics ->
                        PolarisAuthorizableOperation.SET_TABLE_STATISTICS;
                    case MetadataUpdate.RemoveStatistics removeStatistics ->
                        PolarisAuthorizableOperation.REMOVE_TABLE_STATISTICS;
                    case MetadataUpdate.RemovePartitionSpecs removePartitionSpecs ->
                        PolarisAuthorizableOperation.REMOVE_TABLE_PARTITION_SPECS;
                    default ->
                        PolarisAuthorizableOperation
                            .UPDATE_TABLE; // Fallback for unknown update types
                  })
              .collect(
                  () -> EnumSet.noneOf(PolarisAuthorizableOperation.class),
                  EnumSet::add,
                  EnumSet::addAll);

      // If there are no MetadataUpdates, then default to the UPDATE_TABLE operation.
      if (actions.isEmpty()) {
        actions.add(PolarisAuthorizableOperation.UPDATE_TABLE);
      }

      return actions;
    } else {
      return EnumSet.of(PolarisAuthorizableOperation.UPDATE_TABLE);
    }
  }

  /**
   * Resolves the access delegation mode by delegating to the configured {@link
   * AccessDelegationModeResolver}.
   *
   * <p>Remote signing is not implemented yet. Whenever the resolver settles on {@link
   * AccessDelegationMode#REMOTE_SIGNING}, either because the client asked for it alone or because
   * credential vending is not possible for the catalog and the client offered remote signing as the
   * alternative, the request fails fast with a message that tells the client what to do. This
   * matches how a vended-credentials-only request behaves when no credentials can be vended.
   *
   * @param requestedModes The non-empty set of delegation modes requested by the client
   * @return The resolved access delegation mode, or {@link AccessDelegationMode#NONE} if no
   *     delegation mode was resolved
   */
  protected AccessDelegationMode resolveAccessDelegationModes(
      EnumSet<AccessDelegationMode> requestedModes) {

    CatalogEntity catalogEntity = getResolvedCatalogEntity();
    AccessDelegationMode resolvedMode =
        accessDelegationModeResolver().resolve(requestedModes, catalogEntity);

    // TODO remove when remote signing is implemented
    if (resolvedMode == AccessDelegationMode.REMOTE_SIGNING) {
      throw new IllegalArgumentException(
          "This catalog cannot vend credentials or sign requests; request without "
              + "X-Iceberg-Access-Delegation and configure storage credentials on the client");
    }

    return resolvedMode;
  }

  @Override
  public void close() throws Exception {
    if (baseCatalog instanceof Closeable closeable) {
      closeable.close();
    }
  }

  private StorageAccessConfig vendCredentials(
      TableIdentifier tableIdentifier,
      String baseLocation,
      Set<String> tableLocations,
      Set<PolarisStorageActions> actionsRequested,
      Optional<String> refreshCredentialsEndpoint) {
    PolarisResolvedPathWrapper resolvedStoragePath =
        CatalogUtils.findResolvedStorageEntity(resolutionManifest, tableIdentifier);
    if (resolvedStoragePath == null) {
      LOGGER.debug(
          "Unable to find storage configuration information for table {}", tableIdentifier);
      return null;
    }

    // Re-validate before vending in case this is called from other paths in the future.
    // Primary validation for loadCredentials and delegation happens at call sites.
    validateTableLocations(tableIdentifier, tableLocations, resolvedStoragePath);
    if (baseCatalog instanceof LocalIcebergCatalog localCatalog) {
      localCatalog.validateNoLocationOverlapForCredentialVending(
          tableIdentifier, baseLocation, tableLocations, resolvedStoragePath);
    }

    return storageAccessConfigProvider()
        .getStorageAccessConfig(
            tableIdentifier,
            tableLocations,
            actionsRequested,
            refreshCredentialsEndpoint,
            resolvedStoragePath);
  }

  private ImmutableLoadCredentialsResponse fallbackToFullLoadTable(
      TableIdentifier tableIdentifier,
      Optional<String> refreshCredentialsEndpoint,
      Set<PolarisStorageActions> actionsRequested) {
    AccessDelegationMode resolvedMode =
        resolveAccessDelegationModes(EnumSet.of(VENDED_CREDENTIALS));
    LoadTableResponse loadTableResponse =
        loadTableWithResolvedAuthorization(
                tableIdentifier,
                "all",
                null,
                actionsRequested,
                resolvedMode,
                refreshCredentialsEndpoint)
            .orElseThrow();
    return ImmutableLoadCredentialsResponse.builder()
        .credentials(loadTableResponse.credentials())
        .build();
  }

  /**
   * Authorizes a LIST operation on its container and reports whether the results must be filtered
   * per entity.
   *
   * <p>A caller allowed {@code listOperation} on the container sees every child, so no filtering is
   * needed. A caller denied it is forbidden, unless {@code ENABLE_ENTITY_LEVEL_LIST_FILTERING} is
   * enabled for the catalog, in which case the list is returned filtered to the children the caller
   * may see individually (see {@link #entityVisibilityOperation}).
   *
   * @return {@code true} if the caller was denied on the container and the results must be filtered
   */
  private boolean authorizeListOrRequireFiltering(
      PolarisAuthorizableOperation listOperation, Namespace container) {
    AuthorizationDecision decision = authorizeBasicNamespaceOperation(listOperation, container);
    boolean filter =
        !decision.isAllowed()
            && realmConfig()
                .getConfig(ENABLE_ENTITY_LEVEL_LIST_FILTERING, getResolvedCatalogEntity());
    if (!filter) {
      decision.throwIfDenied();
    }
    initializeCatalog();
    return filter;
  }

  /**
   * Maps a container-scoped LIST operation to the entity-scoped operation used to decide whether an
   * individual candidate is visible.
   *
   * <p>The two are deliberately distinct. The container operation decides whether the caller sees
   * every child, while the entity operation, checked only when the container operation is denied,
   * asks whether this one entity may be seen. Keeping them separate lets authorizers require a
   * different permission per entity -- the built-in RBAC authorizer maps the entity operations to
   * the {@code *_READ_PROPERTIES} privileges.
   */
  private static PolarisAuthorizableOperation entityVisibilityOperation(
      PolarisAuthorizableOperation listOperation) {
    return switch (listOperation) {
      case LIST_NAMESPACES -> PolarisAuthorizableOperation.LIST_NAMESPACE;
      case LIST_TABLES -> PolarisAuthorizableOperation.LIST_TABLE;
      case LIST_VIEWS -> PolarisAuthorizableOperation.LIST_VIEW;
      default ->
          throw new IllegalArgumentException("Not a filterable list operation: " + listOperation);
    };
  }

  /** One filtering candidate: the entity, the path it resolves under, and its visibility intent. */
  private record Candidate<T>(T entity, ResolverPath path, AuthorizationIntent intent) {}

  private <T> List<T> filterEntities(
      List<T> entities,
      Function<T, ResolverPath> toResolverPath,
      Function<T, PolarisSecurable> toSecurable,
      PolarisAuthorizableOperation op) {
    if (entities.isEmpty()) {
      return entities;
    }
    var principal = polarisPrincipal();
    PolarisAuthorizableOperation entityOp = entityVisibilityOperation(op);
    List<Candidate<T>> candidates = new ArrayList<>(entities.size());
    for (T entity : entities) {
      candidates.add(
          new Candidate<>(
              entity,
              toResolverPath.apply(entity),
              new SingleTargetAuthorizationIntent(entityOp, toSecurable.apply(entity))));
    }

    PolarisResolutionManifest filterManifest = newResolutionManifest();
    candidates.forEach(candidate -> filterManifest.addPath(candidate.path()));
    AuthorizationState authzState = new AuthorizationState(filterManifest);

    // Requests are built before resolution so the authorizer decides what to resolve, same as
    // in the single-request path.
    authorizer()
        .resolveAuthorizationInputs(
            authzState,
            new AuthorizationBatchRequest(
                principal, candidates.stream().map(Candidate::intent).toList()));

    // Look each path up under the same key addPath registered it with, so the lookup key cannot
    // drift from the registered one. Unresolvable candidates (e.g. deleted between list and
    // filter) are dropped silently.
    List<Candidate<T>> resolvable =
        candidates.stream()
            .filter(candidate ->
                filterManifest.getResolvedPath(ResolvedPathKey.of(candidate.path()), true) != null)
            .toList();

    List<AuthorizationDecision> decisions =
        authorizer()
            .authorize(
                authzState,
                new AuthorizationBatchRequest(
                    principal, resolvable.stream().map(Candidate::intent).toList()));
    Preconditions.checkState(
        decisions.size() == resolvable.size(),
        "Authorizer returned %s decisions for %s requests",
        decisions.size(),
        resolvable.size());
    return IntStream.range(0, resolvable.size())
        .filter(i -> decisions.get(i).isAllowed())
        .mapToObj(i -> resolvable.get(i).entity())
        .toList();
  }

  /**
   * Returns a namespace as a {@link PolarisSecurable} rooted at {@link #catalogName()}.
   *
   * <p>The path is: {@code [CATALOG, NAMESPACE, ...NAMESPACE]} — one NAMESPACE segment per level.
   */
  private PolarisSecurable namespacePolarisSecurable(Namespace ns) {
    PathSegment catalogSegment = new PathSegment(PolarisEntityType.CATALOG, catalogName());
    PathSegment[] nsSegments =
        Arrays.stream(ns.levels())
            .map(level -> new PathSegment(PolarisEntityType.NAMESPACE, level))
            .toArray(PathSegment[]::new);
    return PolarisSecurable.of(catalogSegment, nsSegments);
  }

  /**
   * Returns a table/view identifier as a {@link PolarisSecurable} rooted at {@link #catalogName()}.
   *
   * <p>The path is: {@code [CATALOG, NAMESPACE..., TABLE_LIKE]}.
   */
  private PolarisSecurable tableLikePolarisSecurable(TableIdentifier id) {
    PathSegment catalogSegment = new PathSegment(PolarisEntityType.CATALOG, catalogName());
    PathSegment[] rest =
        Stream.concat(
                Arrays.stream(id.namespace().levels())
                    .map(level -> new PathSegment(PolarisEntityType.NAMESPACE, level)),
                Stream.of(new PathSegment(PolarisEntityType.TABLE_LIKE, id.name())))
            .toArray(PathSegment[]::new);
    return PolarisSecurable.of(catalogSegment, rest);
  }

  /**
   * Filters {@code namespaces} to those the caller is authorized to see under {@code op}.
   *
   * <p>Creates a single manifest for all child namespaces, resolves it once, and batch-authorizes.
   * Namespaces that cannot be resolved (e.g. deleted between list and filter) are excluded
   * silently.
   */
  private List<Namespace> filterNamespaces(
      List<Namespace> namespaces, PolarisAuthorizableOperation op) {
    return filterEntities(
        namespaces,
        ns -> new ResolverPath(Arrays.asList(ns.levels()), PolarisEntityType.NAMESPACE, true),
        this::namespacePolarisSecurable,
        op);
  }

  private List<TableIdentifier> filterTableIdentifiers(
      List<TableIdentifier> identifiers, PolarisAuthorizableOperation op) {
    return filterEntities(
        identifiers,
        id ->
            new ResolverPath(
                PolarisCatalogHelpers.tableIdentifierToList(id),
                PolarisEntityType.TABLE_LIKE,
                true),
        this::tableLikePolarisSecurable,
        op);
  }
}
