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

import static org.apache.polaris.core.config.FeatureConfiguration.ENABLE_ENTITY_LEVEL_LIST_FILTERING;
import static org.apache.polaris.core.config.FeatureConfiguration.LIST_PAGINATION_ENABLED;
import static org.apache.polaris.core.config.FeatureConfiguration.LIST_PAGINATION_MAX_PAGE_SIZE;
import static org.apache.polaris.service.catalog.AccessDelegationMode.NONE;
import static org.apache.polaris.service.catalog.AccessDelegationMode.REMOTE_SIGNING;
import static org.apache.polaris.service.catalog.AccessDelegationMode.VENDED_CREDENTIALS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import jakarta.enterprise.inject.Instance;
import java.time.Clock;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.GenericStatisticsFile;
import org.apache.iceberg.ImmutableGenericPartitionStatisticsFile;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionStatisticsFile;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Catalog.TableBuilder;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SessionCatalog;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.catalog.ViewCatalog;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NoSuchViewException;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.rest.HTTPRequest;
import org.apache.iceberg.rest.ParserContext;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.rest.RESTCatalogAdapter;
import org.apache.iceberg.rest.RESTResponse;
import org.apache.iceberg.rest.credentials.Credential;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.ImmutableRegisterTableRequest;
import org.apache.iceberg.rest.requests.RegisterTableRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.ErrorResponse;
import org.apache.iceberg.rest.responses.ImmutableLoadCredentialsResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.types.Types;
import org.apache.polaris.core.PolarisDiagnostics;
import org.apache.polaris.core.auth.AuthorizationDecision;
import org.apache.polaris.core.auth.AuthorizationRequest;
import org.apache.polaris.core.auth.AuthorizationState;
import org.apache.polaris.core.auth.PolarisAuthorizableOperation;
import org.apache.polaris.core.auth.PolarisAuthorizer;
import org.apache.polaris.core.auth.PolarisPrincipal;
import org.apache.polaris.core.catalog.FederatedCatalogFactory;
import org.apache.polaris.core.catalog.LocalCatalogFactory;
import org.apache.polaris.core.collection.AttributeMap;
import org.apache.polaris.core.collection.MutableAttributeMap;
import org.apache.polaris.core.config.FeatureConfiguration;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.connection.ConnectionConfigInfoDpo;
import org.apache.polaris.core.connection.ConnectionType;
import org.apache.polaris.core.context.CallContext;
import org.apache.polaris.core.context.RealmContext;
import org.apache.polaris.core.credentials.PolarisCredentialManager;
import org.apache.polaris.core.entity.CatalogEntity;
import org.apache.polaris.core.entity.PolarisBaseEntity;
import org.apache.polaris.core.entity.PolarisEntity;
import org.apache.polaris.core.entity.PolarisEntityConstants;
import org.apache.polaris.core.entity.PolarisEntitySubType;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.entity.table.IcebergTableLikeEntity;
import org.apache.polaris.core.persistence.PolarisMetaStoreManager;
import org.apache.polaris.core.persistence.PolarisResolvedPathWrapper;
import org.apache.polaris.core.persistence.pagination.EntityIdToken;
import org.apache.polaris.core.persistence.pagination.Page;
import org.apache.polaris.core.persistence.pagination.PageToken;
import org.apache.polaris.core.persistence.resolver.PolarisResolutionManifest;
import org.apache.polaris.core.persistence.resolver.ResolutionManifestFactory;
import org.apache.polaris.core.persistence.resolver.ResolvedPathKey;
import org.apache.polaris.core.persistence.resolver.ResolverFactory;
import org.apache.polaris.core.storage.FileStorageConfigurationInfo;
import org.apache.polaris.core.storage.PolarisStorageActions;
import org.apache.polaris.core.storage.StorageAccessConfig;
import org.apache.polaris.service.catalog.AccessDelegationMode;
import org.apache.polaris.service.catalog.AccessDelegationModeResolver;
import org.apache.polaris.service.catalog.CatalogPrefixParser;
import org.apache.polaris.service.catalog.io.StorageAccessConfigProvider;
import org.apache.polaris.service.config.ReservedProperties;
import org.apache.polaris.service.idempotency.IdempotencyConfiguration;
import org.apache.polaris.service.idempotency.IdempotencyRequestContext;
import org.apache.polaris.service.metrics.IcebergMetricsReporter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

class IcebergCatalogHandlerTest {

  private static final String CATALOG_NAME = "test";
  private static final Namespace NS1 = Namespace.of("ns1");
  private static final TableIdentifier TABLE2 = TableIdentifier.of(NS1, "table2");
  private static final String TABLE_LOCATION = "s3://fake-bucket/tables/table2";
  private static final String REFRESH_ENDPOINT =
      "v1/" + CATALOG_NAME + "/namespaces/ns1/tables/table2/credentials";
  private static final String ALLOWED_LOCATION = "file:///warehouse/allowed";
  private static final String ALLOWED_TABLE_LOCATION = ALLOWED_LOCATION + "/ns1/table2";
  private static final String DISALLOWED_TABLE_LOCATION = "file:///outside/ns1/table2";
  private static final Schema SCHEMA =
      new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));

  private final PolarisResolutionManifest resolutionManifest =
      mock(PolarisResolutionManifest.class);
  private final PolarisResolvedPathWrapper resolvedPath = mock(PolarisResolvedPathWrapper.class);
  private final CatalogEntity catalogEntity = mock(CatalogEntity.class);
  private final CallContext callContext = mock(CallContext.class);
  private final RealmConfig realmConfig = mock(RealmConfig.class);
  private final LocalCatalogFactory localCatalogFactory = mock(LocalCatalogFactory.class);
  // Unstubbed calls answer NONE, like the real resolver when no delegation applies.
  private final AccessDelegationModeResolver accessDelegationModeResolver =
      mock(AccessDelegationModeResolver.class, invocation -> NONE);
  private final StorageAccessConfigProvider storageAccessConfigProvider =
      mock(StorageAccessConfigProvider.class);
  private final PolarisAuthorizer authorizer = mock(PolarisAuthorizer.class);
  private final CatalogHandlerUtils catalogHandlerUtils = mock(CatalogHandlerUtils.class);

  @SuppressWarnings("unchecked")
  private final Instance<FederatedCatalogFactory> federatedCatalogFactories = mock(Instance.class);

  @BeforeEach
  void setUp() {
    StorageAccessConfig storageAccessConfig =
        StorageAccessConfig.builder()
            .putCredential("fake.access.key", "AKIAFAKE")
            .putCredential("fake.secret.key", "fakeSecret")
            .build();
    when(storageAccessConfigProvider.getStorageAccessConfig(any(), any(), any(), any(), any()))
        .thenReturn(storageAccessConfig);
  }

  private IcebergCatalogHandler newHandler() {
    return newHandler(mock(ReservedProperties.class));
  }

  @SuppressWarnings({"unchecked"})
  private IcebergCatalogHandler newHandler(ReservedProperties reservedProperties) {
    when(callContext.getRealmConfig()).thenReturn(realmConfig);
    when(callContext.getRealmContext()).thenReturn(mock(RealmContext.class));
    // The list methods read this flag unconditionally; an unstubbed Boolean would unbox to an NPE.
    when(realmConfig.getConfig(ENABLE_ENTITY_LEVEL_LIST_FILTERING, catalogEntity))
        .thenReturn(false);

    // Resolution manifest factory always returns our pre-configured manifest mock so we can
    // observe and stub interactions with it.
    ResolutionManifestFactory resolutionManifestFactory = mock(ResolutionManifestFactory.class);
    when(resolutionManifestFactory.createResolutionManifest(any(), any()))
        .thenReturn(resolutionManifest);

    // Authorization path: any resolved path lookup returns a non-null wrapper so the
    // "not found" check in CatalogHandler#authorizeBasicTableLikeOperationsOrThrow passes.
    when(resolutionManifest.getResolvedPath(any(), any(), anyBoolean())).thenReturn(resolvedPath);
    when(resolutionManifest.getResolvedPath(any(), anyBoolean())).thenReturn(resolvedPath);
    when(resolutionManifest.getResolvedPath(any(), any())).thenReturn(resolvedPath);
    when(resolutionManifest.getResolvedPath(any())).thenReturn(resolvedPath);
    when(resolutionManifest.getAllActivatedCatalogRoleAndPrincipalRoles()).thenReturn(Set.of());
    when(authorizer.authorize(any(), any(AuthorizationRequest.class)))
        .thenReturn(AuthorizationDecision.allow());

    // initializeCatalog() reads the resolved catalog entity to decide federated vs. local.
    // Return a CatalogEntity without a connection config so we take the local-catalog path.
    when(resolutionManifest.getResolvedCatalogEntity()).thenReturn(catalogEntity);
    when(catalogEntity.getConnectionConfigInfoDpo()).thenReturn(null);

    IdempotencyConfiguration idempotencyConfiguration = mock(IdempotencyConfiguration.class);
    when(idempotencyConfiguration.enabled()).thenReturn(false);
    IdempotencyRequestContext idempotencyRequestContext =
        new IdempotencyRequestContext(idempotencyConfiguration);

    return ImmutableIcebergCatalogHandler.builder()
        .catalogName(CATALOG_NAME)
        .polarisPrincipal(PolarisPrincipal.of("test", AttributeMap.EMPTY, Set.of()))
        .callContext(callContext)
        .metaStoreManager(mock(PolarisMetaStoreManager.class))
        .resolutionManifestFactory(resolutionManifestFactory)
        .authorizer(authorizer)
        .diagnostics(mock(PolarisDiagnostics.class))
        .credentialManager(mock(PolarisCredentialManager.class))
        .federatedCatalogFactories(federatedCatalogFactories)
        .prefixParser(mock(CatalogPrefixParser.class))
        .resolverFactory(mock(ResolverFactory.class))
        .localCatalogFactory(localCatalogFactory)
        .reservedProperties(reservedProperties)
        .catalogHandlerUtils(catalogHandlerUtils)
        .storageAccessConfigProvider(storageAccessConfigProvider)
        .eventAttributeMap(mock(MutableAttributeMap.class))
        .metricsReporter(mock(IcebergMetricsReporter.class))
        .clock(mock(Clock.class))
        .accessDelegationModeResolver(accessDelegationModeResolver)
        .idempotencyRequestContext(idempotencyRequestContext)
        .build();
  }

  private Catalog mockRegisterTableCatalog(boolean overwrite) {
    Catalog catalog = mock(Catalog.class);
    BaseTable table = baseTable();
    when(catalog.registerTable(TABLE2, TABLE_LOCATION, overwrite)).thenReturn(table);
    when(localCatalogFactory.createCatalog(any())).thenReturn(catalog);
    return catalog;
  }

  private static RegisterTableRequest registerTableRequest(boolean overwrite) {
    return ImmutableRegisterTableRequest.builder()
        .name(TABLE2.name())
        .metadataLocation(TABLE_LOCATION)
        .overwrite(overwrite)
        .build();
  }

  private static BaseTable baseTable() {
    TableMetadata metadata = mock(TableMetadata.class);
    when(metadata.location()).thenReturn(TABLE_LOCATION);
    when(metadata.properties()).thenReturn(Map.of());

    TableOperations ops = mock(TableOperations.class);
    when(ops.current()).thenReturn(metadata);

    BaseTable table = mock(BaseTable.class);
    when(table.operations()).thenReturn(ops);
    return table;
  }

  private static boolean hasOperation(
      AuthorizationRequest request, PolarisAuthorizableOperation operation) {
    return request != null
        && request.intents().stream().anyMatch(intent -> intent.operation().equals(operation));
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  private void assertVendedActions(PolarisStorageActions... actions) {
    ArgumentCaptor<Set<PolarisStorageActions>> actionsCaptor =
        (ArgumentCaptor) ArgumentCaptor.forClass(Set.class);

    verify(storageAccessConfigProvider)
        .getStorageAccessConfig(
            eq(TABLE2), any(), actionsCaptor.capture(), eq(Optional.empty()), eq(resolvedPath));
    assertThat(actionsCaptor.getValue()).containsExactlyInAnyOrder(actions);
  }

  /**
   * When the resolver degrades a both-modes request to {@link AccessDelegationMode#REMOTE_SIGNING}
   * (credential vending is not possible for the catalog) and remote signing is not implemented, the
   * request fails fast with a message that tells the client what to do, matching how a
   * vended-credentials-only request already behaves in that situation.
   */
  @Test
  void bothModesRequestedAndResolverDegradesToRemoteSigningFailsWithActionableMessage() {
    mockRegisterTableCatalog(false);
    EnumSet<AccessDelegationMode> bothModes = EnumSet.of(VENDED_CREDENTIALS, REMOTE_SIGNING);
    when(accessDelegationModeResolver.resolve(eq(bothModes), any())).thenReturn(REMOTE_SIGNING);

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();

    assertThatThrownBy(() ->
            handler.registerTable(NS1, registerTableRequest(false), bothModes, Optional.empty()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("This catalog cannot vend credentials or sign requests")
        .hasMessageContaining("request without X-Iceberg-Access-Delegation");
  }

  /**
   * The resolver is mocked, so these tests do not cover what is vended. They cover the handler's
   * own decision that a request including {@code none} is authorized as a plain metadata operation
   * rather than with the delegation privileges, for the two authorization paths involved.
   */
  @Test
  void noneRequestedRegisterTableIsAuthorizedWithoutDelegation() {
    Catalog catalog = mockRegisterTableCatalog(false);
    EnumSet<AccessDelegationMode> modes = EnumSet.of(NONE, VENDED_CREDENTIALS);
    when(accessDelegationModeResolver.resolve(eq(modes), any())).thenReturn(NONE);

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();

    handler.registerTable(NS1, registerTableRequest(false), modes, Optional.empty());

    verify(catalog).registerTable(TABLE2, TABLE_LOCATION, false);
    assertThat(authorizedOperations()).containsExactly(PolarisAuthorizableOperation.REGISTER_TABLE);
  }

  @Test
  void noneRequestedLoadTableIsAuthorizedWithoutDelegation() {
    Catalog catalog = mock(Catalog.class);
    BaseTable table = baseTable();
    when(localCatalogFactory.createCatalog(any())).thenReturn(catalog);
    when(catalog.loadTable(TABLE2)).thenReturn(table);
    EnumSet<AccessDelegationMode> modes = EnumSet.of(NONE, VENDED_CREDENTIALS);
    when(accessDelegationModeResolver.resolve(eq(modes), any())).thenReturn(NONE);

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();

    handler.loadTable(TABLE2, null, null, modes, Optional.empty());

    assertThat(authorizedOperations()).containsExactly(PolarisAuthorizableOperation.LOAD_TABLE);
  }

  /**
   * The adapter always passes the credentials endpoint path; the handler only offers it to the
   * storage integration when the request resolves to credential vending. A request that includes
   * {@code none} resolves to no delegation, so the storage layer must not see the endpoint.
   */
  @Test
  void noneRequestedLoadTableDoesNotOfferRefreshEndpointToStorage() {
    Catalog catalog = mock(Catalog.class);
    BaseTable table = baseTable();
    when(localCatalogFactory.createCatalog(any())).thenReturn(catalog);
    when(catalog.loadTable(TABLE2)).thenReturn(table);
    EnumSet<AccessDelegationMode> modes = EnumSet.of(NONE, VENDED_CREDENTIALS);
    when(accessDelegationModeResolver.resolve(eq(modes), any())).thenReturn(NONE);

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();

    handler.loadTable(TABLE2, null, null, modes, Optional.of(REFRESH_ENDPOINT));

    verify(storageAccessConfigProvider)
        .getStorageAccessConfig(eq(TABLE2), any(), any(), eq(Optional.empty()), eq(resolvedPath));
  }

  @Test
  void vendedCredentialsLoadTableOffersRefreshEndpointToStorage() {
    Catalog catalog = mock(Catalog.class);
    BaseTable table = baseTable();
    when(localCatalogFactory.createCatalog(any())).thenReturn(catalog);
    when(catalog.loadTable(TABLE2)).thenReturn(table);
    EnumSet<AccessDelegationMode> modes = EnumSet.of(VENDED_CREDENTIALS);
    when(accessDelegationModeResolver.resolve(eq(modes), any())).thenReturn(VENDED_CREDENTIALS);

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();

    handler.loadTable(TABLE2, null, null, modes, Optional.of(REFRESH_ENDPOINT));

    verify(storageAccessConfigProvider)
        .getStorageAccessConfig(
            eq(TABLE2), any(), any(), eq(Optional.of(REFRESH_ENDPOINT)), eq(resolvedPath));
  }

  private List<PolarisAuthorizableOperation> authorizedOperations() {
    ArgumentCaptor<AuthorizationRequest> captor =
        ArgumentCaptor.forClass(AuthorizationRequest.class);
    verify(authorizer, atLeastOnce()).authorize(any(), captor.capture());
    return captor.getAllValues().stream()
        .flatMap(request -> request.intents().stream())
        .map(intent -> intent.operation())
        .toList();
  }

  @Test
  void remoteSigningRequestedAloneFailsWithActionableMessage() {
    mockRegisterTableCatalog(false);
    EnumSet<AccessDelegationMode> remoteSigningOnly = EnumSet.of(REMOTE_SIGNING);
    when(accessDelegationModeResolver.resolve(eq(remoteSigningOnly), any()))
        .thenReturn(REMOTE_SIGNING);

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();

    assertThatThrownBy(() ->
            handler.registerTable(
                NS1, registerTableRequest(false), remoteSigningOnly, Optional.empty()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("This catalog cannot vend credentials or sign requests");
  }

  @Test
  void registerTableWithVendedCredentialsVendsReadWriteActionsWhenWriteDelegationAuthorized() {
    Catalog catalog = mockRegisterTableCatalog(false);
    when(accessDelegationModeResolver.resolve(eq(EnumSet.of(VENDED_CREDENTIALS)), any()))
        .thenReturn(VENDED_CREDENTIALS);

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();

    LoadTableResponse response =
        handler.registerTable(
            NS1, registerTableRequest(false), EnumSet.of(VENDED_CREDENTIALS), Optional.empty());

    verify(catalog).registerTable(TABLE2, TABLE_LOCATION, false);
    assertThat(response.credentials()).hasSize(1);
    assertVendedActions(
        PolarisStorageActions.READ, PolarisStorageActions.LIST, PolarisStorageActions.WRITE);
  }

  @Test
  void registerTableWithVendedCredentialsVendsReadActionsWhenWriteDelegationFallsBackToRead() {
    Catalog catalog = mockRegisterTableCatalog(false);
    when(accessDelegationModeResolver.resolve(eq(EnumSet.of(VENDED_CREDENTIALS)), any()))
        .thenReturn(VENDED_CREDENTIALS);

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();
    when(authorizer.authorize(
            any(),
            argThat((AuthorizationRequest request) ->
                hasOperation(
                    request, PolarisAuthorizableOperation.REGISTER_TABLE_WITH_WRITE_DELEGATION))))
        .thenReturn(AuthorizationDecision.deny("write delegation denied"));

    LoadTableResponse response =
        handler.registerTable(
            NS1, registerTableRequest(false), EnumSet.of(VENDED_CREDENTIALS), Optional.empty());

    verify(catalog).registerTable(TABLE2, TABLE_LOCATION, false);
    assertThat(response.credentials()).hasSize(1);
    assertVendedActions(PolarisStorageActions.READ, PolarisStorageActions.LIST);
  }

  @Test
  void registerTableOverwriteWithVendedCredentialsVendsReadWriteActionsWhenTableExists() {
    Catalog catalog = mockRegisterTableCatalog(true);
    when(catalogEntity.isExternal()).thenReturn(false);
    when(accessDelegationModeResolver.resolve(eq(EnumSet.of(VENDED_CREDENTIALS)), any()))
        .thenReturn(VENDED_CREDENTIALS);

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();

    LoadTableResponse response =
        handler.registerTable(
            NS1, registerTableRequest(true), EnumSet.of(VENDED_CREDENTIALS), Optional.empty());

    verify(catalog).registerTable(TABLE2, TABLE_LOCATION, true);
    assertThat(response.credentials()).hasSize(1);
    assertVendedActions(
        PolarisStorageActions.READ, PolarisStorageActions.LIST, PolarisStorageActions.WRITE);
  }

  @Test
  void registerTableOverwriteWithVendedCredentialsVendsReadActionsForMissingTable() {
    Catalog catalog = mockRegisterTableCatalog(true);
    when(catalogEntity.isExternal()).thenReturn(false);
    when(accessDelegationModeResolver.resolve(eq(EnumSet.of(VENDED_CREDENTIALS)), any()))
        .thenReturn(VENDED_CREDENTIALS);

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();
    when(authorizer.authorize(
            any(),
            argThat((AuthorizationRequest request) ->
                hasOperation(
                    request, PolarisAuthorizableOperation.REGISTER_TABLE_WITH_WRITE_DELEGATION))))
        .thenReturn(AuthorizationDecision.deny("write delegation denied"));
    when(resolutionManifest.getResolvedPath(
            eq(ResolvedPathKey.ofTableLike(TABLE2)),
            eq(PolarisEntitySubType.ICEBERG_TABLE),
            anyBoolean()))
        .thenReturn(null);

    LoadTableResponse response =
        handler.registerTable(
            NS1, registerTableRequest(true), EnumSet.of(VENDED_CREDENTIALS), Optional.empty());

    verify(catalog).registerTable(TABLE2, TABLE_LOCATION, true);
    assertThat(response.credentials()).hasSize(1);
    assertVendedActions(PolarisStorageActions.READ, PolarisStorageActions.LIST);
    ArgumentCaptor<AuthorizationRequest> resolveRequestCaptor =
        ArgumentCaptor.forClass(AuthorizationRequest.class);
    verify(authorizer).resolveAuthorizationInputs(any(), resolveRequestCaptor.capture());
    assertThat(
            resolveRequestCaptor.getValue().intents().stream()
                .map(intent -> intent.operation())
                .toList())
        .containsExactly(
            PolarisAuthorizableOperation.REGISTER_TABLE_OVERWRITE_WITH_WRITE_DELEGATION,
            PolarisAuthorizableOperation.REGISTER_TABLE_WITH_WRITE_DELEGATION,
            PolarisAuthorizableOperation.REGISTER_TABLE_OVERWRITE_WITH_READ_DELEGATION,
            PolarisAuthorizableOperation.REGISTER_TABLE_WITH_READ_DELEGATION);
  }

  @Test
  void loadCredentialsFallbackResolvesOnceThenAuthorizesReadDelegation() {
    Catalog catalog = mockRegisterTableCatalog(false);
    BaseTable table = baseTable();
    when(catalog.loadTable(TABLE2)).thenReturn(table);
    when(accessDelegationModeResolver.resolve(any(), any())).thenReturn(VENDED_CREDENTIALS);
    @SuppressWarnings("unchecked")
    ArgumentCaptor<AuthorizationRequest> requestCaptor =
        ArgumentCaptor.forClass(AuthorizationRequest.class);
    ArgumentCaptor<AuthorizationState> stateCaptor =
        ArgumentCaptor.forClass(AuthorizationState.class);
    ArgumentCaptor<AuthorizationRequest> authorizeRequestCaptor =
        ArgumentCaptor.forClass(AuthorizationRequest.class);

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();
    when(authorizer.authorize(
            any(),
            argThat((AuthorizationRequest request) ->
                hasOperation(
                    request, PolarisAuthorizableOperation.LOAD_TABLE_WITH_WRITE_DELEGATION))))
        .thenReturn(AuthorizationDecision.deny("write delegation denied"));

    handler.loadCredentials(TABLE2, Optional.empty());

    verify(authorizer).resolveAuthorizationInputs(stateCaptor.capture(), requestCaptor.capture());
    assertThat(stateCaptor.getValue().getResolutionManifest()).isSameAs(resolutionManifest);
    assertThat(requestCaptor.getValue().intents().getFirst().operation())
        .isEqualTo(PolarisAuthorizableOperation.LOAD_TABLE_WITH_WRITE_DELEGATION);
    verify(authorizer, org.mockito.Mockito.times(2))
        .authorize(any(), authorizeRequestCaptor.capture());
    assertThat(
            authorizeRequestCaptor.getAllValues().stream()
                .map(request -> request.intents().getFirst().operation())
                .toList())
        .containsExactly(
            PolarisAuthorizableOperation.LOAD_TABLE_WITH_WRITE_DELEGATION,
            PolarisAuthorizableOperation.LOAD_TABLE_WITH_READ_DELEGATION);
  }

  @Test
  void updateTableResolvesOnceThenAuthorizesActualOperations() {
    UpdateTableRequest request =
        UpdateTableRequest.create(
            TABLE2, List.of(), List.of(new MetadataUpdate.SetProperties(Map.of("k", "v"))));
    Catalog catalog = mock(Catalog.class);
    when(localCatalogFactory.createCatalog(any())).thenReturn(catalog);
    when(realmConfig.getConfig(
            eq(FeatureConfiguration.ENABLE_FINE_GRAINED_UPDATE_TABLE_PRIVILEGES),
            eq(catalogEntity)))
        .thenReturn(true);
    when(catalogHandlerUtils.updateTable(eq(catalog), eq(TABLE2), any(UpdateTableRequest.class)))
        .thenReturn(mock(LoadTableResponse.class));
    @SuppressWarnings("unchecked")
    ArgumentCaptor<AuthorizationRequest> requestCaptor =
        ArgumentCaptor.forClass(AuthorizationRequest.class);
    ArgumentCaptor<AuthorizationState> stateCaptor =
        ArgumentCaptor.forClass(AuthorizationState.class);
    ArgumentCaptor<AuthorizationRequest> authorizeRequestCaptor =
        ArgumentCaptor.forClass(AuthorizationRequest.class);

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();

    handler.updateTable(TABLE2, request);

    verify(authorizer).resolveAuthorizationInputs(stateCaptor.capture(), requestCaptor.capture());
    assertThat(stateCaptor.getValue().getResolutionManifest()).isSameAs(resolutionManifest);
    assertThat(requestCaptor.getValue().intents().getFirst().operation())
        .isEqualTo(PolarisAuthorizableOperation.UPDATE_TABLE);
    verify(authorizer).authorize(any(), authorizeRequestCaptor.capture());
    assertThat(authorizeRequestCaptor.getValue().intents().getFirst().operation())
        .isEqualTo(PolarisAuthorizableOperation.SET_TABLE_PROPERTIES);
  }

  /**
   * For external (non-Polaris) catalogs, loadCredentials must skip the optimized
   * entity-properties-based path and fall through to a full loadTable on the underlying catalog,
   * propagating the credentials the storage provider returns for that table.
   */
  @Test
  void loadCredentialsFallsBackForExternalCatalog() {
    Map<String, String> fakeCredentials =
        Map.of("fake.access.key", "AKIAFAKE", "fake.secret.key", "fakeSecret");

    TableMetadata metadata = mock(TableMetadata.class);
    when(metadata.location()).thenReturn(TABLE_LOCATION);
    when(metadata.properties()).thenReturn(Map.of());
    TableOperations ops = mock(TableOperations.class);
    when(ops.current()).thenReturn(metadata);
    BaseTable table = mock(BaseTable.class);
    when(table.operations()).thenReturn(ops);

    Catalog externalCatalog = mock(Catalog.class);
    when(externalCatalog.loadTable(TABLE2)).thenReturn(table);
    when(localCatalogFactory.createCatalog(any())).thenReturn(externalCatalog);

    // VENDED_CREDENTIALS is what triggers the handler to attach credentials to the response.
    when(accessDelegationModeResolver.resolve(any(), any())).thenReturn(VENDED_CREDENTIALS);

    StorageAccessConfig storageAccessConfig =
        StorageAccessConfig.builder()
            .putCredential("fake.access.key", "AKIAFAKE")
            .putCredential("fake.secret.key", "fakeSecret")
            .build();
    when(storageAccessConfigProvider.getStorageAccessConfig(any(), any(), any(), any(), any()))
        .thenReturn(storageAccessConfig);

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();

    ImmutableLoadCredentialsResponse response = handler.loadCredentials(TABLE2, Optional.empty());

    verify(externalCatalog).loadTable(TABLE2);
    assertThat(response.credentials())
        .singleElement()
        .satisfies((Credential c) -> {
          assertThat(c.prefix()).isEqualTo(TABLE_LOCATION);
          assertThat(c.config()).containsExactlyInAnyOrderEntriesOf(fakeCredentials);
        });
  }

  /**
   * For native Polaris (Iceberg) catalogs, loadCredentials takes the optimized path: it reads the
   * table location from the entity's internal properties and vends credentials without loading the
   * full table metadata. The underlying catalog's loadTable must NOT be invoked.
   */
  @Test
  void loadCredentialsUsesOptimizedPathForIcebergCatalog() {
    String tableLocation = "s3://fake-bucket/tables/table2";
    Map<String, String> fakeCredentials =
        Map.of("fake.access.key", "AKIAFAKE", "fake.secret.key", "fakeSecret");

    // The entity returned via the resolution manifest carries the table location in its internal
    // properties; that's what lets the optimized path skip a full loadTable.
    PolarisEntity leafEntity =
        new PolarisEntity(
            new PolarisBaseEntity.Builder()
                .typeCode(PolarisEntityType.TABLE_LIKE.getCode())
                .subTypeCode(PolarisEntitySubType.ICEBERG_TABLE.getCode())
                .name(TABLE2.name())
                .internalPropertiesAsMap(Map.of(IcebergTableLikeEntity.LOCATION, tableLocation))
                .build());
    when(resolvedPath.getRawLeafEntity()).thenReturn(leafEntity);

    LocalIcebergCatalog icebergCatalog = mock(LocalIcebergCatalog.class);
    when(localCatalogFactory.createCatalog(any())).thenReturn(icebergCatalog);

    StorageAccessConfig storageAccessConfig =
        StorageAccessConfig.builder()
            .putCredential("fake.access.key", "AKIAFAKE")
            .putCredential("fake.secret.key", "fakeSecret")
            .build();
    when(storageAccessConfigProvider.getStorageAccessConfig(any(), any(), any(), any(), any()))
        .thenReturn(storageAccessConfig);

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();

    ImmutableLoadCredentialsResponse response = handler.loadCredentials(TABLE2, Optional.empty());

    // The whole point of the optimized path is to skip loadTable on the underlying catalog.
    verify(icebergCatalog, never()).loadTable(any());
    assertThat(response.credentials())
        .singleElement()
        .satisfies((Credential c) -> {
          assertThat(c.prefix()).isEqualTo(tableLocation);
          assertThat(c.config()).containsExactlyInAnyOrderEntriesOf(fakeCredentials);
        });
  }

  /**
   * If the entity's internal properties are missing the LOCATION key, the optimized path cannot
   * vend credentials (it has nothing to scope them to), so loadCredentials must fall back to a full
   * loadTable on the underlying catalog. This guards the backfill path noted in the handler: an
   * entity that pre-dates the location-in-properties write should still serve credentials.
   */
  @Test
  void loadCredentialsFallsBackWhenEntityLocationMissing() {
    String tableLocation = "s3://fake-bucket/tables/table2";
    Map<String, String> fakeCredentials =
        Map.of("fake.access.key", "AKIAFAKE", "fake.secret.key", "fakeSecret");

    // Leaf entity is an Iceberg table-like entity but has no LOCATION in its internal properties,
    // forcing the optimized path to fall back.
    PolarisEntity leafEntity =
        new PolarisEntity(
            new PolarisBaseEntity.Builder()
                .typeCode(PolarisEntityType.TABLE_LIKE.getCode())
                .subTypeCode(PolarisEntitySubType.ICEBERG_TABLE.getCode())
                .name(TABLE2.name())
                .internalPropertiesAsMap(Map.of())
                .build());
    when(resolvedPath.getRawLeafEntity()).thenReturn(leafEntity);

    // The fallback path calls loadTable on the underlying catalog and reads location from the
    // returned table metadata, so we need a BaseTable with a current() TableMetadata.
    TableMetadata metadata = mock(TableMetadata.class);
    when(metadata.location()).thenReturn(tableLocation);
    when(metadata.properties()).thenReturn(Map.of());
    TableOperations ops = mock(TableOperations.class);
    when(ops.current()).thenReturn(metadata);
    BaseTable table = mock(BaseTable.class);
    when(table.operations()).thenReturn(ops);

    LocalIcebergCatalog icebergCatalog = mock(LocalIcebergCatalog.class);
    when(icebergCatalog.loadTable(TABLE2)).thenReturn(table);
    when(localCatalogFactory.createCatalog(any())).thenReturn(icebergCatalog);

    when(accessDelegationModeResolver.resolve(any(), any())).thenReturn(VENDED_CREDENTIALS);

    StorageAccessConfig storageAccessConfig =
        StorageAccessConfig.builder()
            .putCredential("fake.access.key", "AKIAFAKE")
            .putCredential("fake.secret.key", "fakeSecret")
            .build();
    when(storageAccessConfigProvider.getStorageAccessConfig(any(), any(), any(), any(), any()))
        .thenReturn(storageAccessConfig);

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();

    ImmutableLoadCredentialsResponse response = handler.loadCredentials(TABLE2, Optional.empty());

    // Missing LOCATION on the entity must force the fallback — loadTable is the proof.
    verify(icebergCatalog).loadTable(TABLE2);
    verify(accessDelegationModeResolver).resolve(eq(EnumSet.of(VENDED_CREDENTIALS)), any());
    assertThat(response.credentials())
        .singleElement()
        .satisfies((Credential c) -> {
          assertThat(c.prefix()).isEqualTo(tableLocation);
          assertThat(c.config()).containsExactlyInAnyOrderEntriesOf(fakeCredentials);
        });
  }

  @Test
  void loadCredentialsFallbackPreservesDelegationModeValidation() {
    PolarisEntity leafEntity =
        new PolarisEntity(
            new PolarisBaseEntity.Builder()
                .typeCode(PolarisEntityType.TABLE_LIKE.getCode())
                .subTypeCode(PolarisEntitySubType.ICEBERG_TABLE.getCode())
                .name(TABLE2.name())
                .internalPropertiesAsMap(Map.of())
                .build());
    when(resolvedPath.getRawLeafEntity()).thenReturn(leafEntity);

    LocalIcebergCatalog icebergCatalog = mock(LocalIcebergCatalog.class);
    when(localCatalogFactory.createCatalog(any())).thenReturn(icebergCatalog);

    when(accessDelegationModeResolver.resolve(eq(EnumSet.of(VENDED_CREDENTIALS)), any()))
        .thenThrow(new IllegalArgumentException("credential vending disabled"));

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();

    assertThatThrownBy(() -> handler.loadCredentials(TABLE2, Optional.empty()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("credential vending disabled");
    verify(icebergCatalog, never()).loadTable(any());
  }

  /**
   * Builds a two-snapshot {@link TableMetadata} with only the latest snapshot referenced by the
   * "main" branch, then re-stamps a metadata-location onto it and clears its change log, mimicking
   * what a real catalog load hands to {@code filterResponseToSnapshots} (a clean object, no pending
   * changes, non-null location).
   */
  private TableMetadata loadedTwoSnapshotTableMetadata() {
    return loadedTwoSnapshotTableMetadata(false);
  }

  /**
   * Same as {@link #loadedTwoSnapshotTableMetadata()}; with {@code historicalStatistics} each
   * snapshot carries a statistics file and a partition statistics file, as Trino writes on every
   * insert by default, so a test can tell the suppressed snapshot's files from the kept one's.
   */
  private TableMetadata loadedTwoSnapshotTableMetadata(boolean historicalStatistics) {
    Snapshot historicalSnapshot = mock(Snapshot.class);
    when(historicalSnapshot.snapshotId()).thenReturn(1L);
    when(historicalSnapshot.sequenceNumber()).thenReturn(1L);

    Snapshot currentSnapshot = mock(Snapshot.class);
    when(currentSnapshot.snapshotId()).thenReturn(2L);
    when(currentSnapshot.sequenceNumber()).thenReturn(2L);

    TableMetadata.Builder builder =
        TableMetadata.buildFrom(
                TableMetadata.newTableMetadata(
                    new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())),
                    PartitionSpec.unpartitioned(),
                    TABLE_LOCATION,
                    Map.of()))
            .addSnapshot(historicalSnapshot)
            // setBranchSnapshot() adds currentSnapshot itself, no separate addSnapshot() call.
            .setBranchSnapshot(currentSnapshot, "main");
    if (historicalStatistics) {
      builder
          .setStatistics(
              new GenericStatisticsFile(
                  1L, TABLE_LOCATION + "/metadata/1.stats", 100L, 10L, List.of()))
          .setPartitionStatistics(
              ImmutableGenericPartitionStatisticsFile.builder()
                  .snapshotId(1L)
                  .path(TABLE_LOCATION + "/metadata/1.partition-stats")
                  .fileSizeInBytes(100L)
                  .build())
          .setStatistics(
              new GenericStatisticsFile(
                  2L, TABLE_LOCATION + "/metadata/2.stats", 100L, 10L, List.of()))
          .setPartitionStatistics(
              ImmutableGenericPartitionStatisticsFile.builder()
                  .snapshotId(2L)
                  .path(TABLE_LOCATION + "/metadata/2.partition-stats")
                  .fileSizeInBytes(100L)
                  .build());
    }
    TableMetadata uncommitted = builder.build();

    return TableMetadata.buildFrom(uncommitted)
        .withMetadataLocation(TABLE_LOCATION + "/metadata/00002-fake.metadata.json")
        .discardChanges()
        .build();
  }

  @Test
  void filterResponseToSnapshotsRefsPreservesMetadataLocation() {
    TableMetadata metadata = loadedTwoSnapshotTableMetadata();
    assertThat(metadata.snapshots()).hasSize(2);

    LoadTableResponse response = LoadTableResponse.builder().withTableMetadata(metadata).build();
    String metadataLocation = response.metadataLocation();
    assertThat(metadataLocation)
        .as("precondition: the unfiltered (snapshots=all) response carries a metadata-location")
        .isNotNull();

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();
    LoadTableResponse filtered = handler.filterResponseToSnapshots(response, "refs");

    assertThat(filtered.tableMetadata().snapshots())
        .as("snapshots=refs must still drop the historical (non-ref) snapshot")
        .hasSize(1);
    assertThat(filtered.metadataLocation())
        .as("metadata-location must be preserved when filtering snapshots=refs")
        .isEqualTo(metadataLocation);
  }

  @Test
  void filterResponseToSnapshotsRefsDropsStatisticsOfHistoricalSnapshots() {
    TableMetadata metadata = loadedTwoSnapshotTableMetadata(true);
    assertThat(metadata.statisticsFiles()).hasSize(2);
    assertThat(metadata.partitionStatisticsFiles()).hasSize(2);

    LoadTableResponse response = LoadTableResponse.builder().withTableMetadata(metadata).build();
    String metadataLocation = response.metadataLocation();

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();
    // Suppressing the historical snapshot also removes its statistics, which the builder records
    // as RemoveStatistics/RemovePartitionStatistics changes. Those must not make build() reject
    // the preserved metadata-location.
    LoadTableResponse filtered = handler.filterResponseToSnapshots(response, "refs");

    assertThat(filtered.tableMetadata().snapshots()).hasSize(1);
    assertThat(filtered.tableMetadata().statisticsFiles())
        .as("only the kept snapshot's statistics are returned")
        .extracting(StatisticsFile::snapshotId)
        .containsExactly(2L);
    assertThat(filtered.tableMetadata().partitionStatisticsFiles())
        .as("only the kept snapshot's partition statistics are returned")
        .extracting(PartitionStatisticsFile::snapshotId)
        .containsExactly(2L);
    assertThat(filtered.metadataLocation()).isEqualTo(metadataLocation);
  }

  @Test
  void filterResponseToSnapshotsAllAndNullReturnResponseUnchanged() {
    TableMetadata metadata = loadedTwoSnapshotTableMetadata();
    LoadTableResponse response = LoadTableResponse.builder().withTableMetadata(metadata).build();

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();

    assertThat(handler.filterResponseToSnapshots(response, "all"))
        .as("snapshots=all must be a pure passthrough")
        .isSameAs(response);
    assertThat(handler.filterResponseToSnapshots(response, null))
        .as("no snapshots param must be a pure passthrough, same as snapshots=all")
        .isSameAs(response);
  }

  private Catalog federatedCatalog() {
    Catalog federated =
        mock(
            Catalog.class,
            withSettings().extraInterfaces(ViewCatalog.class, SupportsNamespaces.class));
    when(localCatalogFactory.createCatalog(any())).thenReturn(federated);
    return federated;
  }

  @Test
  void tableExistsSkipsLoadTableOnLocalCatalog() {
    LocalIcebergCatalog icebergCatalog = mock(LocalIcebergCatalog.class);
    when(localCatalogFactory.createCatalog(any())).thenReturn(icebergCatalog);

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();

    assertThatCode(() -> handler.tableExists(TABLE2)).doesNotThrowAnyException();

    verify(catalogHandlerUtils, never()).loadTable(any(), any());
    verify(icebergCatalog, never()).loadTable(any());
  }

  @Test
  void viewExistsSkipsLoadViewOnLocalCatalog() {
    LocalIcebergCatalog icebergCatalog = mock(LocalIcebergCatalog.class);
    when(localCatalogFactory.createCatalog(any())).thenReturn(icebergCatalog);

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();

    assertThatCode(() -> handler.viewExists(TABLE2)).doesNotThrowAnyException();

    verify(catalogHandlerUtils, never()).loadView(any(), any());
    verify(icebergCatalog, never()).loadView(any());
  }

  @Test
  void namespaceExistsSkipsLoadNamespaceOnLocalCatalog() {
    LocalIcebergCatalog icebergCatalog = mock(LocalIcebergCatalog.class);
    when(localCatalogFactory.createCatalog(any())).thenReturn(icebergCatalog);

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();

    assertThatCode(() -> handler.namespaceExists(NS1)).doesNotThrowAnyException();

    verify(catalogHandlerUtils, never()).loadNamespace(any(), any());
    verify(icebergCatalog, never()).loadNamespaceMetadata(any());
  }

  @Test
  void tableExistsAsksFederatedCatalogAndThrowsWhenAbsent() {
    Catalog federated = federatedCatalog();
    when(federated.tableExists(TABLE2)).thenReturn(false);

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();

    assertThatThrownBy(() -> handler.tableExists(TABLE2)).isInstanceOf(NoSuchTableException.class);

    verify(federated).tableExists(TABLE2);
    verify(catalogHandlerUtils, never()).loadTable(any(), any());
  }

  @Test
  void tableExistsLoadsFederatedTableNamedAfterMetadataTable() {
    // "files" is a MetadataTableType name, but ns1.files is an ordinary table here: Iceberg
    // resolves a real table ahead of a metadata table, so the load must answer, not tableExists
    TableIdentifier tableNamedFiles = TableIdentifier.of(NS1, "files");
    Catalog federated = federatedCatalog();

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();

    assertThatCode(() -> handler.tableExists(tableNamedFiles)).doesNotThrowAnyException();

    verify(catalogHandlerUtils).loadTable(federated, tableNamedFiles);
    verify(federated, never()).tableExists(any());
  }

  @Test
  void tableExistsRejectsMetadataTableReportedByFederatedCatalog() {
    TableIdentifier metadataTable =
        TableIdentifier.of(Namespace.of(NS1.level(0), "table2"), "snapshots");
    Catalog federated = federatedCatalog();
    when(federated.tableExists(metadataTable)).thenReturn(true);
    when(catalogHandlerUtils.loadTable(federated, metadataTable))
        .thenThrow(new NoSuchTableException("Table does not exist: %s", metadataTable));

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();

    // the federated catalog reports the synthetic metadata table as present; the load decides
    assertThatThrownBy(() -> handler.tableExists(metadataTable))
        .isInstanceOf(NoSuchTableException.class);

    verify(catalogHandlerUtils).loadTable(federated, metadataTable);
    verify(federated, never()).tableExists(any());
  }

  @Test
  void viewExistsAsksFederatedCatalogAndThrowsWhenAbsent() {
    Catalog federated = federatedCatalog();
    when(((ViewCatalog) federated).viewExists(TABLE2)).thenReturn(false);

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();

    assertThatThrownBy(() -> handler.viewExists(TABLE2)).isInstanceOf(NoSuchViewException.class);

    verify((ViewCatalog) federated).viewExists(TABLE2);
    verify(catalogHandlerUtils, never()).loadView(any(), any());
  }

  @Test
  void namespaceExistsAsksFederatedCatalogAndThrowsWhenAbsent() {
    Catalog federated = federatedCatalog();
    when(((SupportsNamespaces) federated).namespaceExists(NS1)).thenReturn(false);

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();

    assertThatThrownBy(() -> handler.namespaceExists(NS1))
        .isInstanceOf(NoSuchNamespaceException.class);

    verify((SupportsNamespaces) federated).namespaceExists(NS1);
    verify(catalogHandlerUtils, never()).loadNamespace(any(), any());
  }

  /**
   * A request that supplies neither a page token nor a page size asks for the complete listing, so
   * a result that does not fit the configured maximum is an error rather than a page that looks
   * complete and is not.
   */
  @Test
  void listTablesRejectsAnUnpagedRequestThatDoesNotFit() {
    LocalIcebergCatalog catalog = mock(LocalIcebergCatalog.class);
    when(localCatalogFactory.createCatalog(any())).thenReturn(catalog);
    when(catalog.listTables(eq(NS1), any(PageToken.class)))
        .thenReturn(
            Page.page(
                PageToken.fromLimit(100),
                new ArrayList<>(List.of(TABLE2)),
                EntityIdToken.fromEntityId(1L)));
    when(realmConfig.getConfig(LIST_PAGINATION_ENABLED, catalogEntity)).thenReturn(true);
    when(realmConfig.getConfig(LIST_PAGINATION_MAX_PAGE_SIZE, catalogEntity)).thenReturn(100);

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();
    assertThatThrownBy(() -> handler.listTables(NS1, null, null))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("100");
  }

  /** The same request is answered in full, with no continuation token, when the result fits. */
  @Test
  void listTablesReturnsTheCompleteListWhenAnUnpagedRequestFits() {
    LocalIcebergCatalog catalog = mock(LocalIcebergCatalog.class);
    when(localCatalogFactory.createCatalog(any())).thenReturn(catalog);
    when(catalog.listTables(eq(NS1), any(PageToken.class)))
        .thenReturn(Page.fromItems(new ArrayList<>(List.of(TABLE2))));
    when(realmConfig.getConfig(LIST_PAGINATION_ENABLED, catalogEntity)).thenReturn(true);
    when(realmConfig.getConfig(LIST_PAGINATION_MAX_PAGE_SIZE, catalogEntity)).thenReturn(100);

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();
    var response = handler.listTables(NS1, null, null);

    assertThat(response.identifiers()).containsExactly(TABLE2);
    assertThat(response.nextPageToken()).isNull();
  }

  /**
   * An empty page token is how a client starts a paginated listing, so it is capped like any other
   * paginated request rather than rejected.
   */
  @Test
  void listTablesPaginatesAnEmptyPageTokenRatherThanRejectingIt() {
    LocalIcebergCatalog catalog = mock(LocalIcebergCatalog.class);
    when(localCatalogFactory.createCatalog(any())).thenReturn(catalog);
    when(catalog.listTables(eq(NS1), any(PageToken.class)))
        .thenReturn(
            Page.page(
                PageToken.fromLimit(100),
                new ArrayList<>(List.of(TABLE2)),
                EntityIdToken.fromEntityId(1L)));
    when(realmConfig.getConfig(LIST_PAGINATION_ENABLED, catalogEntity)).thenReturn(true);
    when(realmConfig.getConfig(LIST_PAGINATION_MAX_PAGE_SIZE, catalogEntity)).thenReturn(100);

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();
    var response = handler.listTables(NS1, "", null);

    assertThat(response.nextPageToken()).isNotNull();
  }

  /**
   * A page token carries the page size it was minted with, so a token issued before the limit was
   * configured (or a hand-crafted one) must not be able to escape the bound.
   */
  @Test
  void listTablesBoundsPageSizeEncodedInThePageToken() {
    LocalIcebergCatalog catalog = mock(LocalIcebergCatalog.class);
    when(localCatalogFactory.createCatalog(any())).thenReturn(catalog);
    when(catalog.listTables(eq(NS1), any(PageToken.class)))
        .thenReturn(Page.fromItems(new ArrayList<>(List.of(TABLE2))));
    when(realmConfig.getConfig(LIST_PAGINATION_ENABLED, catalogEntity)).thenReturn(true);
    when(realmConfig.getConfig(LIST_PAGINATION_MAX_PAGE_SIZE, catalogEntity)).thenReturn(100);

    // A token minted with a page size well above the configured maximum, and no explicit pageSize
    String oversizedToken =
        Page.page(
                PageToken.fromLimit(5000),
                new ArrayList<>(List.of(TABLE2)),
                EntityIdToken.fromEntityId(1L))
            .encodedResponseToken();

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();
    handler.listTables(NS1, oversizedToken, null);

    ArgumentCaptor<PageToken> pageTokenCaptor = ArgumentCaptor.forClass(PageToken.class);
    verify(catalog).listTables(eq(NS1), pageTokenCaptor.capture());
    assertThat(pageTokenCaptor.getValue().pageSize()).hasValue(100);
  }

  /** A non-positive maximum means unlimited, so a requested size passes through untouched. */
  @ParameterizedTest
  @CsvSource({"0", "-1"})
  void listTablesTreatsNonPositiveConfiguredMaximumAsUnlimited(int unlimitedMax) {
    LocalIcebergCatalog catalog = mock(LocalIcebergCatalog.class);
    when(localCatalogFactory.createCatalog(any())).thenReturn(catalog);
    when(catalog.listTables(eq(NS1), any(PageToken.class)))
        .thenReturn(Page.fromItems(new ArrayList<>(List.of(TABLE2))));
    when(realmConfig.getConfig(LIST_PAGINATION_ENABLED, catalogEntity)).thenReturn(true);
    when(realmConfig.getConfig(LIST_PAGINATION_MAX_PAGE_SIZE, catalogEntity))
        .thenReturn(unlimitedMax);

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();
    handler.listTables(NS1, null, 50);

    ArgumentCaptor<PageToken> pageTokenCaptor = ArgumentCaptor.forClass(PageToken.class);
    verify(catalog).listTables(eq(NS1), pageTokenCaptor.capture());
    assertThat(pageTokenCaptor.getValue().pageSize()).hasValue(50);
  }

  /**
   * A client may ask for any page size, but the Iceberg REST specification treats it as an upper
   * bound, so requests above the configured maximum must be reduced rather than rejected.
   */
  @ParameterizedTest
  @CsvSource({
    // requested, configured maximum, expected page size reaching the catalog
    "5000, 100, 100",
    "100, 100, 100",
    "10, 100, 10",
    "0, 100, 0",
  })
  void listTablesBoundsRequestedPageSizeByConfiguredMaximum(
      int requestedPageSize, int maxPageSize, int expectedPageSize) {
    LocalIcebergCatalog catalog = mock(LocalIcebergCatalog.class);
    when(localCatalogFactory.createCatalog(any())).thenReturn(catalog);
    when(catalog.listTables(eq(NS1), any(PageToken.class)))
        .thenReturn(Page.fromItems(new ArrayList<>(List.of(TABLE2))));
    when(realmConfig.getConfig(LIST_PAGINATION_ENABLED, catalogEntity)).thenReturn(true);
    when(realmConfig.getConfig(LIST_PAGINATION_MAX_PAGE_SIZE, catalogEntity))
        .thenReturn(maxPageSize);

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();
    handler.listTables(NS1, null, requestedPageSize);

    ArgumentCaptor<PageToken> pageTokenCaptor = ArgumentCaptor.forClass(PageToken.class);
    verify(catalog).listTables(eq(NS1), pageTokenCaptor.capture());
    assertThat(pageTokenCaptor.getValue().pageSize()).hasValue(expectedPageSize);
  }

  /**
   * A staged create only needs the default location, which the catalog can supply directly. Going
   * through a create transaction to read the location back costs an extra passthrough resolution of
   * the table path and discards everything else it builds.
   */
  @Test
  void createTableStagedDerivesDefaultLocationWithoutBuildingATransaction() {
    String defaultLocation = "s3://fake-bucket/tables/table2";

    LocalIcebergCatalog icebergCatalog = mock(LocalIcebergCatalog.class);
    when(localCatalogFactory.createCatalog(any())).thenReturn(icebergCatalog);
    when(icebergCatalog.resolveTableLikeLocation(any(), any())).thenCallRealMethod();
    when(icebergCatalog.defaultWarehouseLocation(TABLE2)).thenReturn(defaultLocation);

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();

    LoadTableResponse response =
        handler.createTableStaged(
            TABLE2.namespace(),
            CreateTableRequest.builder()
                .withName(TABLE2.name())
                .withSchema(
                    new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())))
                .build(),
            EnumSet.noneOf(AccessDelegationMode.class),
            Optional.empty());

    assertThat(response.tableMetadata().location()).isEqualTo(defaultLocation);
  }

  /**
   * A staged create that carries a client-specified location must still run it through the
   * catalog's transform, so the table inherits any location override the catalog applies.
   */
  @Test
  void createTableStagedTransformsAClientSpecifiedLocation() {
    String requestedLocation = "s3://fake-bucket/requested/table2";
    String transformedLocation = "s3://fake-bucket/transformed/table2";

    LocalIcebergCatalog icebergCatalog = mock(LocalIcebergCatalog.class);
    when(localCatalogFactory.createCatalog(any())).thenReturn(icebergCatalog);
    when(realmConfig.getConfig(
            eq(FeatureConfiguration.ALLOW_CLIENT_SPECIFIED_TABLE_LOCATION), eq(catalogEntity)))
        .thenReturn(true);
    when(icebergCatalog.resolveTableLikeLocation(any(), any())).thenCallRealMethod();
    when(icebergCatalog.transformTableLikeLocation(TABLE2, requestedLocation))
        .thenReturn(transformedLocation);

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newHandler();

    LoadTableResponse response =
        handler.createTableStaged(
            TABLE2.namespace(),
            CreateTableRequest.builder()
                .withName(TABLE2.name())
                .withLocation(requestedLocation)
                .withSchema(
                    new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())))
                .build(),
            EnumSet.noneOf(AccessDelegationMode.class),
            Optional.empty());

    assertThat(response.tableMetadata().location()).isEqualTo(transformedLocation);
  }

  /**
   * Returns a handler for a federated (HIVE) catalog whose only allowed location is {@link
   * #ALLOWED_LOCATION}, backed by {@code remoteCatalog}.
   */
  private IcebergCatalogHandler newFederatedHandler(
      Catalog remoteCatalog, boolean allowFederatedCredentialVending) {
    return newFederatedHandler(ConnectionType.HIVE, remoteCatalog, allowFederatedCredentialVending);
  }

  /** Like {@link #newFederatedHandler(Catalog, boolean)}, for the given connection type. */
  @SuppressWarnings("unchecked")
  private IcebergCatalogHandler newFederatedHandler(
      ConnectionType connectionType,
      Catalog remoteCatalog,
      boolean allowFederatedCredentialVending) {
    IcebergCatalogHandler handler = newHandler(ReservedProperties.NONE);

    ConnectionConfigInfoDpo connectionConfig = mock(ConnectionConfigInfoDpo.class);
    when(connectionConfig.getConnectionTypeCode()).thenReturn(connectionType.getCode());
    when(catalogEntity.getConnectionConfigInfoDpo()).thenReturn(connectionConfig);
    when(realmConfig.getConfig(FeatureConfiguration.ENABLE_CATALOG_FEDERATION)).thenReturn(true);
    FederatedCatalogFactory factory = mock(FederatedCatalogFactory.class);
    when(factory.createCatalog(any(), any(), any())).thenReturn(remoteCatalog);
    Instance<FederatedCatalogFactory> selected = mock(Instance.class);
    when(selected.isResolvable()).thenReturn(true);
    when(selected.get()).thenReturn(factory);
    when(federatedCatalogFactories.select(any())).thenReturn(selected);

    when(realmConfig.getConfig(
            FeatureConfiguration.ALLOW_FEDERATED_CATALOGS_CREDENTIAL_VENDING, catalogEntity))
        .thenReturn(allowFederatedCredentialVending);
    when(realmConfig.getConfig(FeatureConfiguration.ALLOW_WILDCARD_LOCATION)).thenReturn(false);
    when(realmConfig.getConfig(
            eq(FeatureConfiguration.ALLOW_UNSTRUCTURED_TABLE_LOCATION), any(CatalogEntity.class)))
        .thenReturn(false);
    CatalogEntity storageCatalog =
        new CatalogEntity.Builder()
            .setName(CATALOG_NAME)
            .setCatalogType("EXTERNAL")
            .setDefaultBaseLocation(ALLOWED_LOCATION)
            .addInternalProperty(
                PolarisEntityConstants.getStorageConfigInfoPropertyName(),
                FileStorageConfigurationInfo.builder()
                    .addAllowedLocation(ALLOWED_LOCATION)
                    .build()
                    .serialize())
            .build();
    when(resolvedPath.getRawFullPath()).thenReturn(List.of(storageCatalog));
    return handler;
  }

  /** The builder a stubbed remote catalog returns for TABLE2, and its uncommitted transaction. */
  private record StubbedTableBuilder(TableBuilder builder, Transaction createTransaction) {}

  /**
   * Stubs {@code remoteCatalog} so that building TABLE2 yields a builder whose uncommitted create
   * transaction reports {@code defaultLocation} and whose create() returns a table at {@code
   * createdLocation}.
   */
  private StubbedTableBuilder stubTableBuilder(
      Catalog remoteCatalog, String defaultLocation, String createdLocation) {
    TableBuilder builder = mock(TableBuilder.class, RETURNS_SELF);
    when(remoteCatalog.buildTable(TABLE2, SCHEMA)).thenReturn(builder);

    Table transactionTable = mock(Table.class);
    when(transactionTable.location()).thenReturn(defaultLocation);
    Transaction createTransaction = mock(Transaction.class);
    when(createTransaction.table()).thenReturn(transactionTable);
    when(builder.createTransaction()).thenReturn(createTransaction);

    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            SCHEMA, PartitionSpec.unpartitioned(), createdLocation, Map.of());
    TableOperations ops = mock(TableOperations.class);
    when(ops.current()).thenReturn(metadata);
    BaseTable table = mock(BaseTable.class);
    when(table.operations()).thenReturn(ops);
    when(builder.create()).thenReturn(table);
    return new StubbedTableBuilder(builder, createTransaction);
  }

  private static CreateTableRequest createTableRequest(
      String location, Map<String, String> properties) {
    return CreateTableRequest.builder()
        .withName(TABLE2.name())
        .withSchema(SCHEMA)
        .withLocation(location)
        // the builder looks up null values, which immutable maps reject
        .setProperties(new HashMap<>(properties))
        .build();
  }

  private static LoadTableResponse createTableDirect(
      IcebergCatalogHandler handler, CreateTableRequest request) {
    return handler.createTableDirect(
        TABLE2.namespace(), request, EnumSet.noneOf(AccessDelegationMode.class), Optional.empty());
  }

  /**
   * A federated catalog persists the table as soon as create() is called, so a location outside the
   * allowed locations must be rejected before that, not while building the response.
   */
  @Test
  void federatedCreateTableDirectRejectsDisallowedLocationBeforeCreating() {
    Catalog remoteCatalog = mock(Catalog.class);
    TableBuilder builder =
        stubTableBuilder(remoteCatalog, DISALLOWED_TABLE_LOCATION, DISALLOWED_TABLE_LOCATION)
            .builder();

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newFederatedHandler(remoteCatalog, true);

    assertThatThrownBy(() ->
            createTableDirect(handler, createTableRequest(DISALLOWED_TABLE_LOCATION, Map.of())))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("has locations outside the catalog's current allowed locations");

    verify(builder, never()).create();
    verify(builder, never()).createTransaction();
  }

  /**
   * Without a location in the request the remote catalog picks a default, for HMS the location of
   * the database. It is read from a create transaction that is never committed.
   */
  @Test
  void federatedCreateTableDirectRejectsDisallowedDefaultLocationBeforeCreating() {
    Catalog remoteCatalog = mock(Catalog.class);
    StubbedTableBuilder stub =
        stubTableBuilder(remoteCatalog, DISALLOWED_TABLE_LOCATION, DISALLOWED_TABLE_LOCATION);
    TableBuilder builder = stub.builder();

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newFederatedHandler(remoteCatalog, true);

    assertThatThrownBy(() -> createTableDirect(handler, createTableRequest(null, Map.of())))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("has locations outside the catalog's current allowed locations");

    verify(builder, never()).create();
    verify(stub.createTransaction(), never()).commitTransaction();
  }

  @ParameterizedTest
  @ValueSource(strings = {"write.data.path", "write.metadata.path"})
  void federatedCreateTableDirectRejectsDisallowedWritePathBeforeCreating(String property) {
    Catalog remoteCatalog = mock(Catalog.class);
    TableBuilder builder =
        stubTableBuilder(remoteCatalog, ALLOWED_TABLE_LOCATION, ALLOWED_TABLE_LOCATION).builder();

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newFederatedHandler(remoteCatalog, true);

    assertThatThrownBy(() ->
            createTableDirect(
                handler,
                createTableRequest(
                    ALLOWED_TABLE_LOCATION, Map.of(property, DISALLOWED_TABLE_LOCATION))))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining(DISALLOWED_TABLE_LOCATION);

    verify(builder, never()).create();
  }

  @Test
  void federatedCreateTableDirectCreatesTableAtAllowedLocation() {
    Catalog remoteCatalog = mock(Catalog.class);
    TableBuilder builder =
        stubTableBuilder(remoteCatalog, ALLOWED_TABLE_LOCATION, ALLOWED_TABLE_LOCATION).builder();

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newFederatedHandler(remoteCatalog, true);

    LoadTableResponse response =
        createTableDirect(handler, createTableRequest(ALLOWED_TABLE_LOCATION, Map.of()));

    assertThat(response.tableMetadata().location()).isEqualTo(ALLOWED_TABLE_LOCATION);
    verify(builder).withLocation(ALLOWED_TABLE_LOCATION);
    verify(builder).create();
    verify(builder, never()).createTransaction();
  }

  @Test
  void federatedCreateTableDirectCreatesTableAtAllowedDefaultLocation() {
    Catalog remoteCatalog = mock(Catalog.class);
    StubbedTableBuilder stub =
        stubTableBuilder(remoteCatalog, ALLOWED_TABLE_LOCATION, ALLOWED_TABLE_LOCATION);
    TableBuilder builder = stub.builder();

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newFederatedHandler(remoteCatalog, true);

    LoadTableResponse response = createTableDirect(handler, createTableRequest(null, Map.of()));

    assertThat(response.tableMetadata().location()).isEqualTo(ALLOWED_TABLE_LOCATION);
    // the remote catalog still chooses the location itself
    verify(builder).withLocation(null);
    verify(builder).create();
    verify(stub.createTransaction(), never()).commitTransaction();
  }

  /**
   * Locations of federated tables are only checked when credential vending is allowed for federated
   * catalogs. With it disabled, creating a table must keep working as before, without asking the
   * remote catalog for a default location.
   */
  @Test
  void federatedCreateTableDirectSkipsLocationCheckWhenCredentialVendingIsDisallowed() {
    Catalog remoteCatalog = mock(Catalog.class);
    TableBuilder builder =
        stubTableBuilder(remoteCatalog, DISALLOWED_TABLE_LOCATION, DISALLOWED_TABLE_LOCATION)
            .builder();

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler = newFederatedHandler(remoteCatalog, false);

    LoadTableResponse response = createTableDirect(handler, createTableRequest(null, Map.of()));

    assertThat(response.tableMetadata().location()).isEqualTo(DISALLOWED_TABLE_LOCATION);
    verify(builder).create();
    verify(builder, never()).createTransaction();
  }

  /**
   * Returns an Iceberg REST catalog backed by {@code backend}, whose default table location is
   * under {@link #ALLOWED_LOCATION}. Like some REST servers, it rejects stage-create requests,
   * which it records in {@code stageCreates}.
   */
  private static RESTCatalog restCatalogWithoutStageCreate(
      InMemoryCatalog backend, List<CreateTableRequest> stageCreates) {
    backend.initialize("remote", Map.of(CatalogProperties.WAREHOUSE_LOCATION, ALLOWED_LOCATION));
    backend.createNamespace(NS1);
    RESTCatalogAdapter adapter =
        new RESTCatalogAdapter(backend) {
          @Override
          protected <T extends RESTResponse> T execute(
              HTTPRequest request,
              Class<T> responseType,
              Consumer<ErrorResponse> errorHandler,
              Consumer<Map<String, String>> responseHeaders,
              ParserContext parserContext) {
            if (request.body() instanceof CreateTableRequest create && create.stageCreate()) {
              stageCreates.add(create);
              throw new BadRequestException("Stage-create is not supported");
            }
            return super.execute(
                request, responseType, errorHandler, responseHeaders, parserContext);
          }
        };
    RESTCatalog restCatalog =
        new RESTCatalog(SessionCatalog.SessionContext.createEmpty(), config -> adapter);
    restCatalog.initialize(
        "remote",
        Map.of(
            CatalogProperties.URI,
            "ignored",
            CatalogProperties.FILE_IO_IMPL,
            InMemoryFileIO.class.getName()));
    return restCatalog;
  }

  /**
   * For an Iceberg REST remote, createTransaction() is not local: it sends a stage-create request
   * to the remote. A create without a location must not depend on the remote supporting
   * stage-create, so it must not send one. The location the remote picks is still checked while
   * building the response.
   */
  @Test
  void federatedRestCreateTableDirectWithoutLocationDoesNotStageCreate() {
    InMemoryCatalog backend = new InMemoryCatalog();
    List<CreateTableRequest> stageCreates = new ArrayList<>();
    RESTCatalog remoteCatalog = restCatalogWithoutStageCreate(backend, stageCreates);

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler =
        newFederatedHandler(ConnectionType.ICEBERG_REST, remoteCatalog, true);

    LoadTableResponse response = createTableDirect(handler, createTableRequest(null, Map.of()));

    assertThat(response.tableMetadata().location()).isEqualTo(ALLOWED_TABLE_LOCATION);
    assertThat(stageCreates).isEmpty();
    assertThat(backend.tableExists(TABLE2)).isTrue();
  }

  /** A location given in the request is still checked before the REST remote creates the table. */
  @Test
  void federatedRestCreateTableDirectRejectsDisallowedLocationBeforeCreating() {
    InMemoryCatalog backend = new InMemoryCatalog();
    List<CreateTableRequest> stageCreates = new ArrayList<>();
    RESTCatalog remoteCatalog = restCatalogWithoutStageCreate(backend, stageCreates);

    @SuppressWarnings("resource")
    IcebergCatalogHandler handler =
        newFederatedHandler(ConnectionType.ICEBERG_REST, remoteCatalog, true);

    assertThatThrownBy(() ->
            createTableDirect(handler, createTableRequest(DISALLOWED_TABLE_LOCATION, Map.of())))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("has locations outside the catalog's current allowed locations");

    assertThat(stageCreates).isEmpty();
    assertThat(backend.tableExists(TABLE2)).isFalse();
  }
}
