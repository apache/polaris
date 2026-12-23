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

import static org.apache.polaris.core.auth.PolarisAuthorizableOperation.CREATE_TABLE_STAGED_WITH_WRITE_DELEGATION;
import static org.apache.polaris.core.auth.PolarisAuthorizableOperation.LOAD_TABLE_WITH_READ_DELEGATION;
import static org.apache.polaris.core.auth.PolarisAuthorizableOperation.LOAD_TABLE_WITH_WRITE_DELEGATION;
import static org.apache.polaris.core.auth.PolarisPrincipalAttributes.EXTERNAL_PRINCIPAL_ATTRIBUTE_KEY;
import static org.apache.polaris.core.auth.PolarisPrincipalAttributes.JWT_ATTRIBUTE_KEY;
import static org.apache.polaris.service.admin.PolarisAuthzTestBase.SCHEMA;
import static org.apache.polaris.service.catalog.iceberg.StagedCredentialTestKeys.tokenConfiguration;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.auth0.jwt.JWT;
import com.auth0.jwt.algorithms.Algorithm;
import jakarta.ws.rs.core.SecurityContext;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.rest.requests.CreateNamespaceRequest;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.ImmutableLoadCredentialsResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.polaris.core.admin.model.AwsStorageConfigInfo;
import org.apache.polaris.core.admin.model.Catalog;
import org.apache.polaris.core.admin.model.CatalogProperties;
import org.apache.polaris.core.admin.model.CreateCatalogRequest;
import org.apache.polaris.core.admin.model.StorageConfigInfo;
import org.apache.polaris.core.admin.model.UpdateCatalogRequest;
import org.apache.polaris.core.auth.AuthorizationDecision;
import org.apache.polaris.core.auth.AuthorizationRequest;
import org.apache.polaris.core.auth.AuthorizationState;
import org.apache.polaris.core.auth.NonRBACResolutionSemantics;
import org.apache.polaris.core.auth.PolarisAuthorizableOperation;
import org.apache.polaris.core.auth.PolarisAuthorizer;
import org.apache.polaris.core.auth.PolarisPrincipal;
import org.apache.polaris.core.collection.ImmutableAttributeMap;
import org.apache.polaris.core.config.FeatureConfiguration;
import org.apache.polaris.core.entity.PolarisEntity;
import org.apache.polaris.core.entity.PolarisEntityCore;
import org.apache.polaris.core.entity.PolarisEntitySubType;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.entity.table.GenericTableEntity;
import org.apache.polaris.core.entity.table.IcebergTableLikeEntity;
import org.apache.polaris.core.persistence.pagination.PageToken;
import org.apache.polaris.core.persistence.resolver.ResolvedPathKey;
import org.apache.polaris.core.storage.CredentialVendingContext;
import org.apache.polaris.core.storage.StorageAccessProperty;
import org.apache.polaris.service.TestServices;
import org.apache.polaris.service.catalog.AccessDelegationMode;
import org.apache.polaris.service.catalog.PolarisPassthroughResolutionView;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.threeten.extra.MutableClock;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;
import software.amazon.awssdk.services.sts.model.AssumeRoleResponse;
import software.amazon.awssdk.services.sts.model.Credentials;
import software.amazon.awssdk.services.sts.model.Tag;

class StagedCredentialRefreshTest {
  private static final String CATALOG = "warehouse";
  private static final Namespace NAMESPACE = Namespace.of("db");
  private static final Namespace SIBLING_NAMESPACE = Namespace.of("sibling");
  private static final Map<String, Object> STAGED_REFRESH_CONFIG =
      Map.of(
          FeatureConfiguration.ENABLE_STAGED_CREDENTIAL_REFRESH.key(), "true",
          FeatureConfiguration.DEFAULT_UNIQUE_TABLE_LOCATION_ENABLED.key(), "true",
          FeatureConfiguration.ALLOW_CLIENT_SPECIFIED_TABLE_LOCATION.key(), "false",
          FeatureConfiguration.VALIDATE_VIEW_LOCATION_OVERLAP.key(), "false");

  private static final TableIdentifier TABLE = TableIdentifier.of(NAMESPACE, "table");
  private static final CreateTableRequest CREATE =
      CreateTableRequest.builder().withName(TABLE.name()).withSchema(SCHEMA).stageCreate().build();
  private static final String ENDPOINT = "renewal-path";
  private static final String SESSION_TOKEN = StorageAccessProperty.AWS_TOKEN.getPropertyName();
  private static final String REFRESH_ENDPOINT =
      StorageAccessProperty.AWS_REFRESH_CREDENTIALS_ENDPOINT.getPropertyName();

  @TempDir Path tempDir;

  private final MutableClock clock = MutableClock.of(Instant.now(), ZoneOffset.UTC);
  private final StsClient sts = mockSts(clock);
  private final Map<String, Object> config = new HashMap<>(STAGED_REFRESH_CONFIG);
  private final Set<PolarisAuthorizableOperation> deniedOperations =
      EnumSet.noneOf(PolarisAuthorizableOperation.class);
  private final TestServices.Builder builder =
      TestServices.builder().config(config).clock(clock).stsClient(sts);

  private TestServices createServices() throws Exception {
    return createServices(new StagedCredentialTokens(clock, tokenConfiguration(tempDir)));
  }

  private TestServices createServices(StagedCredentialTokens tokens) {
    var services = builder.stagedCredentialTokens(tokens).build();
    createCatalog(services);
    clearInvocations(sts);
    return services;
  }

  private static LoadTableResponse stage(TestServices services) throws Exception {
    return stage(services, services.securityContext(), NAMESPACE, CREATE);
  }

  private static LoadTableResponse stage(
      TestServices services,
      SecurityContext security,
      Namespace namespace,
      CreateTableRequest request)
      throws Exception {
    try (var handler = services.catalogAdapter().newHandler(security, CATALOG)) {
      return handler.createTableStaged(
          namespace,
          request,
          EnumSet.of(AccessDelegationMode.VENDED_CREDENTIALS),
          Optional.of(ENDPOINT));
    }
  }

  private static ImmutableLoadCredentialsResponse refresh(TestServices services, String token)
      throws Exception {
    return loadCredentials(services, services.securityContext(), TABLE, List.of(token));
  }

  private static ImmutableLoadCredentialsResponse loadCredentials(
      TestServices services,
      SecurityContext security,
      TableIdentifier identifier,
      List<String> headers)
      throws Exception {
    try (var handler = services.catalogAdapter().newHandler(security, CATALOG)) {
      return handler.loadCredentials(identifier, Optional.empty(), headers);
    }
  }

  private enum OrdinaryStage {
    REFRESH_OFF_BY_DEFAULT,
    UNIQUE_LOCATIONS_DISABLED,
    NO_STABLE_IDENTITY,
    CUSTOM_PROVIDER,
    EXPLICIT_LOCATION
  }

  @ParameterizedTest
  @EnumSource(OrdinaryStage.class)
  void testIneligibleCreatesKeepOrdinaryCredentials(OrdinaryStage scenario) throws Exception {
    var request =
        CreateTableRequest.builder().withName(TABLE.name()).withSchema(SCHEMA).stageCreate();
    switch (scenario) {
      case REFRESH_OFF_BY_DEFAULT ->
          config.remove(FeatureConfiguration.ENABLE_STAGED_CREDENTIAL_REFRESH.key());
      case UNIQUE_LOCATIONS_DISABLED ->
          config.put(FeatureConfiguration.DEFAULT_UNIQUE_TABLE_LOCATION_ENABLED.key(), "false");
      case NO_STABLE_IDENTITY -> builder.authorizer(resolvingAuthorizer());
      case CUSTOM_PROVIDER ->
          request.setProperty(
              TableProperties.WRITE_LOCATION_PROVIDER_IMPL, "example.LocationProvider");
      case EXPLICIT_LOCATION -> {
        config.put(FeatureConfiguration.ALLOW_CLIENT_SPECIFIED_TABLE_LOCATION.key(), "true");
        request.withLocation("s3://bucket/warehouse/db/explicit_location");
      }
    }
    var tokens = mock(StagedCredentialTokens.class);
    var services = createServices(tokens);
    var security =
        scenario == OrdinaryStage.NO_STABLE_IDENTITY
            ? externalSecurityContext(
                ImmutableAttributeMap.builder().put(EXTERNAL_PRINCIPAL_ATTRIBUTE_KEY, true).build())
            : services.securityContext();
    var create = request.build();
    var staged = stage(services, security, NAMESPACE, create);
    assertThat(staged.config())
        .containsKey(SESSION_TOKEN)
        .doesNotContainKey(StagedCredentialTokens.HEADER_CONFIG)
        .containsEntry(REFRESH_ENDPOINT, ENDPOINT);
    if (create.location() != null) {
      assertThat(staged.tableMetadata().location()).isEqualTo(create.location());
    }
    verifyNoInteractions(tokens);
  }

  @Test
  void testMinimumLifetimeStartsAfterValidationAndSurvivesSecondBoundary() throws Exception {
    var validationFinished =
        clock.instant().truncatedTo(ChronoUnit.SECONDS).plusSeconds(2).plusMillis(999);
    var keys = tokenConfiguration(tempDir);
    when(keys.maxTokenLifetime()).thenReturn(Duration.ofSeconds(906));
    var tokens = Mockito.spy(new StagedCredentialTokens(clock, keys));
    builder.metaStoreManagerDecorator(Mockito::spy);
    config.put(FeatureConfiguration.VALIDATE_VIEW_LOCATION_OVERLAP.key(), "true");
    var services = createServices(tokens);
    clearInvocations(services.metaStoreManager());
    doAnswer(
            invocation -> {
              var page = invocation.callRealMethod();
              clock.setInstant(validationFinished);
              return page;
            })
        .when(services.metaStoreManager())
        .listFullEntities(
            any(),
            any(),
            eq(PolarisEntityType.NAMESPACE),
            any(),
            argThat(PageToken::paginationRequested));
    doAnswer(
            invocation -> {
              var deadline = invocation.callRealMethod();
              clock.add(Duration.ofMillis(2));
              return deadline;
            })
        .when(tokens)
        .deadline(any());

    var staged = stage(services);
    assertThat(stagedToken(staged)).isNotBlank();
    assertThat(staged.config())
        .containsEntry(
            StorageAccessProperty.AWS_SESSION_TOKEN_EXPIRES_AT_MS.getPropertyName(),
            String.valueOf(clock.instant().plusSeconds(900).toEpochMilli()));
    verify(tokens).deadline(validationFinished);
    verify(services.metaStoreManager(), Mockito.never())
        .listEntities(any(), any(), eq(PolarisEntityType.TABLE_LIKE), any(), any());
    verify(sts)
        .assumeRole(argThat((AssumeRoleRequest assumeRole) -> assumeRole.durationSeconds() == 900));
  }

  @Test
  void testExternalPrincipalRefreshRequiresSameIssuerAndSubject() throws Exception {
    builder.authorizer(resolvingAuthorizer());
    var services = createServices();
    String issuer = "https://issuer.example";
    String subject = "writer";
    var staged = stage(services, externalSecurityContext(issuer, subject), NAMESPACE, CREATE);
    var headers = List.of(stagedToken(staged));
    assertThat(
            loadCredentials(services, externalSecurityContext(issuer, subject), TABLE, headers)
                .credentials())
        .singleElement()
        .satisfies(credential ->
            assertThat(credential.prefix()).isEqualTo(staged.tableMetadata().location()));

    clearInvocations(sts);
    for (var securityContext :
        List.of(
            externalSecurityContext("https://other-issuer.example", subject),
            externalSecurityContext(issuer, "other-writer"))) {
      assertThatThrownBy(() -> loadCredentials(services, securityContext, TABLE, headers))
          .isInstanceOf(ForbiddenException.class)
          .hasMessage("Invalid or expired staged location token");
    }
    verifyNoInteractions(sts);
  }

  private static SecurityContext externalSecurityContext(String issuer, String subject) {
    // Model the authenticated identity attributes supplied by the authenticator for external users.
    String authenticationToken =
        JWT.create()
            .withIssuer(issuer)
            .withSubject(subject)
            .withJWTId(UUID.randomUUID().toString())
            .sign(Algorithm.HMAC256("test-signing-key"));
    return externalSecurityContext(
        ImmutableAttributeMap.builder()
            .put(EXTERNAL_PRINCIPAL_ATTRIBUTE_KEY, true)
            .put(JWT_ATTRIBUTE_KEY, authenticationToken)
            .build());
  }

  private static SecurityContext externalSecurityContext(ImmutableAttributeMap attributes) {
    var securityContext = mock(SecurityContext.class);
    when(securityContext.getUserPrincipal())
        .thenReturn(PolarisPrincipal.of("external-writer", attributes, Set.of()));
    return securityContext;
  }

  @Test
  void testStagedS3CredentialsIncludeTableAndFullNamespaceTags() throws Exception {
    config.put(
        FeatureConfiguration.SESSION_TAGS_IN_SUBSCOPED_CREDENTIAL.key(),
        List.of("namespace", "table"));
    var services = createServices();
    var namespace = Namespace.of("db", "child");
    createNamespace(services, namespace);
    var identifier = TableIdentifier.of(namespace, TABLE.name());
    var staged = stage(services, services.securityContext(), namespace, CREATE);
    services.storageCredentialCache().invalidateAll();
    loadCredentials(services, services.securityContext(), identifier, List.of(stagedToken(staged)));

    var requests = ArgumentCaptor.forClass(AssumeRoleRequest.class);
    verify(sts, times(2)).assumeRole(requests.capture());
    assertThat(requests.getAllValues())
        .allSatisfy(assumeRole ->
            assertThat(assumeRole.tags())
                .containsExactlyInAnyOrder(
                    Tag.builder()
                        .key(CredentialVendingContext.TAG_KEY_NAMESPACE)
                        .value("db.child")
                        .build(),
                    Tag.builder()
                        .key(CredentialVendingContext.TAG_KEY_TABLE)
                        .value("table")
                        .build()));
  }

  @Test
  void testMissingTableRequiresOneNonBlankStagingHeader() {
    var services = createServices(mock(StagedCredentialTokens.class));
    var security = services.securityContext();
    assertThatThrownBy(() -> loadCredentials(services, security, TABLE, List.of()))
        .isInstanceOf(NoSuchTableException.class);
    for (var values : List.of(List.of("a", "b"), List.of(" "), List.of("a,b"))) {
      assertThatThrownBy(() -> loadCredentials(services, security, TABLE, values))
          .isInstanceOf(ValidationException.class);
    }
    verifyNoInteractions(sts);
  }

  @Test
  void testStagedCredentialRefreshAndCommit() throws Exception {
    var fileIO =
        new InMemoryFileIO() {
          @Override
          public void close() {
            // The test shares one in-memory store across requests.
          }
        };
    builder
        .authorizer(resolvingAuthorizer())
        .fileIOFactorySupplier(() -> (accessConfig, className, properties) -> fileIO);
    var services = createServices();
    var staged = stage(services);
    String location = staged.tableMetadata().location();
    String token = stagedToken(staged);
    assertThat(token).isNotBlank();
    assertThat(staged.config()).containsEntry(REFRESH_ENDPOINT, ENDPOINT);

    clearInvocations(sts);
    assertThat(refresh(services, token).credentials())
        .singleElement()
        .satisfies(credential ->
            assertThat(credential.config())
                .containsEntry(SESSION_TOKEN, staged.config().get(SESSION_TOKEN)));
    verifyNoInteractions(sts);
    services.storageCredentialCache().invalidateAll();
    assertThat(refresh(services, token).credentials())
        .singleElement()
        .satisfies(credential -> {
          assertThat(credential.prefix()).isEqualTo(location);
          assertThat(credential.config().get(SESSION_TOKEN))
              .isNotEqualTo(staged.config().get(SESSION_TOKEN));
        });
    assertThatThrownBy(() ->
            loadCredentials(
                services,
                services.securityContext(),
                TableIdentifier.of(NAMESPACE, "different"),
                List.of(token)))
        .isInstanceOf(ForbiddenException.class);

    var updates = new ArrayList<>(staged.tableMetadata().changes());
    updates.addFirst(new MetadataUpdate.AssignUUID(staged.tableMetadata().uuid()));
    var commit =
        UpdateTableRequest.create(
            TABLE, List.of(new UpdateRequirement.AssertTableDoesNotExist()), updates);
    try (var handler = services.catalogAdapter().newHandler(services.securityContext(), CATALOG)) {
      var committed = handler.updateTableForStagedCreate(TABLE, commit).tableMetadata();
      assertThat(committed.location()).isEqualTo(location);
      assertThat(committed.uuid()).isEqualTo(staged.tableMetadata().uuid());
    }

    deniedOperations.addAll(
        List.of(LOAD_TABLE_WITH_READ_DELEGATION, LOAD_TABLE_WITH_WRITE_DELEGATION));
    assertThatThrownBy(() -> refresh(services, token))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("Delegation denied");
    deniedOperations.clear();
    clock.add(Duration.ofHours(25));
    assertThat(refresh(services, token).credentials())
        .singleElement()
        .satisfies(credential -> assertThat(credential.prefix()).isEqualTo(location));
  }

  @ParameterizedTest
  @EnumSource(EligibilityChange.class)
  void testCurrentEligibilityRecheckedBeforeVending(EligibilityChange change) throws Exception {
    builder.authorizer(resolvingAuthorizer());
    if (change == EligibilityChange.PAGINATED_OVERLAP) {
      builder.metaStoreManagerDecorator(Mockito::spy);
    }
    var services = createServices();
    var staged = stage(services);
    String token = stagedToken(staged);
    clearInvocations(sts);

    switch (change) {
      case REVOKED_DELEGATION -> deniedOperations.add(CREATE_TABLE_STAGED_WITH_WRITE_DELEGATION);
      case RESTRICTED_ALLOWLIST -> narrowAllowedLocations(services);
      case PERSISTED_OVERLAP -> addOverlappingEntity(services, staged.tableMetadata().location());
      case PAGINATED_OVERLAP -> addPaginatedOverlap(services, staged.tableMetadata().location());
      case DISABLED_REFRESH ->
          config.put(FeatureConfiguration.ENABLE_STAGED_CREDENTIAL_REFRESH.key(), "false");
      case UNIQUE_LOCATIONS_DISABLED ->
          config.put(FeatureConfiguration.DEFAULT_UNIQUE_TABLE_LOCATION_ENABLED.key(), "false");
      case OCCUPIED_VIEW -> addViewAtStagedTarget(services, TABLE);
      case EXPIRED_TOKEN -> clock.add(Duration.ofHours(25));
    }

    Class<? extends RuntimeException> expected =
        switch (change) {
          case DISABLED_REFRESH, UNIQUE_LOCATIONS_DISABLED -> UnsupportedOperationException.class;
          case OCCUPIED_VIEW -> AlreadyExistsException.class;
          default -> ForbiddenException.class;
        };
    for (boolean cached : List.of(true, false)) {
      if (!cached) {
        services.storageCredentialCache().invalidateAll();
      }
      assertThatThrownBy(() -> refresh(services, token))
          .as("Recheck %s with cached credentials: %s", change, cached)
          .isInstanceOf(expected);
      verifyNoInteractions(sts);
    }
  }

  private PolarisAuthorizer resolvingAuthorizer() {
    PolarisAuthorizer authorizer = mock(PolarisAuthorizer.class, CALLS_REAL_METHODS);
    doAnswer(
            invocation -> {
              AuthorizationState state = invocation.getArgument(0);
              NonRBACResolutionSemantics.applySelectors(state, invocation.getArgument(1));
              state.resolve();
              return null;
            })
        .when(authorizer)
        .resolveAuthorizationInputs(any(), any(AuthorizationRequest.class));
    when(authorizer.authorize(any(), any(AuthorizationRequest.class)))
        .thenAnswer(invocation -> {
          AuthorizationRequest request = invocation.getArgument(1);
          return request.intents().stream()
                  .anyMatch(intent -> deniedOperations.contains(intent.operation()))
              ? AuthorizationDecision.deny("Delegation denied")
              : AuthorizationDecision.allow();
        });
    return authorizer;
  }

  private static String stagedToken(LoadTableResponse staged) {
    return staged.config().get(StagedCredentialTokens.HEADER_CONFIG);
  }

  private enum EligibilityChange {
    REVOKED_DELEGATION,
    RESTRICTED_ALLOWLIST,
    PERSISTED_OVERLAP,
    PAGINATED_OVERLAP,
    DISABLED_REFRESH,
    UNIQUE_LOCATIONS_DISABLED,
    OCCUPIED_VIEW,
    EXPIRED_TOKEN
  }

  private static void narrowAllowedLocations(TestServices services) {
    Catalog catalog;
    try (var response =
        services
            .catalogsApi()
            .getCatalog(CATALOG, services.realmContext(), services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(200);
      catalog = response.readEntity(Catalog.class);
    }
    String base = "s3://bucket/narrowed-warehouse";
    var update =
        UpdateCatalogRequest.builder()
            .setCurrentEntityVersion(catalog.getEntityVersion())
            .setStorageConfigInfo(storageConfig(base))
            .setProperties(Map.of("default-base-location", base))
            .build();
    try (var response =
        services
            .catalogsApi()
            .updateCatalog(CATALOG, update, services.realmContext(), services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(200);
    }
  }

  private static void addOverlappingEntity(TestServices services, String location) {
    addGenericTable(services, NAMESPACE, namespacePath(services, NAMESPACE), "other", location);
  }

  private static void addPaginatedOverlap(TestServices services, String location) {
    createNamespace(services, SIBLING_NAMESPACE);
    var siblingPath = namespacePath(services, SIBLING_NAMESPACE);
    addGenericTable(
        services, SIBLING_NAMESPACE, siblingPath, "first", "s3://bucket/warehouse/sibling/first");
    addGenericTable(services, SIBLING_NAMESPACE, siblingPath, "overlap", location);

    var metastore = services.metaStoreManager();
    var firstPage =
        metastore.listFullEntities(
            services.newCallContext(),
            siblingPath,
            PolarisEntityType.TABLE_LIKE,
            PolarisEntitySubType.ANY_SUBTYPE,
            PageToken.fromLimit(1));
    assertThat(firstPage.items()).extracting(PolarisEntityCore::getName).containsExactly("first");
    assertThat(firstPage.encodedResponseToken()).isNotBlank();
    doReturn(firstPage)
        .when(metastore)
        .listFullEntities(
            any(),
            eq(siblingPath),
            eq(PolarisEntityType.TABLE_LIKE),
            eq(PolarisEntitySubType.ANY_SUBTYPE),
            argThat(page -> page.paginationRequested() && page.value().isEmpty()));
  }

  private static List<PolarisEntityCore> namespacePath(TestServices services, Namespace namespace) {
    var view =
        new PolarisPassthroughResolutionView(
            services.resolutionManifestFactory(), services.principal(), CATALOG);
    var path = view.getResolvedPath(ResolvedPathKey.ofNamespace(namespace));
    return PolarisEntity.toCoreList(path.getRawFullPath());
  }

  private static void addGenericTable(
      TestServices services,
      Namespace namespace,
      List<PolarisEntityCore> parentPath,
      String name,
      String location) {
    var metastore = services.metaStoreManager();
    var context = services.newCallContext();
    var other =
        new GenericTableEntity.Builder(TableIdentifier.of(namespace, name), "delta")
            .setId(metastore.generateNewEntityId(context).getId())
            .setCatalogId(parentPath.getFirst().getId())
            .setParentId(parentPath.getLast().getId())
            .setBaseLocation(location)
            .setCreateTimestamp(services.clock().millis())
            .build();
    assertThat(metastore.createEntityIfNotExists(context, parentPath, other).isSuccess()).isTrue();
  }

  private static void addViewAtStagedTarget(TestServices services, TableIdentifier identifier) {
    var parentPath = namespacePath(services, identifier.namespace());
    var metastore = services.metaStoreManager();
    var context = services.newCallContext();
    String location = "s3://bucket/warehouse/db/committed-view";
    var view =
        new IcebergTableLikeEntity.Builder(
                PolarisEntitySubType.ICEBERG_VIEW, identifier, location + "/metadata/view.json")
            .setId(metastore.generateNewEntityId(context).getId())
            .setCatalogId(parentPath.getFirst().getId())
            .setParentId(parentPath.getLast().getId())
            .setBaseLocation(location)
            .setInternalProperties(Map.of(IcebergTableLikeEntity.LOCATION, location))
            .setCreateTimestamp(services.clock().millis())
            .build();
    assertThat(metastore.createEntityIfNotExists(context, parentPath, view).isSuccess()).isTrue();
  }

  private static StsClient mockSts(Clock clock) {
    StsClient sts = mock(StsClient.class);
    when(sts.assumeRole(isA(AssumeRoleRequest.class)))
        .thenAnswer(invocation ->
            AssumeRoleResponse.builder()
                .credentials(
                    Credentials.builder()
                        .accessKeyId("key")
                        .secretAccessKey("secret")
                        .sessionToken(UUID.randomUUID().toString())
                        .expiration(
                            clock
                                .instant()
                                .plusSeconds(
                                    invocation.<AssumeRoleRequest>getArgument(0).durationSeconds()))
                        .build())
                .build());
    return sts;
  }

  private void createCatalog(TestServices services) {
    String base = "s3://bucket/warehouse";
    var storage = storageConfig(base);
    var catalog =
        new Catalog(
            Catalog.TypeEnum.INTERNAL,
            CATALOG,
            CatalogProperties.builder().setDefaultBaseLocation(base).build(),
            null,
            null,
            null,
            storage);
    try (var response =
        services
            .catalogsApi()
            .createCatalog(
                new CreateCatalogRequest(catalog),
                services.realmContext(),
                services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(201);
    }
    createNamespace(services, NAMESPACE);
  }

  private static void createNamespace(TestServices services, Namespace namespace) {
    try (var response =
        services
            .restApi()
            .createNamespace(
                CATALOG,
                CreateNamespaceRequest.builder().withNamespace(namespace).build(),
                null,
                services.realmContext(),
                services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(200);
    }
  }

  private static AwsStorageConfigInfo storageConfig(String base) {
    return AwsStorageConfigInfo.builder()
        .setStorageType(StorageConfigInfo.StorageTypeEnum.S3)
        .setAllowedLocations(List.of(base))
        .setRoleArn("arn:aws:iam::123456789012:role/polaris")
        .build();
  }
}
