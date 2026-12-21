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
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Base64;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import javax.crypto.KeyGenerator;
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
import org.junit.jupiter.params.provider.MethodSource;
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

  @TempDir Path tempDir;

  static List<Map<String, Object>> ineligibleRefreshConfigurations() {
    var refreshOffByDefault = new HashMap<>(STAGED_REFRESH_CONFIG);
    refreshOffByDefault.remove(FeatureConfiguration.ENABLE_STAGED_CREDENTIAL_REFRESH.key());
    var uniqueLocationsDisabled = new HashMap<>(STAGED_REFRESH_CONFIG);
    uniqueLocationsDisabled.put(
        FeatureConfiguration.DEFAULT_UNIQUE_TABLE_LOCATION_ENABLED.key(), "false");
    return List.of(refreshOffByDefault, uniqueLocationsDisabled);
  }

  @ParameterizedTest
  @MethodSource("ineligibleRefreshConfigurations")
  void testStagedRefreshRequiresOptInAndUniqueLocations(Map<String, Object> config)
      throws Exception {
    var services = TestServices.builder().config(config).stsClient(mockSts()).build();
    createCatalog(services);
    var request =
        CreateTableRequest.builder().withName("table").withSchema(SCHEMA).stageCreate().build();
    var tokens = mock(StagedCredentialTokens.class);
    try (var handler = services.catalogAdapter().newHandler(services.securityContext(), CATALOG)) {
      var staged =
          handler.createTableStaged(
              NAMESPACE,
              request,
              EnumSet.of(AccessDelegationMode.VENDED_CREDENTIALS),
              Optional.of("renewal-path"),
              tokens);
      assertThat(staged.config())
          .containsKey(StorageAccessProperty.AWS_TOKEN.getPropertyName())
          .doesNotContainKey(StagedCredentialTokens.HEADER_CONFIG)
          .containsEntry(
              StorageAccessProperty.AWS_REFRESH_CREDENTIALS_ENDPOINT.getPropertyName(),
              "renewal-path");
    }
    verifyNoInteractions(tokens);
  }

  @Test
  void testStagedDeadlineStartsAfterLocationValidation() throws Exception {
    var start = Instant.now().truncatedTo(ChronoUnit.SECONDS).plusMillis(500);
    var validationFinished = start.plusSeconds(2);
    var clock = MutableClock.of(start, ZoneOffset.UTC);
    var sts = mockSts(() -> clock.instant().plusSeconds(900));
    var services =
        TestServices.builder()
            .config(STAGED_REFRESH_CONFIG)
            .clock(clock)
            .stsClient(sts)
            .metaStoreManagerDecorator(Mockito::spy)
            .build();
    createCatalog(services);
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
    var config = signingConfiguration("a", Map.of());
    when(config.maxTokenLifetime()).thenReturn(Duration.ofSeconds(906));
    var tokens = new StagedCredentialTokens(clock, config);
    var request =
        CreateTableRequest.builder().withName("table").withSchema(SCHEMA).stageCreate().build();
    clearInvocations(sts);

    try (var handler = services.catalogAdapter().newHandler(services.securityContext(), CATALOG)) {
      var staged =
          handler.createTableStaged(
              NAMESPACE,
              request,
              EnumSet.of(AccessDelegationMode.VENDED_CREDENTIALS),
              Optional.of("renewal-path"),
              tokens);
      assertThat(stagedToken(staged)).isNotBlank();
      assertThat(staged.config())
          .containsEntry(
              StorageAccessProperty.AWS_SESSION_TOKEN_EXPIRES_AT_MS.getPropertyName(),
              String.valueOf(validationFinished.plusSeconds(900).toEpochMilli()));
    }
    verify(sts)
        .assumeRole(argThat((AssumeRoleRequest assumeRole) -> assumeRole.durationSeconds() == 900));
  }

  @Test
  void testExternalPrincipalWithoutStableIdentityKeepsOrdinaryStaging() throws Exception {
    PolarisAuthorizer authorizer = resolvingAuthorizer();
    when(authorizer.authorize(any(), any(AuthorizationRequest.class)))
        .thenReturn(AuthorizationDecision.allow());
    var services =
        TestServices.builder()
            .config(STAGED_REFRESH_CONFIG)
            .authorizer(authorizer)
            .stsClient(mockSts())
            .build();
    createCatalog(services);
    var securityContext = mock(SecurityContext.class);
    when(securityContext.getUserPrincipal())
        .thenReturn(
            PolarisPrincipal.of(
                "external-writer",
                ImmutableAttributeMap.builder().put(EXTERNAL_PRINCIPAL_ATTRIBUTE_KEY, true).build(),
                Set.of()));
    var tokens = new StagedCredentialTokens(Clock.systemUTC(), signingConfiguration("a", Map.of()));
    var request =
        CreateTableRequest.builder().withName("table").withSchema(SCHEMA).stageCreate().build();

    try (var handler = services.catalogAdapter().newHandler(securityContext, CATALOG)) {
      var staged =
          handler.createTableStaged(
              NAMESPACE,
              request,
              EnumSet.of(AccessDelegationMode.VENDED_CREDENTIALS),
              Optional.of("renewal-path"),
              tokens);
      assertThat(staged.config())
          .containsKey(StorageAccessProperty.AWS_TOKEN.getPropertyName())
          .doesNotContainKey(StagedCredentialTokens.HEADER_CONFIG)
          .containsEntry(
              StorageAccessProperty.AWS_REFRESH_CREDENTIALS_ENDPOINT.getPropertyName(),
              "renewal-path");
    }
  }

  @Test
  void testExternalPrincipalRefreshRequiresSameIssuerAndSubject() throws Exception {
    PolarisAuthorizer authorizer = resolvingAuthorizer();
    when(authorizer.authorize(any(), any(AuthorizationRequest.class)))
        .thenReturn(AuthorizationDecision.allow());
    StsClient sts = mockSts();
    var services =
        TestServices.builder()
            .config(STAGED_REFRESH_CONFIG)
            .authorizer(authorizer)
            .stsClient(sts)
            .build();
    createCatalog(services);
    var tokens = new StagedCredentialTokens(Clock.systemUTC(), signingConfiguration("a", Map.of()));
    var adapter = services.catalogAdapter();
    var identifier = TableIdentifier.of(NAMESPACE, "table");
    String issuer = "https://issuer.example";
    String subject = "writer";
    LoadTableResponse staged;
    try (var handler = adapter.newHandler(externalSecurityContext(issuer, subject), CATALOG)) {
      staged =
          handler.createTableStaged(
              NAMESPACE,
              CreateTableRequest.builder()
                  .withName(identifier.name())
                  .withSchema(SCHEMA)
                  .stageCreate()
                  .build(),
              EnumSet.of(AccessDelegationMode.VENDED_CREDENTIALS),
              Optional.of("renewal-path"),
              tokens);
    }
    String token = stagedToken(staged);
    assertThat(token).isNotBlank();

    try (var handler = adapter.newHandler(externalSecurityContext(issuer, subject), CATALOG)) {
      assertThat(
              handler
                  .loadCredentials(identifier, Optional.empty(), List.of(token), tokens)
                  .credentials())
          .singleElement()
          .satisfies(credential ->
              assertThat(credential.prefix()).isEqualTo(staged.tableMetadata().location()));
    }

    clearInvocations(sts);
    for (var securityContext :
        List.of(
            externalSecurityContext("https://other-issuer.example", subject),
            externalSecurityContext(issuer, "other-writer"))) {
      try (var handler = adapter.newHandler(securityContext, CATALOG)) {
        assertThatThrownBy(
                () -> handler.loadCredentials(identifier, Optional.empty(), List.of(token), tokens))
            .isInstanceOf(ForbiddenException.class)
            .hasMessage("Invalid or expired staged location token");
      }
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
    var securityContext = mock(SecurityContext.class);
    when(securityContext.getUserPrincipal())
        .thenReturn(
            PolarisPrincipal.of(
                "external-writer",
                ImmutableAttributeMap.builder()
                    .put(EXTERNAL_PRINCIPAL_ATTRIBUTE_KEY, true)
                    .put(JWT_ATTRIBUTE_KEY, authenticationToken)
                    .build(),
                Set.of()));
    return securityContext;
  }

  @Test
  void testIneligibleLocationsKeepOrdinaryStageCredentials() throws Exception {
    var config = new HashMap<>(STAGED_REFRESH_CONFIG);
    config.put(FeatureConfiguration.ALLOW_CLIENT_SPECIFIED_TABLE_LOCATION.key(), "true");
    StsClient sts = mockSts();
    var services = TestServices.builder().config(config).stsClient(sts).build();
    createCatalog(services);
    var tokens = new StagedCredentialTokens(Clock.systemUTC(), signingConfiguration("a", Map.of()));
    var adapter = services.catalogAdapter();
    var delegation = EnumSet.of(AccessDelegationMode.VENDED_CREDENTIALS);
    var customProvider =
        CreateTableRequest.builder()
            .withName("custom_provider")
            .withSchema(SCHEMA)
            .stageCreate()
            .setProperty(TableProperties.WRITE_LOCATION_PROVIDER_IMPL, "example.LocationProvider")
            .build();
    String location = "s3://bucket/warehouse/db/explicit_location";
    var explicitLocation =
        CreateTableRequest.builder()
            .withName("explicit_location")
            .withSchema(SCHEMA)
            .stageCreate()
            .withLocation(location)
            .build();

    for (var request : List.of(customProvider, explicitLocation)) {
      try (var handler = adapter.newHandler(services.securityContext(), CATALOG)) {
        var staged =
            handler.createTableStaged(
                NAMESPACE, request, delegation, Optional.of("renewal-path"), tokens);
        assertThat(staged.config())
            .containsKey(StorageAccessProperty.AWS_TOKEN.getPropertyName())
            .doesNotContainKey(StagedCredentialTokens.HEADER_CONFIG)
            .containsEntry(
                StorageAccessProperty.AWS_REFRESH_CREDENTIALS_ENDPOINT.getPropertyName(),
                "renewal-path");
        if (request.location() != null) {
          assertThat(staged.tableMetadata().location()).isEqualTo(location);
        }
      }
    }
  }

  @Test
  void testStagedS3CredentialsIncludeTableAndFullNamespaceTags() throws Exception {
    var config = new HashMap<>(STAGED_REFRESH_CONFIG);
    config.put(
        FeatureConfiguration.SESSION_TAGS_IN_SUBSCOPED_CREDENTIAL.key(),
        List.of("namespace", "table"));
    StsClient sts = mockSts();
    var services = TestServices.builder().config(config).stsClient(sts).build();
    createCatalog(services);
    var namespace = Namespace.of("db", "child");
    createNamespace(services, namespace);
    var identifier = TableIdentifier.of(namespace, "table");
    var tokens = new StagedCredentialTokens(Clock.systemUTC(), signingConfiguration("a", Map.of()));
    var adapter = services.catalogAdapter();
    var request =
        CreateTableRequest.builder()
            .withName(identifier.name())
            .withSchema(SCHEMA)
            .stageCreate()
            .build();

    clearInvocations(sts);
    LoadTableResponse staged;
    try (var handler = adapter.newHandler(services.securityContext(), CATALOG)) {
      staged =
          handler.createTableStaged(
              namespace,
              request,
              EnumSet.of(AccessDelegationMode.VENDED_CREDENTIALS),
              Optional.of("renewal-path"),
              tokens);
    }
    services.storageCredentialCache().invalidateAll();
    try (var handler = adapter.newHandler(services.securityContext(), CATALOG)) {
      handler.loadCredentials(identifier, Optional.empty(), List.of(stagedToken(staged)), tokens);
    }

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
  void testStagedCredentialRefreshAndCommit() throws Exception {
    var config = signingConfiguration("a", Map.of());
    var firstReplica = new StagedCredentialTokens(Clock.systemUTC(), config);
    var secondReplica = new StagedCredentialTokens(Clock.systemUTC(), config);
    var pastDeadline =
        new StagedCredentialTokens(Clock.offset(Clock.systemUTC(), Duration.ofHours(25)), config);
    StsClient sts = mockSts();
    AtomicBoolean denyTableDelegation = new AtomicBoolean();
    PolarisAuthorizer authorizer = resolvingAuthorizer();
    when(authorizer.authorize(any(), any(AuthorizationRequest.class)))
        .thenAnswer(invocation -> {
          AuthorizationRequest request = invocation.getArgument(1);
          if (denyTableDelegation.get()
              && request.intents().stream()
                  .anyMatch(intent ->
                      intent.operation() == LOAD_TABLE_WITH_READ_DELEGATION
                          || intent.operation() == LOAD_TABLE_WITH_WRITE_DELEGATION)) {
            return AuthorizationDecision.deny("Committed table delegation is denied");
          }
          return AuthorizationDecision.allow();
        });
    var fileIO =
        new InMemoryFileIO() {
          @Override
          public void close() {
            // The test shares one in-memory store across requests.
          }
        };
    var services =
        TestServices.builder()
            .config(STAGED_REFRESH_CONFIG)
            .authorizer(authorizer)
            .stsClient(sts)
            .fileIOFactorySupplier(() -> (accessConfig, className, properties) -> fileIO)
            .build();
    createCatalog(services);
    var adapter = services.catalogAdapter();
    var identifier = TableIdentifier.of(NAMESPACE, "table");
    var create =
        CreateTableRequest.builder()
            .withName(identifier.name())
            .withSchema(SCHEMA)
            .stageCreate()
            .build();
    var modes = EnumSet.of(AccessDelegationMode.VENDED_CREDENTIALS);

    LoadTableResponse staged;
    try (var handler = adapter.newHandler(services.securityContext(), CATALOG)) {
      staged =
          handler.createTableStaged(
              NAMESPACE, create, modes, Optional.of("renewal-path"), firstReplica);
    }
    String location = staged.tableMetadata().location();
    String token = stagedToken(staged);
    assertThat(staged.config())
        .containsEntry(
            StorageAccessProperty.AWS_REFRESH_CREDENTIALS_ENDPOINT.getPropertyName(),
            "renewal-path")
        .containsEntry(StagedCredentialTokens.HEADER_CONFIG, token);
    assertThat(token).isNotBlank();
    assertThatThrownBy(() ->
            adapter.loadCredentials(
                CATALOG,
                "db",
                "table",
                null,
                null,
                services.realmContext(),
                services.securityContext()))
        .isInstanceOf(NoSuchTableException.class);

    services.storageCredentialCache().invalidateAll();
    try (var handler = adapter.newHandler(services.securityContext(), CATALOG)) {
      assertThat(
              handler
                  .loadCredentials(identifier, Optional.empty(), List.of(token), secondReplica)
                  .credentials())
          .singleElement()
          .satisfies(credential -> {
            assertThat(credential.prefix()).isEqualTo(location);
            assertThat(credential.config().get(StorageAccessProperty.AWS_TOKEN.getPropertyName()))
                .isNotEqualTo(
                    staged.config().get(StorageAccessProperty.AWS_TOKEN.getPropertyName()));
          });
    }
    try (var handler = adapter.newHandler(services.securityContext(), CATALOG)) {
      assertThatThrownBy(() ->
              handler.loadCredentials(
                  TableIdentifier.of(NAMESPACE, "different"),
                  Optional.empty(),
                  List.of(token),
                  secondReplica))
          .isInstanceOf(ForbiddenException.class);
    }
    for (var headerValues :
        List.of(List.of(token, token), List.of(" "), List.of(token + "," + token))) {
      try (var handler = adapter.newHandler(services.securityContext(), CATALOG)) {
        assertThatThrownBy(() ->
                handler.loadCredentials(identifier, Optional.empty(), headerValues, secondReplica))
            .isInstanceOf(ValidationException.class);
      }
    }
    try (var handler = adapter.newHandler(services.securityContext(), CATALOG)) {
      assertThatThrownBy(() ->
              handler.loadCredentials(identifier, Optional.empty(), List.of(token), pastDeadline))
          .isInstanceOf(ForbiddenException.class)
          .hasMessageContaining("expired staged location token");
    }

    var updates = new ArrayList<>(staged.tableMetadata().changes());
    updates.addFirst(new MetadataUpdate.AssignUUID(staged.tableMetadata().uuid()));
    var commit =
        UpdateTableRequest.create(
            identifier, List.of(new UpdateRequirement.AssertTableDoesNotExist()), updates);
    try (var handler = adapter.newHandler(services.securityContext(), CATALOG)) {
      var committed = handler.updateTableForStagedCreate(identifier, commit).tableMetadata();
      assertThat(committed.location()).isEqualTo(location);
      assertThat(committed.uuid()).isEqualTo(staged.tableMetadata().uuid());
    }
    try (var handler = adapter.newHandler(services.securityContext(), CATALOG)) {
      assertThat(
              handler
                  .loadCredentials(identifier, Optional.empty(), List.of(token), pastDeadline)
                  .credentials())
          .singleElement()
          .satisfies(credential -> assertThat(credential.prefix()).isEqualTo(location));
    }

    denyTableDelegation.set(true);
    try (var handler = adapter.newHandler(services.securityContext(), CATALOG)) {
      assertThatThrownBy(() ->
              handler.loadCredentials(identifier, Optional.empty(), List.of(token), secondReplica))
          .isInstanceOf(ForbiddenException.class)
          .hasMessageContaining("Committed table delegation is denied");
    }
  }

  @ParameterizedTest
  @EnumSource(EligibilityChange.class)
  void testCurrentEligibilityRecheckedBeforeVending(EligibilityChange change) throws Exception {
    AtomicBoolean denyDelegatedCreate = new AtomicBoolean();
    PolarisAuthorizer authorizer = resolvingAuthorizer();
    when(authorizer.authorize(any(), any(AuthorizationRequest.class)))
        .thenAnswer(invocation -> {
          AuthorizationRequest request = invocation.getArgument(1);
          if (denyDelegatedCreate.get()
              && request.intents().stream()
                  .anyMatch(
                      intent -> intent.operation() == CREATE_TABLE_STAGED_WITH_WRITE_DELEGATION)) {
            return AuthorizationDecision.deny("Delegated create privilege was revoked");
          }
          return AuthorizationDecision.allow();
        });

    StsClient sts = mockSts();
    var config = new HashMap<>(STAGED_REFRESH_CONFIG);
    var services =
        TestServices.builder()
            .config(config)
            .authorizer(authorizer)
            .stsClient(sts)
            .metaStoreManagerDecorator(Mockito::spy)
            .build();
    createCatalog(services);
    var adapter = services.catalogAdapter();
    adapter.stagedCredentialTokens =
        new StagedCredentialTokens(Clock.systemUTC(), signingConfiguration("a", Map.of()));
    LoadTableResponse staged;
    try (var handler = adapter.newHandler(services.securityContext(), CATALOG)) {
      staged =
          handler.createTableStaged(
              NAMESPACE,
              CreateTableRequest.builder()
                  .withName("table")
                  .withSchema(SCHEMA)
                  .stageCreate()
                  .build(),
              EnumSet.of(AccessDelegationMode.VENDED_CREDENTIALS),
              Optional.of("renewal-path"),
              adapter.stagedCredentialTokens);
    }

    var identifier = TableIdentifier.of(NAMESPACE, "table");
    clearInvocations(sts);
    try (var handler = adapter.newHandler(services.securityContext(), CATALOG)) {
      assertThat(
              handler
                  .loadCredentials(
                      identifier,
                      Optional.empty(),
                      List.of(stagedToken(staged)),
                      adapter.stagedCredentialTokens)
                  .credentials())
          .singleElement()
          .satisfies(credential ->
              assertThat(credential.config())
                  .containsEntry(
                      StorageAccessProperty.AWS_TOKEN.getPropertyName(),
                      staged.config().get(StorageAccessProperty.AWS_TOKEN.getPropertyName())));
    }
    verifyNoInteractions(sts);

    switch (change) {
      case REVOKED_DELEGATION -> denyDelegatedCreate.set(true);
      case RESTRICTED_ALLOWLIST -> narrowAllowedLocations(services);
      case PERSISTED_OVERLAP -> addOverlappingEntity(services, staged.tableMetadata().location());
      case PAGINATED_OVERLAP -> addPaginatedOverlap(services, staged.tableMetadata().location());
      case DISABLED_REFRESH ->
          config.put(FeatureConfiguration.ENABLE_STAGED_CREDENTIAL_REFRESH.key(), "false");
      case UNIQUE_LOCATIONS_DISABLED ->
          config.put(FeatureConfiguration.DEFAULT_UNIQUE_TABLE_LOCATION_ENABLED.key(), "false");
      case OCCUPIED_VIEW -> addViewAtStagedTarget(services, identifier);
    }

    Class<? extends RuntimeException> expected =
        switch (change) {
          case DISABLED_REFRESH, UNIQUE_LOCATIONS_DISABLED -> UnsupportedOperationException.class;
          case OCCUPIED_VIEW -> AlreadyExistsException.class;
          default -> ForbiddenException.class;
        };
    clearInvocations(sts);
    for (boolean cached : List.of(true, false)) {
      if (!cached) {
        services.storageCredentialCache().invalidateAll();
      }
      try (var handler = adapter.newHandler(services.securityContext(), CATALOG)) {
        assertThatThrownBy(() ->
                handler.loadCredentials(
                    identifier,
                    Optional.empty(),
                    List.of(stagedToken(staged)),
                    adapter.stagedCredentialTokens))
            .as("Recheck %s with cached credentials: %s", change, cached)
            .isInstanceOf(expected);
      }
      verifyNoInteractions(sts);
    }
    if (change == EligibilityChange.PAGINATED_OVERLAP) {
      verify(services.metaStoreManager(), times(2))
          .listFullEntities(
              any(),
              argThat(path ->
                  path != null
                      && !path.isEmpty()
                      && path.getLast().getName().equals(SIBLING_NAMESPACE.level(0))),
              eq(PolarisEntityType.TABLE_LIKE),
              eq(PolarisEntitySubType.ANY_SUBTYPE),
              argThat(page -> page.value().isPresent()));
    }
  }

  private static PolarisAuthorizer resolvingAuthorizer() {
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
    OCCUPIED_VIEW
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

  private static StsClient mockSts() {
    return mockSts(() -> Instant.now().plusSeconds(1000));
  }

  private static StsClient mockSts(Supplier<Instant> expiration) {
    StsClient sts = mock(StsClient.class);
    when(sts.assumeRole(isA(AssumeRoleRequest.class)))
        .thenAnswer(invocation ->
            AssumeRoleResponse.builder()
                .credentials(
                    Credentials.builder()
                        .accessKeyId("key")
                        .secretAccessKey("secret")
                        .sessionToken(UUID.randomUUID().toString())
                        .expiration(expiration.get())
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

  private StagedCredentialConfiguration signingConfiguration(String id, Map<String, Path> otherKeys)
      throws Exception {
    var generator = KeyPairGenerator.getInstance("RSA");
    generator.initialize(2048);
    var pair = generator.generateKeyPair();
    Path privateKey = tempDir.resolve(id + ".pk8");
    Path publicKey = tempDir.resolve(id + ".pub");
    writePem(privateKey, "PRIVATE KEY", pair.getPrivate().getEncoded());
    writePem(publicKey, "PUBLIC KEY", pair.getPublic().getEncoded());
    var keys = new HashMap<>(otherKeys);
    keys.put(id, publicKey);
    var aes = KeyGenerator.getInstance("AES");
    aes.init(256);
    var encryptionKey = tempDir.resolve(id + ".aes");
    Files.write(encryptionKey, aes.generateKey().getEncoded());
    return configuration(id, privateKey, Map.copyOf(keys), encryptionKey);
  }

  private static StagedCredentialConfiguration configuration(
      String id, Path privateKey, Map<String, Path> publicKeys, Path encryptionKey) {
    StagedCredentialConfiguration config = mock(StagedCredentialConfiguration.class);
    when(config.activeKeyId()).thenReturn(Optional.of(id));
    when(config.privateKeyFile()).thenReturn(Optional.of(privateKey));
    when(config.publicKeyFiles()).thenReturn(publicKeys);
    when(config.activeEncryptionKeyId()).thenReturn(Optional.of(id));
    when(config.encryptionKeyFiles()).thenReturn(Map.of(id, encryptionKey));
    when(config.maxTokenLifetime()).thenReturn(Duration.ofHours(24));
    return config;
  }

  private static void writePem(Path file, String type, byte[] key) throws Exception {
    Files.writeString(
        file,
        "-----BEGIN "
            + type
            + "-----\n"
            + Base64.getMimeEncoder(64, new byte[] {'\n'}).encodeToString(key)
            + "\n-----END "
            + type
            + "-----\n");
  }
}
