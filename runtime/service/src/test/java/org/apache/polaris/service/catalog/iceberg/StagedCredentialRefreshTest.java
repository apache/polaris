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
import static org.apache.polaris.service.admin.PolarisAuthzTestBase.SCHEMA;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NoSuchTableException;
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
import org.apache.polaris.core.auth.PolarisAuthorizer;
import org.apache.polaris.core.config.FeatureConfiguration;
import org.apache.polaris.core.entity.PolarisEntity;
import org.apache.polaris.core.entity.table.GenericTableEntity;
import org.apache.polaris.core.persistence.resolver.ResolvedPathKey;
import org.apache.polaris.core.storage.CredentialVendingContext;
import org.apache.polaris.core.storage.PolarisStorageIntegration.StagedCredentialRequest;
import org.apache.polaris.core.storage.StorageAccessProperty;
import org.apache.polaris.service.TestServices;
import org.apache.polaris.service.catalog.AccessDelegationMode;
import org.apache.polaris.service.catalog.PolarisPassthroughResolutionView;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;
import software.amazon.awssdk.services.sts.model.AssumeRoleResponse;
import software.amazon.awssdk.services.sts.model.Credentials;
import software.amazon.awssdk.services.sts.model.Tag;

class StagedCredentialRefreshTest {
  private static final String CATALOG = "warehouse";
  private static final Namespace NAMESPACE = Namespace.of("db");
  private static final Map<String, Object> STAGED_REFRESH_CONFIG =
      Map.of(
          FeatureConfiguration.ENABLE_STAGED_CREDENTIAL_REFRESH.key(), "true",
          FeatureConfiguration.DEFAULT_UNIQUE_TABLE_LOCATION_ENABLED.key(), "true",
          FeatureConfiguration.ALLOW_CLIENT_SPECIFIED_TABLE_LOCATION.key(), "false",
          FeatureConfiguration.VALIDATE_VIEW_LOCATION_OVERLAP.key(), "false");

  @TempDir Path tempDir;

  @Test
  void testStagedRefreshLocationRestrictionsAreOptIn() throws Exception {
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

    clearInvocations(sts);
    try (var handler = adapter.newHandler(services.securityContext(), CATALOG)) {
      assertThatThrownBy(() ->
              handler.createTableStagedWithRefresh(
                  NAMESPACE, customProvider, delegation, "renewal-path", tokens))
          .isInstanceOf(BadRequestException.class)
          .hasMessageContaining("custom location provider");
    }
    try (var handler = adapter.newHandler(services.securityContext(), CATALOG)) {
      assertThatThrownBy(() ->
              handler.createTableStagedWithRefresh(
                  NAMESPACE, explicitLocation, delegation, "renewal-path", tokens))
          .isInstanceOf(BadRequestException.class)
          .hasMessageContaining("Polaris-assigned location");
    }
    verifyNoInteractions(sts);

    try (var handler = adapter.newHandler(services.securityContext(), CATALOG)) {
      var staged =
          handler.createTableStaged(NAMESPACE, explicitLocation, delegation, Optional.empty());
      assertThat(staged.tableMetadata().location()).isEqualTo(location);
      assertThat(staged.config())
          .containsKey(StorageAccessProperty.AWS_TOKEN.getPropertyName())
          .doesNotContainKey(
              StorageAccessProperty.AWS_REFRESH_CREDENTIALS_ENDPOINT.getPropertyName());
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
          handler.createTableStagedWithRefresh(
              namespace,
              request,
              EnumSet.of(AccessDelegationMode.VENDED_CREDENTIALS),
              "renewal-path",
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
    StsClient sts = mockSts();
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
          handler.createTableStagedWithRefresh(
              NAMESPACE, create, modes, "renewal-path", firstReplica);
    }
    String location = staged.tableMetadata().location();
    String token = stagedToken(staged);
    try (var handler = adapter.newHandler(services.securityContext(), CATALOG)) {
      var otherAttempt =
          handler.createTableStagedWithRefresh(
              NAMESPACE, create, modes, "renewal-path", firstReplica);
      assertThat(otherAttempt.tableMetadata().location()).isNotEqualTo(location);
    }
    assertThat(
            staged
                .config()
                .get(StorageAccessProperty.AWS_REFRESH_CREDENTIALS_ENDPOINT.getPropertyName()))
        .startsWith("renewal-path?polaris.staging.token=");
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
    try (var handler = adapter.newHandler(services.securityContext(), CATALOG)) {
      assertThatThrownBy(() ->
              handler.loadCredentials(
                  identifier, Optional.empty(), List.of(token, token), secondReplica))
          .isInstanceOf(BadRequestException.class);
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
                  .loadCredentials(
                      identifier, Optional.empty(), List.of("invalid-token"), secondReplica)
                  .credentials())
          .singleElement()
          .satisfies(credential -> assertThat(credential.prefix()).isEqualTo(location));
    }
  }

  @ParameterizedTest
  @EnumSource(EligibilityChange.class)
  void testCurrentEligibilityRecheckedBeforeVending(EligibilityChange change) throws Exception {
    AtomicBoolean denyDelegatedCreate = new AtomicBoolean();
    PolarisAuthorizer authorizer = mock(PolarisAuthorizer.class, CALLS_REAL_METHODS);
    doAnswer(
            invocation -> {
              invocation.<AuthorizationState>getArgument(0).resolve();
              return null;
            })
        .when(authorizer)
        .resolveAuthorizationInputs(any(), any(AuthorizationRequest.class));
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
    var services =
        TestServices.builder()
            .config(STAGED_REFRESH_CONFIG)
            .authorizer(authorizer)
            .stsClient(sts)
            .build();
    createCatalog(services);
    var adapter = services.catalogAdapter();
    adapter.stagedCredentialTokens =
        new StagedCredentialTokens(Clock.systemUTC(), signingConfiguration("a", Map.of()));
    LoadTableResponse staged;
    try (var handler = adapter.newHandler(services.securityContext(), CATALOG)) {
      staged =
          handler.createTableStagedWithRefresh(
              NAMESPACE,
              CreateTableRequest.builder()
                  .withName("table")
                  .withSchema(SCHEMA)
                  .stageCreate()
                  .build(),
              EnumSet.of(AccessDelegationMode.VENDED_CREDENTIALS),
              "renewal-path",
              adapter.stagedCredentialTokens);
    }

    switch (change) {
      case REVOKED_DELEGATION -> denyDelegatedCreate.set(true);
      case RESTRICTED_ALLOWLIST -> narrowAllowedLocations(services);
      case PERSISTED_OVERLAP -> addOverlappingEntity(services, staged.tableMetadata().location());
    }
    services.storageCredentialCache().invalidateAll();
    clearInvocations(sts);
    try (var handler = adapter.newHandler(services.securityContext(), CATALOG)) {
      assertThatThrownBy(() ->
              handler.loadCredentials(
                  TableIdentifier.of(NAMESPACE, "table"),
                  Optional.empty(),
                  List.of(stagedToken(staged)),
                  adapter.stagedCredentialTokens))
          .isInstanceOf(ForbiddenException.class);
    }
    verifyNoInteractions(sts);
  }

  private static String stagedToken(LoadTableResponse staged) {
    String url =
        staged
            .config()
            .get(StorageAccessProperty.AWS_REFRESH_CREDENTIALS_ENDPOINT.getPropertyName());
    return URI.create(url).getQuery().split("=", 2)[1];
  }

  private enum EligibilityChange {
    REVOKED_DELEGATION,
    RESTRICTED_ALLOWLIST,
    PERSISTED_OVERLAP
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
    var view =
        new PolarisPassthroughResolutionView(
            services.resolutionManifestFactory(), services.principal(), CATALOG);
    var path = view.getResolvedPath(ResolvedPathKey.ofNamespace(NAMESPACE));
    var metastore = services.metaStoreManager();
    var context = services.newCallContext();
    var other =
        new GenericTableEntity.Builder(TableIdentifier.of(NAMESPACE, "other"), "delta")
            .setId(metastore.generateNewEntityId(context).getId())
            .setCatalogId(path.getRawFullPath().getFirst().getId())
            .setParentId(path.getRawLeafEntity().getId())
            .setBaseLocation(location)
            .setCreateTimestamp(services.clock().millis())
            .build();
    assertThat(
            metastore
                .createEntityIfNotExists(
                    context, PolarisEntity.toCoreList(path.getRawFullPath()), other)
                .isSuccess())
        .isTrue();
  }

  private static StsClient mockSts() {
    StsClient sts = mock(StsClient.class);
    when(sts.assumeRole(isA(AssumeRoleRequest.class)))
        .thenAnswer(invocation ->
            AssumeRoleResponse.builder()
                .credentials(
                    Credentials.builder()
                        .accessKeyId("key")
                        .secretAccessKey("secret")
                        .sessionToken(UUID.randomUUID().toString())
                        .expiration(Instant.now().plusSeconds(1000))
                        .build())
                .build());
    return sts;
  }

  @Test
  void testSigningKeyPairValidatedOnStartup() throws Exception {
    var first = signingConfiguration("a", Map.of());
    var second = signingConfiguration("b", Map.of());
    var mismatched =
        configuration("a", second.privateKeyFile().orElseThrow(), first.publicKeyFiles());
    assertThatThrownBy(() -> new StagedCredentialTokens(Clock.systemUTC(), mismatched))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("signing key pair does not match");
  }

  @Test
  void testRotationPreservesOutstandingTokensAndRejectsExpiry() throws Exception {
    var first = signingConfiguration("a", Map.of());
    var second = signingConfiguration("b", first.publicKeyFiles());
    var old =
        new StagedCredentialTokens(
            Clock.systemUTC(),
            configuration("a", first.privateKeyFile().orElseThrow(), second.publicKeyFiles()));
    var current = new StagedCredentialTokens(Clock.systemUTC(), second);
    var target =
        new StagedCredentialTokens.Target("realm", 1, 2, "table", List.of("principal", "3"));
    var request = new StagedCredentialRequest(UUID.randomUUID(), target.actor(), old.deadline());
    String location = "s3://bucket/namespace/table";
    String oldToken = old.issue(target, location, request);
    assertThat(current.verify(oldToken, target).request()).isEqualTo(request);
    assertThat(old.verify(current.issue(target, location, request), target).location())
        .isEqualTo(location);
    var differentRealm =
        new StagedCredentialTokens.Target(
            "other-realm", target.catalog(), target.namespace(), target.table(), target.actor());
    var differentActor =
        new StagedCredentialTokens.Target(
            target.realm(),
            target.catalog(),
            target.namespace(),
            target.table(),
            List.of("principal", "4"));
    assertThatThrownBy(() -> current.verify(oldToken, differentRealm))
        .isInstanceOf(ForbiddenException.class);
    assertThatThrownBy(() -> current.verify(oldToken, differentActor))
        .isInstanceOf(ForbiddenException.class);
    assertThatThrownBy(() -> old.issue(target, location.repeat(1000), request))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("maximum length");

    var retired =
        new StagedCredentialTokens(
            Clock.systemUTC(),
            configuration(
                "b",
                second.privateKeyFile().orElseThrow(),
                Map.of("b", second.publicKeyFiles().get("b"))));
    assertThatThrownBy(() -> retired.verify(oldToken, target))
        .isInstanceOf(ForbiddenException.class);
    var expired =
        new StagedCredentialTokens(Clock.offset(Clock.systemUTC(), Duration.ofHours(25)), second);
    assertThatThrownBy(() -> expired.verify(oldToken, target))
        .isInstanceOf(ForbiddenException.class);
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
    return configuration(id, privateKey, Map.copyOf(keys));
  }

  private static StagedCredentialConfiguration configuration(
      String id, Path privateKey, Map<String, Path> publicKeys) {
    StagedCredentialConfiguration config = mock(StagedCredentialConfiguration.class);
    when(config.activeKeyId()).thenReturn(Optional.of(id));
    when(config.privateKeyFile()).thenReturn(Optional.of(privateKey));
    when(config.publicKeyFiles()).thenReturn(publicKeys);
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
