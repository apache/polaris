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
package org.apache.polaris.service.admin;

import static org.apache.polaris.core.entity.PolarisEntitySubType.ICEBERG_TABLE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.admin.model.AuthenticationParameters;
import org.apache.polaris.core.admin.model.AwsStorageConfigInfo;
import org.apache.polaris.core.admin.model.BearerAuthenticationParameters;
import org.apache.polaris.core.admin.model.Catalog;
import org.apache.polaris.core.admin.model.CatalogProperties;
import org.apache.polaris.core.admin.model.ConnectionConfigInfo;
import org.apache.polaris.core.admin.model.CreateCatalogRequest;
import org.apache.polaris.core.admin.model.ExternalCatalog;
import org.apache.polaris.core.admin.model.HadoopConnectionConfigInfo;
import org.apache.polaris.core.admin.model.IcebergRestConnectionConfigInfo;
import org.apache.polaris.core.admin.model.ImplicitAuthenticationParameters;
import org.apache.polaris.core.admin.model.OAuthClientCredentialsParameters;
import org.apache.polaris.core.admin.model.PolarisCatalog;
import org.apache.polaris.core.admin.model.SigV4AuthenticationParameters;
import org.apache.polaris.core.admin.model.StorageConfigInfo;
import org.apache.polaris.core.auth.AuthorizationDecision;
import org.apache.polaris.core.auth.AuthorizationRequest;
import org.apache.polaris.core.auth.PolarisAuthorizer;
import org.apache.polaris.core.auth.PolarisPrincipal;
import org.apache.polaris.core.auth.PolarisPrincipalAttributes;
import org.apache.polaris.core.catalog.PolarisCatalogHelpers;
import org.apache.polaris.core.collection.AttributeMap;
import org.apache.polaris.core.collection.ImmutableAttributeMap;
import org.apache.polaris.core.config.FeatureConfiguration;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.connection.AuthenticationParametersDpo;
import org.apache.polaris.core.connection.BearerAuthenticationParametersDpo;
import org.apache.polaris.core.connection.ConnectionConfigInfoDpo;
import org.apache.polaris.core.connection.OAuthClientCredentialsParametersDpo;
import org.apache.polaris.core.connection.SigV4AuthenticationParametersDpo;
import org.apache.polaris.core.connection.hadoop.HadoopConnectionConfigInfoDpo;
import org.apache.polaris.core.connection.iceberg.IcebergRestConnectionConfigInfoDpo;
import org.apache.polaris.core.context.CallContext;
import org.apache.polaris.core.entity.CatalogEntity;
import org.apache.polaris.core.entity.NamespaceEntity;
import org.apache.polaris.core.entity.PolarisBaseEntity;
import org.apache.polaris.core.entity.PolarisEntity;
import org.apache.polaris.core.entity.PolarisEntityConstants;
import org.apache.polaris.core.entity.PolarisEntitySubType;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.entity.PolarisPrincipalSecrets;
import org.apache.polaris.core.entity.PolarisPrivilege;
import org.apache.polaris.core.entity.PrincipalEntity;
import org.apache.polaris.core.entity.table.IcebergTableLikeEntity;
import org.apache.polaris.core.exceptions.CommitConflictException;
import org.apache.polaris.core.identity.provider.ServiceIdentityProvider;
import org.apache.polaris.core.persistence.PolarisMetaStoreManager;
import org.apache.polaris.core.persistence.PolarisResolvedPathWrapper;
import org.apache.polaris.core.persistence.ResolvedPolarisEntity;
import org.apache.polaris.core.persistence.dao.entity.BaseResult;
import org.apache.polaris.core.persistence.dao.entity.CreateCatalogResult;
import org.apache.polaris.core.persistence.dao.entity.DropEntityResult;
import org.apache.polaris.core.persistence.dao.entity.EntityResult;
import org.apache.polaris.core.persistence.dao.entity.GenerateEntityIdResult;
import org.apache.polaris.core.persistence.dao.entity.PrincipalSecretsResult;
import org.apache.polaris.core.persistence.dao.entity.PrivilegeResult;
import org.apache.polaris.core.persistence.resolver.PolarisResolutionManifest;
import org.apache.polaris.core.persistence.resolver.ResolutionManifestFactory;
import org.apache.polaris.core.persistence.resolver.ResolvedPathKey;
import org.apache.polaris.core.persistence.resolver.ResolverStatus;
import org.apache.polaris.core.secrets.SecretReference;
import org.apache.polaris.core.secrets.UserSecretsManager;
import org.apache.polaris.core.storage.aws.S3CredentialVendingMechanism;
import org.apache.polaris.service.config.ReservedProperties;
import org.apache.polaris.service.storage.S3CredentialVendingMechanisms;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;

public class PolarisAdminServiceTest {
  @Mock private CallContext callContext;
  @Mock private PolarisCallContext polarisCallContext;
  @Mock private ResolutionManifestFactory resolutionManifestFactory;
  @Mock private PolarisMetaStoreManager metaStoreManager;
  @Mock private UserSecretsManager userSecretsManager;
  @Mock private ServiceIdentityProvider identityProvider;
  @Mock private PolarisAuthorizer authorizer;
  @Mock private ReservedProperties reservedProperties;
  private PolarisPrincipal authenticatedPrincipal;
  @Mock private PolarisResolutionManifest resolutionManifest;
  @Mock private PolarisResolvedPathWrapper resolvedPathWrapper;
  @Mock private RealmConfig realmConfig;
  @Mock private S3CredentialVendingMechanism stsMechanism;

  private PolarisAdminService adminService;

  @BeforeEach
  void setUp() throws Exception {
    MockitoAnnotations.openMocks(this);
    when(callContext.getPolarisCallContext()).thenReturn(polarisCallContext);
    when(callContext.getRealmConfig()).thenReturn(realmConfig);
    when(realmConfig.getConfig(FeatureConfiguration.SUPPORTED_CATALOG_STORAGE_TYPES))
        .thenReturn(List.of("FILE", "S3", "GCS", "AZURE"));
    when(realmConfig.getConfig(FeatureConfiguration.SUPPORTED_CATALOG_CONNECTION_TYPES))
        .thenReturn(List.of("ICEBERG_REST", "HADOOP", "HIVE"));
    when(realmConfig.getConfig(
            FeatureConfiguration.SUPPORTED_EXTERNAL_CATALOG_AUTHENTICATION_TYPES))
        .thenReturn(List.of("OAUTH", "BEARER", "SIGV4", "IMPLICIT"));
    when(realmConfig.getConfig(
            FeatureConfiguration.ALLOW_SETTING_SUB_CATALOG_RBAC_FOR_FEDERATED_CATALOGS))
        .thenReturn(true);

    // Default feature configuration - enabled by default
    when(realmConfig.getConfig(FeatureConfiguration.ENABLE_SUB_CATALOG_RBAC_FOR_FEDERATED_CATALOGS))
        .thenReturn(true);
    when(realmConfig.getConfig(
            eq(FeatureConfiguration.ENABLE_SUB_CATALOG_RBAC_FOR_FEDERATED_CATALOGS),
            (CatalogEntity) Mockito.any()))
        .thenReturn(true);

    when(resolutionManifestFactory.createResolutionManifest(any(), any()))
        .thenReturn(resolutionManifest);
    ResolverStatus successStatus = createSuccessfulResolverStatus();
    when(resolutionManifest.resolveAll()).thenReturn(successStatus);
    when(resolutionManifest.getPrimaryResolverStatusOrThrow()).thenReturn(successStatus);
    when(resolutionManifest.getIsPassthroughFacade()).thenReturn(false);
    when(authorizer.authorize(any(), any(AuthorizationRequest.class)))
        .thenReturn(AuthorizationDecision.allow());

    authenticatedPrincipal = PolarisPrincipal.of("test", AttributeMap.EMPTY, Set.of());

    S3CredentialVendingMechanisms vendingMechanisms =
        new S3CredentialVendingMechanisms(Map.of("STS", stsMechanism));
    adminService =
        new PolarisAdminService(
            callContext,
            resolutionManifestFactory,
            metaStoreManager,
            userSecretsManager,
            identityProvider,
            authenticatedPrincipal,
            authorizer,
            reservedProperties,
            vendingMechanisms,
            new CatalogConfigValidators(List.of(new SigV4CatalogValidator(realmConfig))));
  }

  protected static void assertSuccess(BaseResult result) {
    Assertions.assertThat(result.isSuccess()).isTrue();
  }

  @Test
  void testCreateExternalCatalogWithoutUriIsRejected() {
    SecretReference secretReference =
        new SecretReference("urn:polaris-secret:test:oauth", Map.of());
    setupExternalCatalogCreate(secretReference);
    when(realmConfig.getConfig(FeatureConfiguration.SUPPORTED_CATALOG_CONNECTION_TYPES))
        .thenReturn(List.of("ICEBERG_REST"));
    ConnectionConfigInfo withoutUri =
        IcebergRestConnectionConfigInfo.builder(
                ConnectionConfigInfo.ConnectionTypeEnum.ICEBERG_REST)
            .setRemoteCatalogName("remote-catalog")
            .setAuthenticationParameters(
                OAuthClientCredentialsParameters.builder(
                        AuthenticationParameters.AuthenticationTypeEnum.OAUTH)
                    .setClientId("client-id")
                    .setClientSecret("client-secret")
                    .setScopes(List.of("PRINCIPAL_ROLE:ALL"))
                    .build())
            .build();
    Catalog catalog =
        ExternalCatalog.builder()
            .setType(Catalog.TypeEnum.EXTERNAL)
            .setName("external-catalog")
            .setProperties(CatalogProperties.builder("s3://bucket/path/to/data").build())
            .setStorageConfigInfo(createAwsStorageConfig())
            .setConnectionConfigInfo(withoutUri)
            .build();

    assertThatThrownBy(() -> adminService.createCatalog(new CreateCatalogRequest(catalog)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("uri is required for ICEBERG_REST connections");

    verify(metaStoreManager, never()).createCatalog(any(), any(), any());
    verify(userSecretsManager).deleteSecret(secretReference);
  }

  @Test
  void testCreateHadoopCatalogWithoutUri() {
    setupExternalCatalogCreate(null, AuthenticationParameters.AuthenticationTypeEnum.IMPLICIT);
    when(realmConfig.getConfig(FeatureConfiguration.SUPPORTED_CATALOG_CONNECTION_TYPES))
        .thenReturn(List.of("ICEBERG_REST", "HADOOP"));
    when(metaStoreManager.createCatalog(any(), any(), any()))
        .thenReturn(
            new CreateCatalogResult(createBaseCatalog("hadoop-catalog"), createBaseCatalogRole()));
    ConnectionConfigInfo withoutUri =
        HadoopConnectionConfigInfo.builder(ConnectionConfigInfo.ConnectionTypeEnum.HADOOP)
            .setWarehouse("s3://bucket/path/to/data")
            .setAuthenticationParameters(
                ImplicitAuthenticationParameters.builder(
                        AuthenticationParameters.AuthenticationTypeEnum.IMPLICIT)
                    .build())
            .build();
    Catalog catalog =
        ExternalCatalog.builder()
            .setType(Catalog.TypeEnum.EXTERNAL)
            .setName("hadoop-catalog")
            .setProperties(CatalogProperties.builder("s3://bucket/path/to/data").build())
            .setStorageConfigInfo(createAwsStorageConfig())
            .setConnectionConfigInfo(withoutUri)
            .build();

    adminService.createCatalog(new CreateCatalogRequest(catalog));

    ArgumentCaptor<CatalogEntity> entity = ArgumentCaptor.forClass(CatalogEntity.class);
    verify(metaStoreManager).createCatalog(any(), entity.capture(), any());
    ConnectionConfigInfoDpo connectionConfig = entity.getValue().getConnectionConfigInfoDpo();
    assertThat(connectionConfig).isInstanceOf(HadoopConnectionConfigInfoDpo.class);
    assertThat(connectionConfig.getUri()).isNull();
    assertThat(((HadoopConnectionConfigInfoDpo) connectionConfig).getWarehouse())
        .isEqualTo("s3://bucket/path/to/data");
  }

  @Test
  void testCreateCatalogCleansUpInlineSecretsWhenCatalogAlreadyExists() {
    SecretReference secretReference =
        new SecretReference("urn:polaris-secret:test:oauth", Map.of());
    setupExternalCatalogCreate(secretReference);
    when(metaStoreManager.createCatalog(any(), any(), any()))
        .thenReturn(new CreateCatalogResult(BaseResult.ReturnStatus.ENTITY_ALREADY_EXISTS, null));

    assertThatThrownBy(() ->
            adminService.createCatalog(new CreateCatalogRequest(createExternalOauthCatalog())))
        .isInstanceOf(AlreadyExistsException.class);

    verify(userSecretsManager).deleteSecret(secretReference);
  }

  @Test
  void testCreateCatalogCleansUpInlineBearerSecretWhenCatalogAlreadyExists() {
    SecretReference secretReference =
        new SecretReference("urn:polaris-secret:test:bearer", Map.of());
    setupExternalCatalogCreate(
        secretReference, AuthenticationParameters.AuthenticationTypeEnum.BEARER);
    when(metaStoreManager.createCatalog(any(), any(), any()))
        .thenReturn(new CreateCatalogResult(BaseResult.ReturnStatus.ENTITY_ALREADY_EXISTS, null));

    assertThatThrownBy(() ->
            adminService.createCatalog(new CreateCatalogRequest(createExternalBearerCatalog())))
        .isInstanceOf(AlreadyExistsException.class);

    verify(userSecretsManager).deleteSecret(secretReference);
  }

  @Test
  void testCreateCatalogCleanupFailureDoesNotHideOriginalFailure() {
    SecretReference secretReference =
        new SecretReference("urn:polaris-secret:test:oauth", Map.of());
    setupExternalCatalogCreate(secretReference);
    CreateCatalogResult resultWithError =
        new CreateCatalogResult(
            BaseResult.ReturnStatus.UNEXPECTED_ERROR_SIGNALED, "Unexpected Error Occurred");
    when(metaStoreManager.createCatalog(any(), any(), any())).thenReturn(resultWithError);
    doThrow(new RuntimeException("cleanup failed")).when(userSecretsManager).deleteSecret(any());

    assertThatThrownBy(() ->
            adminService.createCatalog(new CreateCatalogRequest(createExternalOauthCatalog())))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(
            String.format(
                "Cannot create Catalog %s: %s with extraInfo %s",
                "external-catalog",
                resultWithError.getReturnStatus(),
                resultWithError.getExtraInformation()));

    verify(userSecretsManager).deleteSecret(secretReference);
  }

  @Test
  void testCreateCatalogDoesNotCleanUpInlineSecretsOnSuccess() {
    SecretReference secretReference =
        new SecretReference("urn:polaris-secret:test:oauth", Map.of());
    setupExternalCatalogCreate(secretReference);
    when(metaStoreManager.createCatalog(any(), any(), any()))
        .thenReturn(
            new CreateCatalogResult(
                createBaseCatalog("external-catalog"), createBaseCatalogRole()));

    adminService.createCatalog(new CreateCatalogRequest(createExternalOauthCatalog()));

    verify(userSecretsManager, never()).deleteSecret(any());
  }

  @Test
  void testCreateCatalogWithSigV4StorageNameRequiresResolveByStorageName() {
    setupExternalCatalogCreate(null, AuthenticationParameters.AuthenticationTypeEnum.SIGV4);
    when(realmConfig.getConfig(FeatureConfiguration.RESOLVE_CREDENTIALS_BY_STORAGE_NAME))
        .thenReturn(false);

    assertThatThrownBy(() ->
            adminService.createCatalog(
                new CreateCatalogRequest(createExternalSigV4StorageNameCatalog())))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining(FeatureConfiguration.RESOLVE_CREDENTIALS_BY_STORAGE_NAME.key());
    verify(metaStoreManager, never()).createCatalog(any(), any(), any());
  }

  @Test
  void testCreateCatalogWithSigV4StorageNameStoresOnlyTheName() {
    setupExternalCatalogCreate(null, AuthenticationParameters.AuthenticationTypeEnum.SIGV4);
    when(realmConfig.getConfig(FeatureConfiguration.RESOLVE_CREDENTIALS_BY_STORAGE_NAME))
        .thenReturn(true);
    ArgumentCaptor<PolarisBaseEntity> captor = ArgumentCaptor.forClass(PolarisBaseEntity.class);
    when(metaStoreManager.createCatalog(any(), captor.capture(), any()))
        .thenReturn(
            new CreateCatalogResult(
                createBaseCatalog("external-catalog"), createBaseCatalogRole()));

    adminService.createCatalog(new CreateCatalogRequest(createExternalSigV4StorageNameCatalog()));

    SigV4AuthenticationParametersDpo authParams =
        (SigV4AuthenticationParametersDpo)
            CatalogEntity.of(captor.getValue())
                .getConnectionConfigInfoDpo()
                .getAuthenticationParameters();
    assertThat(authParams.getStorageName()).isEqualTo("sigv4-catalog");
    assertThat(authParams.getRoleArn()).isNull();
    verify(userSecretsManager, never()).writeSecret(any(), any());
  }

  private static CreateCatalogRequest secondMechanismCatalogRequest() {
    return mechanismCatalogRequest("SECOND_MECHANISM");
  }

  private static CreateCatalogRequest stsCatalogRequest() {
    return mechanismCatalogRequest("STS");
  }

  private static CreateCatalogRequest mechanismCatalogRequest(String mechanism) {
    AwsStorageConfigInfo storage =
        AwsStorageConfigInfo.builder(StorageConfigInfo.StorageTypeEnum.S3)
            .setCredentialVendingMechanism(mechanism)
            .setRoleArn("arn:aws:iam::123456789012:role/r")
            .setAllowedLocations(List.of("s3://bucket/base/"))
            .build();
    return new CreateCatalogRequest(
        PolarisCatalog.builder()
            .setType(Catalog.TypeEnum.INTERNAL)
            .setName("second")
            .setProperties(new CatalogProperties("s3://bucket/base/"))
            .setStorageConfigInfo(storage)
            .build());
  }

  /** A denied caller gets the 403 and the realm's allowlist is never consulted. */
  @Test
  void deniedCreateCatalogNeverConsultsTheAllowlist() {
    when(authorizer.authorize(any(), any(AuthorizationRequest.class)))
        .thenReturn(AuthorizationDecision.deny("denied"));
    assertThatThrownBy(() -> adminService.createCatalog(secondMechanismCatalogRequest()))
        .isInstanceOf(ForbiddenException.class)
        .hasMessage("denied");
    verify(realmConfig, never())
        .getConfig(FeatureConfiguration.SUPPORTED_S3_CREDENTIAL_VENDING_MECHANISMS);
    verify(metaStoreManager, never()).createCatalog(any(), any(), any());
  }

  /** The check still runs: an authorized caller with a disabled mechanism gets the 400. */
  @Test
  void authorizedCreateCatalogWithADisabledMechanismIsRefusedAfterAuthorization() {
    when(realmConfig.getConfig(FeatureConfiguration.SUPPORTED_S3_CREDENTIAL_VENDING_MECHANISMS))
        .thenReturn(List.of("STS"));
    assertThatThrownBy(() -> adminService.createCatalog(secondMechanismCatalogRequest()))
        .isInstanceOf(ValidationException.class)
        .hasMessage(
            "S3 credential vending mechanism SECOND_MECHANISM is not enabled in this realm");
    verify(authorizer).authorize(any(), any(AuthorizationRequest.class));
    verify(metaStoreManager, never()).createCatalog(any(), any(), any());
  }

  /** The registry this test's adminService holds carries only an STS mock. */
  @Test
  void authorizedCreateCatalogWithAnUninstalledMechanismIsRefusedAfterAuthorization() {
    when(realmConfig.getConfig(FeatureConfiguration.SUPPORTED_S3_CREDENTIAL_VENDING_MECHANISMS))
        .thenReturn(List.of("STS", "SECOND_MECHANISM"));
    assertThatThrownBy(() -> adminService.createCatalog(secondMechanismCatalogRequest()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "S3 credential vending mechanism SECOND_MECHANISM is not available in this server");
  }

  /**
   * A denied caller gets the 403 before the mechanism the registry does hold, STS, is ever
   * validated.
   */
  @Test
  void deniedCreateCatalogNeverValidatesTheMechanism() {
    when(authorizer.authorize(any(), any(AuthorizationRequest.class)))
        .thenReturn(AuthorizationDecision.deny("denied"));
    assertThatThrownBy(() -> adminService.createCatalog(stsCatalogRequest()))
        .isInstanceOf(ForbiddenException.class);
    verify(stsMechanism, never()).validate(any(), any());
  }

  @Test
  void testDeleteCatalogDeletesInlineOauthSecret() {
    SecretReference secretReference =
        new SecretReference("urn:polaris-secret:test:oauth", Map.of());
    setupExternalCatalogDelete(
        new OAuthClientCredentialsParametersDpo(null, "client-id", secretReference, null));

    adminService.deleteCatalog("external-catalog");

    verify(userSecretsManager).deleteSecret(secretReference);
  }

  @Test
  void testDeleteCatalogDeletesInlineBearerSecret() {
    SecretReference secretReference =
        new SecretReference("urn:polaris-secret:test:bearer", Map.of());
    setupExternalCatalogDelete(new BearerAuthenticationParametersDpo(secretReference));

    adminService.deleteCatalog("external-catalog");

    verify(userSecretsManager).deleteSecret(secretReference);
  }

  @Test
  void testDeleteCatalogSucceedsWhenSecretDeletionFails() {
    SecretReference secretReference =
        new SecretReference("urn:polaris-secret:test:oauth", Map.of());
    setupExternalCatalogDelete(
        new OAuthClientCredentialsParametersDpo(null, "client-id", secretReference, null));
    doThrow(new RuntimeException("cleanup failed")).when(userSecretsManager).deleteSecret(any());

    adminService.deleteCatalog("external-catalog");

    verify(userSecretsManager).deleteSecret(secretReference);
  }

  @Test
  void testDeleteCatalogKeepsSecretsWhenDropFails() {
    SecretReference secretReference =
        new SecretReference("urn:polaris-secret:test:oauth", Map.of());
    setupExternalCatalogDelete(
        new OAuthClientCredentialsParametersDpo(null, "client-id", secretReference, null));
    when(metaStoreManager.dropEntityIfExists(any(), any(), any(), any(), anyBoolean()))
        .thenReturn(
            new DropEntityResult(BaseResult.ReturnStatus.ENTITY_UNDROPPABLE, "not droppable"));

    assertThatThrownBy(() -> adminService.deleteCatalog("external-catalog"))
        .isInstanceOf(RuntimeException.class);

    verify(userSecretsManager, never()).deleteSecret(any());
  }

  @Test
  void testDeleteInternalCatalogDoesNotTouchSecrets() {
    CatalogEntity catalogEntity =
        new CatalogEntity.Builder().setName("internal-catalog").setId(200L).build();
    mockCatalogResolution(catalogEntity);
    when(metaStoreManager.dropEntityIfExists(any(), any(), any(), any(), anyBoolean()))
        .thenReturn(new DropEntityResult());

    adminService.deleteCatalog("internal-catalog");

    verify(userSecretsManager, never()).deleteSecret(any());
  }

  private void setupExternalCatalogDelete(AuthenticationParametersDpo authenticationParameters) {
    CatalogEntity catalogEntity =
        new CatalogEntity.Builder()
            .setName("external-catalog")
            .setId(200L)
            .setConnectionConfigInfoDpo(
                new IcebergRestConnectionConfigInfoDpo(
                    "https://example.com/polaris/api/catalog",
                    authenticationParameters,
                    null,
                    "remote-catalog",
                    null))
            .build();
    mockCatalogResolution(catalogEntity);
  }

  private void mockCatalogResolution(CatalogEntity catalogEntity) {
    PolarisResolvedPathWrapper wrapper = mock(PolarisResolvedPathWrapper.class);
    when(wrapper.getRawLeafEntity()).thenReturn(catalogEntity);
    ResolvedPolarisEntity resolvedLeaf = mock(ResolvedPolarisEntity.class);
    when(resolvedLeaf.getEntity()).thenReturn(catalogEntity);
    when(wrapper.getResolvedLeafEntity()).thenReturn(resolvedLeaf);
    when(resolutionManifest.getResolvedTopLevelEntity(
            eq(catalogEntity.getName()), eq(PolarisEntityType.CATALOG)))
        .thenReturn(wrapper);
    when(resolutionManifest.getResolvedCatalogEntity()).thenReturn(catalogEntity);
    when(realmConfig.getConfig(FeatureConfiguration.CLEANUP_ON_CATALOG_DROP)).thenReturn(false);
    when(metaStoreManager.dropEntityIfExists(any(), any(), any(), any(), anyBoolean()))
        .thenReturn(new DropEntityResult());
  }

  @Test
  void testGrantPrivilegeOnNamespaceToRole() throws Exception {
    String catalogName = "test-catalog";
    String catalogRoleName = "test-role";
    Namespace namespace = Namespace.of("existing-ns");
    PolarisPrivilege privilege = PolarisPrivilege.NAMESPACE_FULL_METADATA;

    setupSuccessfulNamespaceResolution(catalogName, catalogRoleName, namespace);

    PrivilegeResult successResult = mock(PrivilegeResult.class);
    when(successResult.isSuccess()).thenReturn(true);
    when(metaStoreManager.grantPrivilegeOnSecurableToRole(any(), any(), any(), any(), any()))
        .thenReturn(successResult);

    PrivilegeResult result =
        adminService.grantPrivilegeOnNamespaceToRole(
            catalogName, catalogRoleName, namespace, privilege);

    assertSuccess(result);
  }

  @Test
  void testGrantPrivilegeOnNamespaceToRole_ThrowsNamespaceNotFoundException() {
    String catalogName = "test-catalog";
    String catalogRoleName = "test-role";
    Namespace namespace = Namespace.of("non-existent-ns");
    PolarisPrivilege privilege = PolarisPrivilege.NAMESPACE_FULL_METADATA;

    when(resolutionManifestFactory.createResolutionManifest(any(), eq(catalogName)))
        .thenReturn(resolutionManifest);
    ResolverStatus successStatus = createSuccessfulResolverStatus();
    when(resolutionManifest.resolveAll()).thenReturn(successStatus);
    when(resolutionManifest.getPrimaryResolverStatusOrThrow()).thenReturn(successStatus);

    PolarisEntity catalogEntity = createEntity(catalogName, PolarisEntityType.CATALOG);
    when(resolutionManifest.getResolvedCatalogEntity()).thenReturn(CatalogEntity.of(catalogEntity));

    PolarisResolvedPathWrapper catalogRoleWrapper = mock(PolarisResolvedPathWrapper.class);
    PolarisEntity catalogRoleEntity =
        createEntity(catalogRoleName, PolarisEntityType.CATALOG_ROLE, 2L);
    when(catalogRoleWrapper.getRawLeafEntity()).thenReturn(catalogRoleEntity);
    when(resolutionManifest.getResolvedPath(
            eq(ResolvedPathKey.of(List.of(catalogRoleName), PolarisEntityType.CATALOG_ROLE))))
        .thenReturn(catalogRoleWrapper);

    when(resolutionManifest.getResolvedPath(
            eq(ResolvedPathKey.of(List.of(namespace.levels()), PolarisEntityType.NAMESPACE))))
        .thenReturn(null);

    assertThatThrownBy(() ->
            adminService.grantPrivilegeOnNamespaceToRole(
                catalogName, catalogRoleName, namespace, privilege))
        .isInstanceOf(NotFoundException.class)
        .hasMessageContaining("Namespace " + namespace + " not found");
  }

  @Test
  void testGrantPrivilegeOnNamespaceToRole_IncompleteNamespaceThrowsNamespaceNotFoundException()
      throws Exception {
    String catalogName = "test-catalog";
    String catalogRoleName = "test-role";
    Namespace namespace = Namespace.of("complete-ns", "incomplete-ns");
    PolarisPrivilege privilege = PolarisPrivilege.NAMESPACE_FULL_METADATA;

    when(resolutionManifestFactory.createResolutionManifest(any(), eq(catalogName)))
        .thenReturn(resolutionManifest);
    ResolverStatus successStatus = createSuccessfulResolverStatus();
    when(resolutionManifest.resolveAll()).thenReturn(successStatus);
    when(resolutionManifest.getPrimaryResolverStatusOrThrow()).thenReturn(successStatus);

    PolarisEntity catalogEntity = createEntity(catalogName, PolarisEntityType.CATALOG, 1L);
    when(resolutionManifest.getResolvedCatalogEntity()).thenReturn(CatalogEntity.of(catalogEntity));

    PolarisResolvedPathWrapper catalogRoleWrapper = mock(PolarisResolvedPathWrapper.class);
    PolarisEntity catalogRoleEntity =
        createEntity(catalogRoleName, PolarisEntityType.CATALOG_ROLE, 2L);
    when(catalogRoleWrapper.getRawLeafEntity()).thenReturn(catalogRoleEntity);
    when(resolutionManifest.getResolvedPath(
            eq(ResolvedPathKey.of(List.of(catalogRoleName), PolarisEntityType.CATALOG_ROLE))))
        .thenReturn(catalogRoleWrapper);

    when(resolutionManifest.getResolvedPath(
            eq(ResolvedPathKey.of(List.of(namespace.levels()), PolarisEntityType.NAMESPACE))))
        .thenReturn(resolvedPathWrapper);
    when(resolvedPathWrapper.getRawFullPath())
        .thenReturn(
            List.of(
                createEntity("test-catalog", PolarisEntityType.CATALOG),
                createNamespaceEntity(Namespace.of("complete-ns"), 3L, 1L)));
    when(resolvedPathWrapper.isFullyResolvedNamespace(eq(catalogName), eq(namespace)))
        .thenReturn(false);

    assertThatThrownBy(() ->
            adminService.grantPrivilegeOnNamespaceToRole(
                catalogName, catalogRoleName, namespace, privilege))
        .isInstanceOf(NotFoundException.class)
        .hasMessageContaining("Namespace " + namespace + " not found");
  }

  @Test
  void testRevokePrivilegeOnNamespaceFromRole() throws Exception {
    String catalogName = "test-catalog";
    String catalogRoleName = "test-role";
    Namespace namespace = Namespace.of("existing-ns");
    PolarisPrivilege privilege = PolarisPrivilege.NAMESPACE_FULL_METADATA;

    setupSuccessfulNamespaceResolution(catalogName, catalogRoleName, namespace);

    PrivilegeResult successResult = mock(PrivilegeResult.class);
    when(successResult.isSuccess()).thenReturn(true);
    when(metaStoreManager.revokePrivilegeOnSecurableFromRole(any(), any(), any(), any(), any()))
        .thenReturn(successResult);

    PrivilegeResult result =
        adminService.revokePrivilegeOnNamespaceFromRole(
            catalogName, catalogRoleName, namespace, privilege);

    assertSuccess(result);
  }

  @Test
  void testRevokePrivilegeOnNamespaceFromRole_ThrowsNamespaceNotFoundException() {
    String catalogName = "test-catalog";
    String catalogRoleName = "test-role";
    Namespace namespace = Namespace.of("non-existent-ns");
    PolarisPrivilege privilege = PolarisPrivilege.NAMESPACE_FULL_METADATA;

    when(resolutionManifestFactory.createResolutionManifest(any(), eq(catalogName)))
        .thenReturn(resolutionManifest);
    ResolverStatus successStatus = createSuccessfulResolverStatus();
    when(resolutionManifest.resolveAll()).thenReturn(successStatus);
    when(resolutionManifest.getPrimaryResolverStatusOrThrow()).thenReturn(successStatus);

    PolarisResolvedPathWrapper catalogRoleWrapper = mock(PolarisResolvedPathWrapper.class);
    PolarisEntity catalogRoleEntity =
        createEntity(catalogRoleName, PolarisEntityType.CATALOG_ROLE, 2L);
    when(catalogRoleWrapper.getRawLeafEntity()).thenReturn(catalogRoleEntity);
    when(resolutionManifest.getResolvedPath(
            eq(ResolvedPathKey.of(List.of(catalogRoleName), PolarisEntityType.CATALOG_ROLE))))
        .thenReturn(catalogRoleWrapper);

    when(resolutionManifest.getResolvedPath(
            eq(ResolvedPathKey.of(List.of(namespace.levels()), PolarisEntityType.NAMESPACE))))
        .thenReturn(null);

    assertThatThrownBy(() ->
            adminService.revokePrivilegeOnNamespaceFromRole(
                catalogName, catalogRoleName, namespace, privilege))
        .isInstanceOf(NotFoundException.class)
        .hasMessageContaining("Namespace " + namespace + " not found");
  }

  @Test
  void testRevokePrivilegeOnNamespaceFromRole_IncompletelNamespaceThrowsNamespaceNotFoundException()
      throws Exception {
    String catalogName = "test-catalog";
    String catalogRoleName = "test-role";
    Namespace namespace = Namespace.of("incomplete-ns");
    PolarisPrivilege privilege = PolarisPrivilege.NAMESPACE_FULL_METADATA;

    when(resolutionManifestFactory.createResolutionManifest(any(), eq(catalogName)))
        .thenReturn(resolutionManifest);
    ResolverStatus successStatus = createSuccessfulResolverStatus();
    when(resolutionManifest.resolveAll()).thenReturn(successStatus);
    when(resolutionManifest.getPrimaryResolverStatusOrThrow()).thenReturn(successStatus);

    PolarisResolvedPathWrapper catalogRoleWrapper = mock(PolarisResolvedPathWrapper.class);
    PolarisEntity catalogRoleEntity =
        createEntity(catalogRoleName, PolarisEntityType.CATALOG_ROLE, 2L);
    when(catalogRoleWrapper.getRawLeafEntity()).thenReturn(catalogRoleEntity);
    when(resolutionManifest.getResolvedPath(
            eq(ResolvedPathKey.of(List.of(catalogRoleName), PolarisEntityType.CATALOG_ROLE))))
        .thenReturn(catalogRoleWrapper);

    when(resolutionManifest.getResolvedPath(
            eq(ResolvedPathKey.of(List.of(namespace.levels()), PolarisEntityType.NAMESPACE))))
        .thenReturn(resolvedPathWrapper);
    when(resolvedPathWrapper.getRawFullPath())
        .thenReturn(List.of(createEntity("wrong-catalog", PolarisEntityType.CATALOG)));
    when(resolvedPathWrapper.isFullyResolvedNamespace(eq(catalogName), eq(namespace)))
        .thenReturn(false);

    assertThatThrownBy(() ->
            adminService.revokePrivilegeOnNamespaceFromRole(
                catalogName, catalogRoleName, namespace, privilege))
        .isInstanceOf(NotFoundException.class)
        .hasMessageContaining("Namespace " + namespace + " not found");
  }

  @Test
  void testGrantPrivilegeOnNamespaceToRole_PassthroughFacade() throws Exception {
    String catalogName = "test-catalog";
    String catalogRoleName = "test-role";
    Namespace namespace = Namespace.of("org-ns", "team-ns", "project-ns");
    PolarisPrivilege privilege = PolarisPrivilege.NAMESPACE_FULL_METADATA;

    PolarisEntity catalogEntity = createEntity(catalogName, PolarisEntityType.CATALOG);
    when(resolutionManifest.getResolvedCatalogEntity()).thenReturn(CatalogEntity.of(catalogEntity));

    PolarisResolvedPathWrapper catalogRoleWrapper = mock(PolarisResolvedPathWrapper.class);
    PolarisEntity catalogRoleEntity =
        createEntity(catalogRoleName, PolarisEntityType.CATALOG_ROLE, 2L);
    when(catalogRoleWrapper.getRawLeafEntity()).thenReturn(catalogRoleEntity);
    when(resolutionManifest.getResolvedPath(
            eq(ResolvedPathKey.of(List.of(catalogRoleName), PolarisEntityType.CATALOG_ROLE))))
        .thenReturn(catalogRoleWrapper);

    PolarisEntity orgNsEntity = createNamespaceEntity(Namespace.of("org-ns"), 3L, 1L);
    when(resolutionManifest.getResolvedPath(
            eq(ResolvedPathKey.of(List.of(namespace.levels()), PolarisEntityType.NAMESPACE))))
        .thenReturn(resolvedPathWrapper);
    when(resolvedPathWrapper.getRawFullPath()).thenReturn(List.of(catalogEntity, orgNsEntity));
    when(resolvedPathWrapper.getRawLeafEntity()).thenReturn(orgNsEntity);

    // Mock creation of team-ns.
    GenerateEntityIdResult idResult = mock(GenerateEntityIdResult.class);
    when(idResult.getId()).thenReturn(4L);
    when(metaStoreManager.generateNewEntityId(any())).thenReturn(idResult);
    EntityResult teamNsCreateResult = mock(EntityResult.class);
    EntityResult projectNsCreateResult = mock(EntityResult.class);
    when(teamNsCreateResult.isSuccess()).thenReturn(true);
    when(projectNsCreateResult.isSuccess()).thenReturn(true);

    PolarisEntity teamNsEntity = createNamespaceEntity(Namespace.of("org-ns", "team-ns"), 4L, 3L);
    when(teamNsCreateResult.getEntity()).thenReturn(teamNsEntity);

    // Mock creation of project-ns.
    when(idResult.getId()).thenReturn(5L);
    when(metaStoreManager.generateNewEntityId(any())).thenReturn(idResult);
    PolarisEntity projectNsEntity =
        createNamespaceEntity(Namespace.of("org-ns", "team-ns", "project-ns"), 5L, 4L);
    when(projectNsCreateResult.getEntity()).thenReturn(projectNsEntity);

    when(metaStoreManager.createEntityIfNotExists(any(), any(), any()))
        .thenReturn(teamNsCreateResult, projectNsCreateResult);

    // Mock successful synthetic namespace resolution.
    PolarisResolvedPathWrapper syntheticPathWrapper = mock(PolarisResolvedPathWrapper.class);
    when(resolutionManifest.getResolvedPath(
            eq(ResolvedPathKey.of(List.of(namespace.levels()), PolarisEntityType.NAMESPACE))))
        .thenReturn(syntheticPathWrapper);
    when(syntheticPathWrapper.isFullyResolvedNamespace(eq(catalogName), eq(namespace)))
        .thenReturn(true);

    PrivilegeResult successResult = mock(PrivilegeResult.class);
    when(successResult.isSuccess()).thenReturn(true);
    when(metaStoreManager.grantPrivilegeOnSecurableToRole(any(), any(), any(), any(), any()))
        .thenReturn(successResult);

    PrivilegeResult result =
        adminService.grantPrivilegeOnNamespaceToRole(
            catalogName, catalogRoleName, namespace, privilege);
    assertThat(result.isSuccess()).isTrue();
  }

  @Test
  void testGrantPrivilegeOnNamespaceToRole_PassthroughFacade_FeatureDisabled() throws Exception {
    String catalogName = "test-catalog";
    String catalogRoleName = "test-role";
    Namespace namespace = Namespace.of("org-ns", "team-ns", "project-ns");
    PolarisPrivilege privilege = PolarisPrivilege.NAMESPACE_FULL_METADATA;

    // Disable the feature configuration
    when(realmConfig.getConfig(FeatureConfiguration.ENABLE_SUB_CATALOG_RBAC_FOR_FEDERATED_CATALOGS))
        .thenReturn(false);
    when(realmConfig.getConfig(
            eq(FeatureConfiguration.ENABLE_SUB_CATALOG_RBAC_FOR_FEDERATED_CATALOGS),
            (CatalogEntity) Mockito.any()))
        .thenReturn(false);

    PolarisEntity catalogEntity = createEntity(catalogName, PolarisEntityType.CATALOG);
    when(resolutionManifest.getResolvedCatalogEntity()).thenReturn(CatalogEntity.of(catalogEntity));

    PolarisResolvedPathWrapper catalogRoleWrapper = mock(PolarisResolvedPathWrapper.class);
    PolarisEntity catalogRoleEntity =
        createEntity(catalogRoleName, PolarisEntityType.CATALOG_ROLE, 2L);
    when(catalogRoleWrapper.getRawLeafEntity()).thenReturn(catalogRoleEntity);
    when(resolutionManifest.getResolvedPath(
            eq(ResolvedPathKey.of(List.of(catalogRoleName), PolarisEntityType.CATALOG_ROLE))))
        .thenReturn(catalogRoleWrapper);

    // Create a mock resolved path that returns null initially and is not fully resolved
    PolarisResolvedPathWrapper unresolvedWrapper = mock(PolarisResolvedPathWrapper.class);
    when(unresolvedWrapper.isFullyResolvedNamespace(eq(catalogName), eq(namespace)))
        .thenReturn(false);
    when(resolutionManifest.getResolvedPath(
            eq(ResolvedPathKey.of(List.of(namespace.levels()), PolarisEntityType.NAMESPACE))))
        .thenReturn(unresolvedWrapper);

    // Should throw NotFoundException because feature is disabled and it's passthrough facade
    assertThatThrownBy(() ->
            adminService.grantPrivilegeOnNamespaceToRole(
                catalogName, catalogRoleName, namespace, privilege))
        .isInstanceOf(NotFoundException.class)
        .hasMessageContaining("Namespace " + namespace + " not found");
  }

  @Test
  void testGrantPrivilegeOnNamespaceToRole_SyntheticEntityCreationFails() throws Exception {
    String catalogName = "test-catalog";
    String catalogRoleName = "test-role";
    Namespace namespace = Namespace.of("org-ns", "team-ns", "project-ns");
    PolarisPrivilege privilege = PolarisPrivilege.NAMESPACE_FULL_METADATA;

    PolarisEntity catalogEntity = createEntity(catalogName, PolarisEntityType.CATALOG);
    PolarisResolvedPathWrapper catalogWrapper = mock(PolarisResolvedPathWrapper.class);
    when(catalogWrapper.getRawLeafEntity()).thenReturn(catalogEntity);
    when(resolutionManifest.getResolvedReferenceCatalogEntity()).thenReturn(catalogWrapper);
    when(resolutionManifest.getResolvedCatalogEntity()).thenCallRealMethod();
    when(resolutionManifest.getIsPassthroughFacade()).thenReturn(true);

    PolarisResolvedPathWrapper catalogRoleWrapper = mock(PolarisResolvedPathWrapper.class);
    PolarisEntity catalogRoleEntity =
        createEntity(catalogRoleName, PolarisEntityType.CATALOG_ROLE, 2L);
    when(catalogRoleWrapper.getRawLeafEntity()).thenReturn(catalogRoleEntity);
    when(resolutionManifest.getResolvedPath(
            eq(ResolvedPathKey.of(List.of(catalogRoleName), PolarisEntityType.CATALOG_ROLE))))
        .thenReturn(catalogRoleWrapper);

    PolarisEntity orgNsEntity = createNamespaceEntity(Namespace.of("org-ns"), 3L, 1L);
    when(resolutionManifest.getResolvedPath(
            eq(ResolvedPathKey.of(List.of(namespace.levels()), PolarisEntityType.NAMESPACE))))
        .thenReturn(resolvedPathWrapper);
    when(resolvedPathWrapper.getRawFullPath()).thenReturn(List.of(catalogEntity, orgNsEntity));
    when(resolvedPathWrapper.getRawLeafEntity()).thenReturn(orgNsEntity);

    // Mock generateNewEntityId for team-ns
    GenerateEntityIdResult idResult = mock(GenerateEntityIdResult.class);
    when(idResult.getId()).thenReturn(4L);
    when(metaStoreManager.generateNewEntityId(any())).thenReturn(idResult);

    // Mock createEntityIfNotExists to fail
    EntityResult failedResult = mock(EntityResult.class);
    when(failedResult.isSuccess()).thenReturn(false);
    when(metaStoreManager.createEntityIfNotExists(any(), any(), any())).thenReturn(failedResult);

    // Mock getResolvedPath to return null for partial namespace
    PolarisResolvedPathWrapper partialPathWrapper = mock(PolarisResolvedPathWrapper.class);
    when(partialPathWrapper.getRawLeafEntity()).thenReturn(orgNsEntity);
    when(resolutionManifest.getResolvedPath(
            eq(ResolvedPathKey.of(List.of("org-ns", "team-ns"), PolarisEntityType.NAMESPACE))))
        .thenReturn(partialPathWrapper);

    assertThatThrownBy(() ->
            adminService.grantPrivilegeOnNamespaceToRole(
                catalogName, catalogRoleName, namespace, privilege))
        .isInstanceOf(RuntimeException.class)
        .hasMessage(
            "Failed to create or find namespace entity 'team-ns' in federated catalog 'test-catalog'");
  }

  @Test
  void testGrantPrivilegeOnTableLikeToRole_PassthroughFacade() throws Exception {
    String catalogName = "test-catalog";
    String catalogRoleName = "test-role";
    Namespace namespace = Namespace.of("org-ns", "team-ns", "project-ns");
    TableIdentifier identifier = TableIdentifier.of(namespace, "test-table");
    PolarisPrivilege privilege = PolarisPrivilege.TABLE_WRITE_DATA;

    PolarisEntity catalogEntity = createEntity(catalogName, PolarisEntityType.CATALOG);
    when(resolutionManifest.getResolvedCatalogEntity()).thenReturn(CatalogEntity.of(catalogEntity));
    when(resolutionManifest.getIsPassthroughFacade()).thenReturn(true);

    PolarisResolvedPathWrapper catalogRoleWrapper = mock(PolarisResolvedPathWrapper.class);
    PolarisEntity catalogRoleEntity = createEntity(catalogRoleName, PolarisEntityType.CATALOG_ROLE);
    when(catalogRoleWrapper.getRawLeafEntity()).thenReturn(catalogRoleEntity);
    when(resolutionManifest.getResolvedPath(
            eq(ResolvedPathKey.of(List.of(catalogRoleName), PolarisEntityType.CATALOG_ROLE))))
        .thenReturn(catalogRoleWrapper);

    PolarisEntity orgNsEntity = createNamespaceEntity(Namespace.of("org-ns"), 3L, 1L);
    PolarisEntity teamNsEntity = createNamespaceEntity(Namespace.of("org-ns", "team-ns"), 4L, 3L);

    PolarisResolvedPathWrapper existingPathWrapper = mock(PolarisResolvedPathWrapper.class);
    when(existingPathWrapper.getRawFullPath())
        .thenReturn(List.of(catalogEntity, orgNsEntity, teamNsEntity));
    when(existingPathWrapper.getRawLeafEntity()).thenReturn(teamNsEntity);
    when(resolutionManifest.getResolvedPath(
            eq(
                ResolvedPathKey.of(
                    PolarisCatalogHelpers.tableIdentifierToList(identifier),
                    PolarisEntityType.TABLE_LIKE)),
            eq(PolarisEntitySubType.ANY_SUBTYPE)))
        .thenReturn(existingPathWrapper);
    when(existingPathWrapper.getRawLeafEntity()).thenReturn(teamNsEntity);

    GenerateEntityIdResult idResult = mock(GenerateEntityIdResult.class);
    when(idResult.getId()).thenReturn(5L);
    when(metaStoreManager.generateNewEntityId(any())).thenReturn(idResult);
    PolarisEntity projectNsEntity =
        createNamespaceEntity(Namespace.of("org-ns", "team-ns", "project-ns"), 5L, 4L);
    EntityResult projectNsCreateResult = mock(EntityResult.class);
    when(projectNsCreateResult.isSuccess()).thenReturn(true);
    when(projectNsCreateResult.getEntity()).thenReturn(projectNsEntity);
    when(metaStoreManager.createEntityIfNotExists(any(), any(), any()))
        .thenReturn(projectNsCreateResult);

    PolarisResolvedPathWrapper syntheticPathWrapper = mock(PolarisResolvedPathWrapper.class);
    when(syntheticPathWrapper.getRawFullPath())
        .thenReturn(List.of(catalogEntity, orgNsEntity, teamNsEntity, projectNsEntity));
    when(resolutionManifest.getResolvedPath(
            eq(ResolvedPathKey.of(List.of(namespace.levels()), PolarisEntityType.NAMESPACE))))
        .thenReturn(syntheticPathWrapper);
    when(syntheticPathWrapper.isFullyResolvedNamespace(eq(catalogName), eq(namespace)))
        .thenReturn(true);
    when(syntheticPathWrapper.getRawLeafEntity()).thenReturn(projectNsEntity);

    when(idResult.getId()).thenReturn(6L);
    when(metaStoreManager.generateNewEntityId(any())).thenReturn(idResult);
    PolarisEntity tableEntity = createTableEntity(identifier, ICEBERG_TABLE, 6L, 5L);
    EntityResult tableCreateResult = mock(EntityResult.class);
    when(tableCreateResult.isSuccess()).thenReturn(true);
    when(tableCreateResult.getEntity()).thenReturn(tableEntity);
    when(metaStoreManager.createEntityIfNotExists(any(), any(), any()))
        .thenReturn(tableCreateResult);

    PolarisResolvedPathWrapper tablePathWrapper = mock(PolarisResolvedPathWrapper.class);
    when(tablePathWrapper.getRawLeafEntity()).thenReturn(tableEntity);
    when(resolutionManifest.getResolvedPath(
            eq(
                ResolvedPathKey.of(
                    PolarisCatalogHelpers.tableIdentifierToList(identifier),
                    PolarisEntityType.TABLE_LIKE)),
            eq(PolarisEntitySubType.ANY_SUBTYPE)))
        .thenReturn(tablePathWrapper);

    PrivilegeResult successResult = mock(PrivilegeResult.class);
    when(successResult.isSuccess()).thenReturn(true);
    when(metaStoreManager.grantPrivilegeOnSecurableToRole(any(), any(), any(), any(), any()))
        .thenReturn(successResult);

    PrivilegeResult result =
        adminService.grantPrivilegeOnTableToRole(
            catalogName, catalogRoleName, identifier, privilege);
    assertThat(result.isSuccess()).isTrue();
  }

  @Test
  void testGrantPrivilegeOnViewLikeToRole_PassthroughFacade() throws Exception {
    String catalogName = "test-catalog";
    String catalogRoleName = "test-role";
    Namespace namespace = Namespace.of("ns1");
    TableIdentifier identifier = TableIdentifier.of(namespace, "test-view");
    PolarisPrivilege privilege = PolarisPrivilege.VIEW_WRITE_PROPERTIES;

    PolarisEntity catalogEntity = createEntity(catalogName, PolarisEntityType.CATALOG);
    when(resolutionManifest.getResolvedCatalogEntity()).thenReturn(CatalogEntity.of(catalogEntity));
    when(resolutionManifest.getIsPassthroughFacade()).thenReturn(true);

    PolarisResolvedPathWrapper catalogRoleWrapper = mock(PolarisResolvedPathWrapper.class);
    PolarisEntity catalogRoleEntity = createEntity(catalogRoleName, PolarisEntityType.CATALOG_ROLE);
    when(catalogRoleWrapper.getRawLeafEntity()).thenReturn(catalogRoleEntity);
    when(resolutionManifest.getResolvedPath(
            eq(ResolvedPathKey.of(List.of(catalogRoleName), PolarisEntityType.CATALOG_ROLE))))
        .thenReturn(catalogRoleWrapper);

    PolarisEntity nsEntity = createNamespaceEntity(namespace, 2L, 1L);

    // The view is not yet resolved as a table-like entity, so the pre-existing path stops at the
    // namespace (leaf subtype is not ICEBERG_VIEW). This forces the synthetic-creation branch.
    PolarisResolvedPathWrapper existingPathWrapper = mock(PolarisResolvedPathWrapper.class);
    when(existingPathWrapper.getRawFullPath()).thenReturn(List.of(catalogEntity, nsEntity));
    when(existingPathWrapper.getRawLeafEntity()).thenReturn(nsEntity);
    when(resolutionManifest.getResolvedPath(
            eq(ResolvedPathKey.ofTableLike(identifier)), eq(PolarisEntitySubType.ANY_SUBTYPE)))
        .thenReturn(existingPathWrapper);

    // The single-level namespace already exists, so no synthetic namespace is created.
    PolarisResolvedPathWrapper nsWrapper = mock(PolarisResolvedPathWrapper.class);
    when(nsWrapper.getRawFullPath()).thenReturn(List.of(catalogEntity, nsEntity));
    when(nsWrapper.getRawLeafEntity()).thenReturn(nsEntity);
    when(nsWrapper.isFullyResolvedNamespace(eq(catalogName), eq(namespace))).thenReturn(true);
    when(resolutionManifest.getPassthroughResolvedPath(eq(ResolvedPathKey.ofNamespace(namespace))))
        .thenReturn(nsWrapper);

    GenerateEntityIdResult idResult = mock(GenerateEntityIdResult.class);
    when(idResult.getId()).thenReturn(6L);
    when(metaStoreManager.generateNewEntityId(any())).thenReturn(idResult);
    EntityResult createResult = mock(EntityResult.class);
    when(createResult.isSuccess()).thenReturn(true);
    when(metaStoreManager.createEntityIfNotExists(any(), any(), any())).thenReturn(createResult);

    // After creation, the synthetic leaf re-resolves as an ICEBERG_VIEW (via selectEntitySubType).
    PolarisEntity viewEntity =
        createTableEntity(identifier, PolarisEntitySubType.ICEBERG_VIEW, 6L, 2L);
    PolarisResolvedPathWrapper viewPathWrapper = mock(PolarisResolvedPathWrapper.class);
    when(viewPathWrapper.getRawLeafEntity()).thenReturn(viewEntity);
    when(viewPathWrapper.getRawParentPath()).thenReturn(List.of(catalogEntity, nsEntity));
    when(resolutionManifest.getPassthroughResolvedPath(eq(ResolvedPathKey.ofTableLike(identifier))))
        .thenReturn(viewPathWrapper);

    PrivilegeResult successResult = mock(PrivilegeResult.class);
    when(successResult.isSuccess()).thenReturn(true);
    when(metaStoreManager.grantPrivilegeOnSecurableToRole(any(), any(), any(), any(), any()))
        .thenReturn(successResult);

    PrivilegeResult result =
        adminService.grantPrivilegeOnViewToRole(
            catalogName, catalogRoleName, identifier, privilege);
    assertThat(result.isSuccess()).isTrue();
  }

  @Test
  void testGrantPrivilegeOnTableLikeToRole_PassthroughFacade_FeatureDisabled() throws Exception {
    String catalogName = "test-catalog";
    String catalogRoleName = "test-role";
    Namespace namespace = Namespace.of("org-ns", "team-ns", "project-ns");
    TableIdentifier identifier = TableIdentifier.of(namespace, "test-table");
    PolarisPrivilege privilege = PolarisPrivilege.TABLE_WRITE_DATA;

    // Disable the feature configuration
    when(realmConfig.getConfig(FeatureConfiguration.ENABLE_SUB_CATALOG_RBAC_FOR_FEDERATED_CATALOGS))
        .thenReturn(false);
    when(realmConfig.getConfig(
            eq(FeatureConfiguration.ENABLE_SUB_CATALOG_RBAC_FOR_FEDERATED_CATALOGS),
            (CatalogEntity) Mockito.any()))
        .thenReturn(false);

    PolarisEntity catalogEntity = createEntity(catalogName, PolarisEntityType.CATALOG);
    when(resolutionManifest.getResolvedCatalogEntity()).thenReturn(CatalogEntity.of(catalogEntity));
    when(resolutionManifest.getIsPassthroughFacade()).thenReturn(true);

    PolarisResolvedPathWrapper catalogRoleWrapper = mock(PolarisResolvedPathWrapper.class);
    PolarisEntity catalogRoleEntity =
        createEntity(catalogRoleName, PolarisEntityType.CATALOG_ROLE, 2L);
    when(catalogRoleWrapper.getRawLeafEntity()).thenReturn(catalogRoleEntity);
    when(resolutionManifest.getResolvedPath(
            eq(ResolvedPathKey.of(List.of(catalogRoleName), PolarisEntityType.CATALOG_ROLE))))
        .thenReturn(catalogRoleWrapper);

    // Create a table entity for authorization but later it should not be found
    PolarisEntity tableEntity =
        createEntity("test-table", PolarisEntityType.TABLE_LIKE, ICEBERG_TABLE, 5L, 4L);
    PolarisResolvedPathWrapper tableWrapper = mock(PolarisResolvedPathWrapper.class);
    when(tableWrapper.getRawLeafEntity()).thenReturn(tableEntity);

    // Mock authorization path with table
    when(resolutionManifest.getResolvedPath(
            eq(
                ResolvedPathKey.of(
                    PolarisCatalogHelpers.tableIdentifierToList(identifier),
                    PolarisEntityType.TABLE_LIKE)),
            eq(PolarisEntitySubType.ANY_SUBTYPE),
            eq(true)))
        .thenReturn(tableWrapper);

    // Mock the main resolution to return null (table not found in main logic)
    when(resolutionManifest.getResolvedPath(
            eq(
                ResolvedPathKey.of(
                    PolarisCatalogHelpers.tableIdentifierToList(identifier),
                    PolarisEntityType.TABLE_LIKE)),
            eq(PolarisEntitySubType.ANY_SUBTYPE)))
        .thenReturn(null);

    // Should throw NoSuchTableException because feature is disabled
    assertThatThrownBy(() ->
            adminService.grantPrivilegeOnTableToRole(
                catalogName, catalogRoleName, identifier, privilege))
        .isInstanceOf(NoSuchTableException.class)
        .hasMessageContaining("Table does not exist");
  }

  @Test
  void testGrantPrivilegeOnTableLikeToRole_SyntheticEntityCreationFails() throws Exception {
    String catalogName = "test-catalog";
    String catalogRoleName = "test-role";
    Namespace namespace = Namespace.of("valid-ns");
    TableIdentifier identifier = TableIdentifier.of(namespace, "test-table");
    PolarisPrivilege privilege = PolarisPrivilege.TABLE_WRITE_DATA;

    PolarisEntity catalogEntity = createEntity(catalogName, PolarisEntityType.CATALOG);
    when(resolutionManifest.getResolvedCatalogEntity()).thenReturn(CatalogEntity.of(catalogEntity));
    when(resolutionManifest.getIsPassthroughFacade()).thenReturn(true);

    PolarisResolvedPathWrapper catalogRoleWrapper = mock(PolarisResolvedPathWrapper.class);
    PolarisEntity catalogRoleEntity = createEntity(catalogRoleName, PolarisEntityType.CATALOG_ROLE);
    when(catalogRoleWrapper.getRawLeafEntity()).thenReturn(catalogRoleEntity);
    when(resolutionManifest.getResolvedPath(
            eq(ResolvedPathKey.of(List.of(catalogRoleName), PolarisEntityType.CATALOG_ROLE))))
        .thenReturn(catalogRoleWrapper);

    PolarisResolvedPathWrapper existingPathWrapper = mock(PolarisResolvedPathWrapper.class);
    when(existingPathWrapper.getRawFullPath()).thenReturn(List.of(catalogEntity));
    when(existingPathWrapper.getRawLeafEntity()).thenReturn(catalogEntity);
    when(resolutionManifest.getResolvedPath(
            eq(
                ResolvedPathKey.of(
                    PolarisCatalogHelpers.tableIdentifierToList(identifier),
                    PolarisEntityType.TABLE_LIKE)),
            eq(PolarisEntitySubType.ANY_SUBTYPE)))
        .thenReturn(existingPathWrapper);

    GenerateEntityIdResult idResult = mock(GenerateEntityIdResult.class);
    when(idResult.getId()).thenReturn(3L);
    when(metaStoreManager.generateNewEntityId(any())).thenReturn(idResult);
    EntityResult namespaceCreateResult = mock(EntityResult.class);
    when(namespaceCreateResult.isSuccess()).thenReturn(true);
    PolarisEntity namespaceEntity = createNamespaceEntity(namespace, 4L, catalogEntity.getId());
    when(namespaceCreateResult.getEntity()).thenReturn(namespaceEntity);

    EntityResult tableCreateResult = mock(EntityResult.class);
    when(tableCreateResult.isSuccess()).thenReturn(false);
    when(metaStoreManager.createEntityIfNotExists(any(), any(), any()))
        .thenReturn(namespaceCreateResult, tableCreateResult);

    PolarisResolvedPathWrapper namespacePathWrapper = mock(PolarisResolvedPathWrapper.class);
    when(namespacePathWrapper.getRawLeafEntity()).thenReturn(namespaceEntity);
    when(namespacePathWrapper.getRawFullPath()).thenReturn(List.of(catalogEntity, namespaceEntity));
    when(namespacePathWrapper.isFullyResolvedNamespace(eq(catalogName), eq(namespace)))
        .thenReturn(true);
    when(resolutionManifest.getPassthroughResolvedPath(eq(ResolvedPathKey.ofNamespace(namespace))))
        .thenReturn(namespacePathWrapper);
    when(resolutionManifest.getPassthroughResolvedPath(eq(ResolvedPathKey.ofTableLike(identifier))))
        .thenReturn(null);

    assertThatThrownBy(() ->
            adminService.grantPrivilegeOnTableToRole(
                catalogName, catalogRoleName, identifier, privilege))
        .isInstanceOf(RuntimeException.class)
        .hasMessage(
            "Failed to create or find table entity 'test-table' in federated catalog 'test-catalog'");
  }

  private PolarisEntity createEntity(String name, PolarisEntityType type) {
    return new PolarisEntity.Builder()
        .setName(name)
        .setType(type)
        .setId(1L)
        .setCatalogId(1L)
        .setCreateTimestamp(System.currentTimeMillis())
        .build();
  }

  private void setupExternalCatalogCreate(SecretReference secretReference) {
    setupExternalCatalogCreate(
        secretReference, AuthenticationParameters.AuthenticationTypeEnum.OAUTH);
  }

  private void setupExternalCatalogCreate(
      SecretReference secretReference, AuthenticationParameters.AuthenticationTypeEnum authType) {
    when(realmConfig.getConfig(FeatureConfiguration.ALLOW_OVERLAPPING_CATALOG_URLS))
        .thenReturn(true);
    when(realmConfig.getConfig(FeatureConfiguration.STORAGE_CONFIGURATION_MAX_LOCATIONS))
        .thenReturn(-1);
    when(realmConfig.getConfig(FeatureConfiguration.ENABLE_CATALOG_FEDERATION)).thenReturn(true);
    when(realmConfig.getConfig(
            FeatureConfiguration.SUPPORTED_EXTERNAL_CATALOG_AUTHENTICATION_TYPES))
        .thenReturn(List.of(authType.name()));
    // The admin service now reads the realm's S3 credential vending mechanism allowlist on
    // catalog create; the mock RealmConfig must answer it, even though these catalogs are not S3.
    when(realmConfig.getConfig(FeatureConfiguration.SUPPORTED_S3_CREDENTIAL_VENDING_MECHANISMS))
        .thenReturn(List.of("STS"));

    GenerateEntityIdResult idResult = mock(GenerateEntityIdResult.class);
    when(idResult.getId()).thenReturn(2L);
    when(metaStoreManager.generateNewEntityId(any())).thenReturn(idResult);
    when(reservedProperties.removeReservedProperties(Mockito.<Map<String, String>>any()))
        .thenReturn(Map.of());
    when(userSecretsManager.writeSecret(any(), any())).thenReturn(secretReference);
    when(identityProvider.allocateServiceIdentity(any())).thenReturn(Optional.empty());
  }

  private AwsStorageConfigInfo createAwsStorageConfig() {
    return AwsStorageConfigInfo.builder()
        .setRoleArn("arn:aws:iam::123456789012:role/my-role")
        .setExternalId("externalId")
        .setUserArn("userArn")
        .setStorageType(StorageConfigInfo.StorageTypeEnum.S3)
        .setAllowedLocations(List.of("s3://bucket/path/to/data"))
        .build();
  }

  private Catalog createExternalOauthCatalog() {
    ConnectionConfigInfo connectionConfigInfo =
        IcebergRestConnectionConfigInfo.builder(
                ConnectionConfigInfo.ConnectionTypeEnum.ICEBERG_REST)
            .setUri("https://example.com/polaris/api/catalog")
            .setRemoteCatalogName("remote-catalog")
            .setAuthenticationParameters(
                OAuthClientCredentialsParameters.builder(
                        AuthenticationParameters.AuthenticationTypeEnum.OAUTH)
                    .setClientId("client-id")
                    .setClientSecret("client-secret")
                    .setScopes(List.of("PRINCIPAL_ROLE:ALL"))
                    .build())
            .build();

    return ExternalCatalog.builder()
        .setType(Catalog.TypeEnum.EXTERNAL)
        .setName("external-catalog")
        .setProperties(CatalogProperties.builder("s3://bucket/path/to/data").build())
        .setStorageConfigInfo(createAwsStorageConfig())
        .setConnectionConfigInfo(connectionConfigInfo)
        .build();
  }

  private Catalog createExternalSigV4StorageNameCatalog() {
    ConnectionConfigInfo connectionConfigInfo =
        IcebergRestConnectionConfigInfo.builder(
                ConnectionConfigInfo.ConnectionTypeEnum.ICEBERG_REST)
            .setUri("https://example.com/polaris/api/catalog")
            .setRemoteCatalogName("remote-catalog")
            .setAuthenticationParameters(
                SigV4AuthenticationParameters.builder()
                    .setAuthenticationType(AuthenticationParameters.AuthenticationTypeEnum.SIGV4)
                    .setStorageName("sigv4-catalog")
                    .setSigningRegion("us-east-1")
                    .build())
            .build();

    return ExternalCatalog.builder()
        .setType(Catalog.TypeEnum.EXTERNAL)
        .setName("external-catalog")
        .setProperties(CatalogProperties.builder("s3://bucket/path/to/data").build())
        .setStorageConfigInfo(createAwsStorageConfig())
        .setConnectionConfigInfo(connectionConfigInfo)
        .build();
  }

  private Catalog createExternalBearerCatalog() {
    ConnectionConfigInfo connectionConfigInfo =
        IcebergRestConnectionConfigInfo.builder(
                ConnectionConfigInfo.ConnectionTypeEnum.ICEBERG_REST)
            .setUri("https://example.com/polaris/api/catalog")
            .setRemoteCatalogName("remote-catalog")
            .setAuthenticationParameters(
                BearerAuthenticationParameters.builder(
                        AuthenticationParameters.AuthenticationTypeEnum.BEARER)
                    .setBearerToken("bearer-token")
                    .build())
            .build();

    return ExternalCatalog.builder()
        .setType(Catalog.TypeEnum.EXTERNAL)
        .setName("external-catalog")
        .setProperties(CatalogProperties.builder("s3://bucket/path/to/data").build())
        .setStorageConfigInfo(createAwsStorageConfig())
        .setConnectionConfigInfo(connectionConfigInfo)
        .build();
  }

  private PolarisBaseEntity createBaseCatalog(String name) {
    return new PolarisBaseEntity(
        PolarisEntityConstants.getNullId(),
        2L,
        PolarisEntityType.CATALOG,
        PolarisEntitySubType.NULL_SUBTYPE,
        PolarisEntityConstants.getRootEntityId(),
        name);
  }

  private PolarisBaseEntity createBaseCatalogRole() {
    return new PolarisBaseEntity(
        2L,
        3L,
        PolarisEntityType.CATALOG_ROLE,
        PolarisEntitySubType.NULL_SUBTYPE,
        2L,
        PolarisEntityConstants.getNameOfCatalogAdminRole());
  }

  private PolarisEntity createEntity(String name, PolarisEntityType type, long id) {
    return new PolarisEntity.Builder()
        .setName(name)
        .setType(type)
        .setId(id)
        .setCatalogId(1L)
        .setCreateTimestamp(System.currentTimeMillis())
        .build();
  }

  //  private PolarisEntity createEntity(String name, PolarisEntityType type, long id, long
  // parentId) {
  //    return new PolarisEntity.Builder()
  //        .setName(name)
  //        .setType(type)
  //        .setId(id)
  //        .setCatalogId(1L)
  //        .setParentId(parentId)
  //        .setCreateTimestamp(System.currentTimeMillis())
  //        .build();
  //  }

  private PolarisEntity createEntity(
      String name, PolarisEntityType type, PolarisEntitySubType subType, long id, long parentId) {
    return new PolarisEntity.Builder()
        .setName(name)
        .setType(type)
        .setSubType(subType)
        .setId(id)
        .setCatalogId(1L)
        .setParentId(parentId)
        .setCreateTimestamp(System.currentTimeMillis())
        .build();
  }

  private PolarisEntity createNamespaceEntity(Namespace namespace, long id, long parentId) {
    return new NamespaceEntity.Builder(namespace)
        .setId(id)
        .setCatalogId(1L)
        .setParentId(parentId)
        .setCreateTimestamp(System.currentTimeMillis())
        .build();
  }

  private PolarisEntity createTableEntity(
      TableIdentifier identifier, PolarisEntitySubType subType, long id, long parentId) {
    return new IcebergTableLikeEntity.Builder(subType, identifier, "")
        .setId(id)
        .setCatalogId(1L)
        .setParentId(parentId)
        .setCreateTimestamp(System.currentTimeMillis())
        .build();
  }

  private ResolverStatus createSuccessfulResolverStatus() {
    return new ResolverStatus(ResolverStatus.StatusEnum.SUCCESS);
  }

  private void setupSuccessfulNamespaceResolution(
      String catalogName, String catalogRoleName, Namespace namespace) throws Exception {

    when(resolutionManifestFactory.createResolutionManifest(any(), eq(catalogName)))
        .thenReturn(resolutionManifest);
    ResolverStatus successStatus = createSuccessfulResolverStatus();
    when(resolutionManifest.resolveAll()).thenReturn(successStatus);
    when(resolutionManifest.getPrimaryResolverStatusOrThrow()).thenReturn(successStatus);
    when(resolutionManifest.getResolvedPath(
            eq(ResolvedPathKey.of(List.of(namespace.levels()), PolarisEntityType.NAMESPACE))))
        .thenReturn(resolvedPathWrapper);

    PolarisEntity catalogEntity = createEntity(catalogName, PolarisEntityType.CATALOG);
    when(resolutionManifest.getResolvedCatalogEntity()).thenReturn(CatalogEntity.of(catalogEntity));

    PolarisResolvedPathWrapper catalogRoleWrapper = mock(PolarisResolvedPathWrapper.class);
    PolarisEntity catalogRoleEntity =
        createEntity(catalogRoleName, PolarisEntityType.CATALOG_ROLE, 2L);
    when(catalogRoleWrapper.getRawLeafEntity()).thenReturn(catalogRoleEntity);
    when(resolutionManifest.getResolvedPath(
            eq(ResolvedPathKey.of(List.of(catalogRoleName), PolarisEntityType.CATALOG_ROLE))))
        .thenReturn(catalogRoleWrapper);

    PolarisEntity namespaceEntity =
        createNamespaceEntity(Namespace.of(namespace.levels()[0]), 3L, 1L);
    List<PolarisEntity> fullPath = List.of(catalogEntity, namespaceEntity);
    when(resolvedPathWrapper.getRawFullPath()).thenReturn(fullPath);
    when(resolvedPathWrapper.getRawParentPath()).thenReturn(List.of(catalogEntity));
    when(resolvedPathWrapper.getRawLeafEntity()).thenReturn(namespaceEntity);
    when(resolvedPathWrapper.isFullyResolvedNamespace(eq(catalogName), eq(namespace)))
        .thenReturn(true);
    when(resolutionManifest.getResolvedPath(
            eq(ResolvedPathKey.of(List.of(namespace.levels()), PolarisEntityType.NAMESPACE))))
        .thenReturn(resolvedPathWrapper);
  }

  @Test
  void testRotateCredentialsConcurrentModificationThrowsCommitConflictException() {
    String principalName = "test_principal";
    PrincipalEntity principalEntity =
        new PrincipalEntity.Builder()
            .setName(principalName)
            .setId(100L)
            .setClientId("test_client")
            .build();

    PolarisResolvedPathWrapper wrapper = mock(PolarisResolvedPathWrapper.class);
    when(wrapper.getRawLeafEntity()).thenReturn(principalEntity);
    ResolvedPolarisEntity resolvedLeaf = mock(ResolvedPolarisEntity.class);
    when(resolvedLeaf.getEntity()).thenReturn(principalEntity);
    when(wrapper.getResolvedLeafEntity()).thenReturn(resolvedLeaf);

    when(resolutionManifest.getResolvedTopLevelEntity(
            eq(principalName), eq(PolarisEntityType.PRINCIPAL)))
        .thenReturn(wrapper);

    PolarisPrincipalSecrets currentSecrets =
        new PolarisPrincipalSecrets(100L, "test_client", "main_secret");
    when(metaStoreManager.loadPrincipalSecrets(any(), eq("test_client")))
        .thenReturn(new PrincipalSecretsResult(currentSecrets));

    when(metaStoreManager.rotatePrincipalSecrets(any(), eq("test_client"), eq(100L), any()))
        .thenReturn(
            new PrincipalSecretsResult(
                BaseResult.ReturnStatus.TARGET_ENTITY_CONCURRENTLY_MODIFIED,
                "Concurrent modification detected"));

    assertThatThrownBy(() -> adminService.rotateCredentials(principalName))
        .isInstanceOf(CommitConflictException.class);
  }

  /**
   * The credentials version check only applies when a principal rotates its own credentials: a
   * caller authorized to rotate the credentials of another principal can do so regardless of its
   * own credentials version.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testRotateOtherPrincipalCredentialsIgnoresCallerCredentialsVersion(
      boolean withStaleCredentialsVersion) {
    String principalName = "test_principal";
    PrincipalEntity principalEntity =
        new PrincipalEntity.Builder()
            .setName(principalName)
            .setId(100L)
            .setClientId("test_client")
            .build();

    PolarisResolvedPathWrapper wrapper = mock(PolarisResolvedPathWrapper.class);
    when(wrapper.getRawLeafEntity()).thenReturn(principalEntity);
    ResolvedPolarisEntity resolvedLeaf = mock(ResolvedPolarisEntity.class);
    when(resolvedLeaf.getEntity()).thenReturn(principalEntity);
    when(wrapper.getResolvedLeafEntity()).thenReturn(resolvedLeaf);
    when(resolutionManifest.getResolvedTopLevelEntity(
            eq(principalName), eq(PolarisEntityType.PRINCIPAL)))
        .thenReturn(wrapper);

    PolarisPrincipalSecrets currentSecrets =
        new PolarisPrincipalSecrets(100L, "test_client", "main_secret");
    when(metaStoreManager.loadPrincipalSecrets(any(), eq("test_client")))
        .thenReturn(new PrincipalSecretsResult(currentSecrets));
    PolarisPrincipalSecrets newSecrets =
        new PolarisPrincipalSecrets(100L, "test_client", "new_secret");
    when(metaStoreManager.rotatePrincipalSecrets(any(), eq("test_client"), eq(100L), any()))
        .thenReturn(new PrincipalSecretsResult(newSecrets));
    when(metaStoreManager.findPrincipalById(any(), eq(100L)))
        .thenReturn(Optional.of(principalEntity));

    // The caller is another principal, with a stale or missing credentials version.
    ImmutableAttributeMap.Builder attributes = ImmutableAttributeMap.builder();
    if (withStaleCredentialsVersion) {
      attributes.put(PolarisPrincipalAttributes.CREDENTIALS_VERSION_ATTRIBUTE_KEY, "stale");
    }
    PolarisAdminService service =
        new PolarisAdminService(
            callContext,
            resolutionManifestFactory,
            metaStoreManager,
            userSecretsManager,
            identityProvider,
            PolarisPrincipal.of("test", attributes.build(), Set.of()),
            authorizer,
            reservedProperties,
            new S3CredentialVendingMechanisms(Map.of("STS", stsMechanism)),
            new CatalogConfigValidators(List.of(new SigV4CatalogValidator(realmConfig))));

    assertThat(service.rotateCredentials(principalName).getCredentials().getClientSecret())
        .isEqualTo("new_secret");
  }
}
