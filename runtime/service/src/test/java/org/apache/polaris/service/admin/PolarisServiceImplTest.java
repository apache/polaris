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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import jakarta.ws.rs.core.Response;
import java.lang.reflect.Method;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.rest.responses.ErrorResponse;
import org.apache.polaris.core.admin.model.AddGrantRequest;
import org.apache.polaris.core.admin.model.AuthenticationParameters;
import org.apache.polaris.core.admin.model.AwsStorageConfigInfo;
import org.apache.polaris.core.admin.model.Catalog;
import org.apache.polaris.core.admin.model.CatalogProperties;
import org.apache.polaris.core.admin.model.ConnectionConfigInfo;
import org.apache.polaris.core.admin.model.CreateCatalogRequest;
import org.apache.polaris.core.admin.model.CreateCatalogRoleRequest;
import org.apache.polaris.core.admin.model.CreatePrincipalRequest;
import org.apache.polaris.core.admin.model.CreatePrincipalRoleRequest;
import org.apache.polaris.core.admin.model.ExternalCatalog;
import org.apache.polaris.core.admin.model.FileStorageConfigInfo;
import org.apache.polaris.core.admin.model.GrantCatalogRoleRequest;
import org.apache.polaris.core.admin.model.GrantPrincipalRoleRequest;
import org.apache.polaris.core.admin.model.PolarisCatalog;
import org.apache.polaris.core.admin.model.RevokeGrantRequest;
import org.apache.polaris.core.admin.model.SigV4AuthenticationParameters;
import org.apache.polaris.core.admin.model.StorageConfigInfo;
import org.apache.polaris.core.admin.model.UpdateCatalogRequest;
import org.apache.polaris.core.auth.AuthorizationDecision;
import org.apache.polaris.core.auth.AuthorizationRequest;
import org.apache.polaris.core.auth.PolarisAuthorizer;
import org.apache.polaris.core.auth.PolarisPrincipal;
import org.apache.polaris.core.collection.ImmutableAttributeMap;
import org.apache.polaris.core.config.FeatureConfiguration;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.context.CallContext;
import org.apache.polaris.core.identity.provider.ServiceIdentityProvider;
import org.apache.polaris.core.persistence.PolarisMetaStoreManager;
import org.apache.polaris.core.persistence.dao.entity.BaseResult;
import org.apache.polaris.core.persistence.dao.entity.PrivilegeResult;
import org.apache.polaris.core.persistence.resolver.PolarisResolutionManifest;
import org.apache.polaris.core.persistence.resolver.ResolutionManifestFactory;
import org.apache.polaris.core.persistence.resolver.ResolverStatus;
import org.apache.polaris.core.secrets.UserSecretsManager;
import org.apache.polaris.core.storage.aws.S3CredentialVendingMechanism;
import org.apache.polaris.service.config.ReservedProperties;
import org.apache.polaris.service.storage.S3CredentialVendingMechanisms;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mockito;

public class PolarisServiceImplTest {

  private ResolutionManifestFactory resolutionManifestFactory;
  private PolarisMetaStoreManager metaStoreManager;
  private UserSecretsManager userSecretsManager;
  private ServiceIdentityProvider serviceIdentityProvider;
  private PolarisAuthorizer polarisAuthorizer;
  private CallContext callContext;
  private ReservedProperties reservedProperties;
  private RealmConfig realmConfig;
  private S3CredentialVendingMechanism stsMechanism;

  private PolarisPrincipal principal;
  private PolarisAdminService adminService;
  private PolarisServiceImpl polarisService;

  @BeforeEach
  void setUp() {
    resolutionManifestFactory = Mockito.mock(ResolutionManifestFactory.class);
    metaStoreManager = Mockito.mock(PolarisMetaStoreManager.class);
    userSecretsManager = Mockito.mock(UserSecretsManager.class);
    serviceIdentityProvider = Mockito.mock(ServiceIdentityProvider.class);
    polarisAuthorizer = Mockito.mock(PolarisAuthorizer.class);
    callContext = Mockito.mock(CallContext.class);
    reservedProperties = Mockito.mock(ReservedProperties.class);
    realmConfig = Mockito.mock(RealmConfig.class);
    stsMechanism = Mockito.mock(S3CredentialVendingMechanism.class);
    principal = Mockito.mock(PolarisPrincipal.class);
    when(principal.getAttributes()).thenReturn(ImmutableAttributeMap.builder().build());

    when(callContext.getRealmConfig()).thenReturn(realmConfig);
    when(realmConfig.getConfig(FeatureConfiguration.SUPPORTED_CATALOG_CONNECTION_TYPES))
        .thenReturn(List.of("ICEBERG_REST"));
    when(realmConfig.getConfig(
            FeatureConfiguration.SUPPORTED_EXTERNAL_CATALOG_AUTHENTICATION_TYPES))
        .thenReturn(List.of("OAUTH"));

    S3CredentialVendingMechanisms vendingMechanisms =
        new S3CredentialVendingMechanisms(Map.of("STS", stsMechanism));
    adminService =
        new PolarisAdminService(
            callContext,
            resolutionManifestFactory,
            metaStoreManager,
            userSecretsManager,
            serviceIdentityProvider,
            principal,
            polarisAuthorizer,
            reservedProperties,
            vendingMechanisms,
            new CatalogConfigValidators(List.of()));
    polarisService =
        new PolarisServiceImpl(reservedProperties, adminService, serviceIdentityProvider);
  }

  /**
   * Drives the real resource method: a denied caller gets the 403 before the realm's allowlist is
   * read. A check re-added in front of {@code adminService.createCatalog} fails this.
   */
  @Test
  void deniedCreateCatalogThroughTheResourceNeverConsultsTheAllowlist() {
    PolarisResolutionManifest manifest = Mockito.mock(PolarisResolutionManifest.class);
    when(resolutionManifestFactory.createResolutionManifest(any(), any())).thenReturn(manifest);
    when(polarisAuthorizer.authorize(any(), any(AuthorizationRequest.class)))
        .thenReturn(AuthorizationDecision.deny("denied"));
    when(realmConfig.getConfig(FeatureConfiguration.SUPPORTED_CATALOG_STORAGE_TYPES))
        .thenReturn(List.of("S3"));
    when(realmConfig.getConfig(FeatureConfiguration.ALLOW_SETTING_S3_ENDPOINTS)).thenReturn(true);
    when(realmConfig.getConfig(
            FeatureConfiguration.ALLOW_SETTING_SUB_CATALOG_RBAC_FOR_FEDERATED_CATALOGS))
        .thenReturn(true);

    AwsStorageConfigInfo storage =
        AwsStorageConfigInfo.builder(StorageConfigInfo.StorageTypeEnum.S3)
            .setCredentialVendingMechanism("SECOND_MECHANISM")
            .setRoleArn("arn:aws:iam::123456789012:role/r")
            .setAllowedLocations(List.of("s3://bucket/base/"))
            .build();
    Catalog catalog =
        PolarisCatalog.builder()
            .setType(Catalog.TypeEnum.INTERNAL)
            .setName("second")
            .setProperties(new CatalogProperties("s3://bucket/base/"))
            .setStorageConfigInfo(storage)
            .build();

    assertThatThrownBy(
            () -> polarisService.createCatalog(new CreateCatalogRequest(catalog), null, null))
        .isInstanceOf(ForbiddenException.class)
        .hasMessage("denied");
    verify(realmConfig, never())
        .getConfig(FeatureConfiguration.SUPPORTED_S3_CREDENTIAL_VENDING_MECHANISMS);
    verify(metaStoreManager, never()).createCatalog(any(), any(), any());
  }

  /**
   * A denied caller gets the 403 even when the request would also fail a realm-level check. If the
   * request checks ran first, the 400 message would tell an unauthorized caller what the realm
   * allows.
   */
  @Test
  void deniedCreateCatalogWithDisallowedStorageTypeIsForbidden() {
    denyEverythingAndAllowOnlyS3();

    assertThatThrownBy(() ->
            polarisService.createCatalog(
                new CreateCatalogRequest(catalogWithFileStorage()), null, null))
        .isInstanceOf(ForbiddenException.class)
        .hasMessage("denied");
    verify(metaStoreManager, never()).createCatalog(any(), any(), any());
  }

  @Test
  void deniedCreateCatalogWithDisallowedConnectionTypeIsForbidden() {
    denyEverythingAndAllowOnlyS3();
    ConnectionConfigInfo connectionConfigInfo = Mockito.mock(ConnectionConfigInfo.class);
    when(connectionConfigInfo.getConnectionType())
        .thenReturn(ConnectionConfigInfo.ConnectionTypeEnum.HADOOP);
    Catalog catalog =
        ExternalCatalog.builder()
            .setType(Catalog.TypeEnum.EXTERNAL)
            .setName("external")
            .setProperties(new CatalogProperties("s3://bucket/base/"))
            .setStorageConfigInfo(s3Storage())
            .setConnectionConfigInfo(connectionConfigInfo)
            .build();

    assertThatThrownBy(
            () -> polarisService.createCatalog(new CreateCatalogRequest(catalog), null, null))
        .isInstanceOf(ForbiddenException.class)
        .hasMessage("denied");
  }

  @Test
  void deniedCreateCatalogWithDisallowedAuthenticationTypeIsForbidden() {
    denyEverythingAndAllowOnlyS3();
    AuthenticationParameters authenticationParameters =
        Mockito.mock(AuthenticationParameters.class);
    when(authenticationParameters.getAuthenticationType())
        .thenReturn(AuthenticationParameters.AuthenticationTypeEnum.BEARER);
    ConnectionConfigInfo connectionConfigInfo = Mockito.mock(ConnectionConfigInfo.class);
    when(connectionConfigInfo.getConnectionType())
        .thenReturn(ConnectionConfigInfo.ConnectionTypeEnum.ICEBERG_REST);
    when(connectionConfigInfo.getAuthenticationParameters()).thenReturn(authenticationParameters);
    Catalog catalog =
        ExternalCatalog.builder()
            .setType(Catalog.TypeEnum.EXTERNAL)
            .setName("external")
            .setProperties(new CatalogProperties("s3://bucket/base/"))
            .setStorageConfigInfo(s3Storage())
            .setConnectionConfigInfo(connectionConfigInfo)
            .build();

    assertThatThrownBy(
            () -> polarisService.createCatalog(new CreateCatalogRequest(catalog), null, null))
        .isInstanceOf(ForbiddenException.class)
        .hasMessage("denied");
    verify(metaStoreManager, never()).createCatalog(any(), any(), any());
  }

  @Test
  void deniedCreateCatalogWithDisallowedPropertyIsForbidden() {
    denyEverythingAndAllowOnlyS3();
    when(realmConfig.getConfig(
            FeatureConfiguration.ALLOW_SETTING_SUB_CATALOG_RBAC_FOR_FEDERATED_CATALOGS))
        .thenReturn(false);
    Catalog catalog =
        PolarisCatalog.builder()
            .setType(Catalog.TypeEnum.INTERNAL)
            .setName("second")
            .setProperties(
                CatalogProperties.builder("s3://bucket/base/")
                    .addProperty(
                        FeatureConfiguration.ENABLE_SUB_CATALOG_RBAC_FOR_FEDERATED_CATALOGS
                            .catalogConfig(),
                        "true")
                    .build())
            .setStorageConfigInfo(s3Storage())
            .build();

    assertThatThrownBy(
            () -> polarisService.createCatalog(new CreateCatalogRequest(catalog), null, null))
        .isInstanceOf(ForbiddenException.class)
        .hasMessage("denied");
  }

  @Test
  void deniedUpdateCatalogWithDisallowedStorageTypeIsForbidden() {
    denyEverythingAndAllowOnlyS3();
    resolveCatalogSuccessfully();

    UpdateCatalogRequest request =
        new UpdateCatalogRequest(1, Map.of(), catalogWithFileStorage().getStorageConfigInfo());

    assertThatThrownBy(() -> polarisService.updateCatalog("second", request, null, null))
        .isInstanceOf(ForbiddenException.class)
        .hasMessage("denied");
  }

  @Test
  void deniedUpdateCatalogWithDisallowedPropertyIsForbidden() {
    denyEverythingAndAllowOnlyS3();
    when(realmConfig.getConfig(
            FeatureConfiguration.ALLOW_SETTING_SUB_CATALOG_RBAC_FOR_FEDERATED_CATALOGS))
        .thenReturn(false);
    resolveCatalogSuccessfully();

    UpdateCatalogRequest request =
        new UpdateCatalogRequest(
            1,
            Map.of(
                FeatureConfiguration.ENABLE_SUB_CATALOG_RBAC_FOR_FEDERATED_CATALOGS.catalogConfig(),
                "true"),
            null);

    assertThatThrownBy(() -> polarisService.updateCatalog("second", request, null, null))
        .isInstanceOf(ForbiddenException.class)
        .hasMessage("denied");
  }

  @Test
  void updateOfMissingCatalogWithDisallowedStorageTypeIsNotFound() {
    denyEverythingAndAllowOnlyS3();
    Mockito.reset(resolutionManifestFactory);
    PolarisResolutionManifest manifest =
        Mockito.mock(PolarisResolutionManifest.class, Mockito.RETURNS_DEEP_STUBS);
    when(resolutionManifestFactory.createResolutionManifest(any(), any())).thenReturn(manifest);
    when(manifest.getPrimaryResolverStatusOrThrow())
        .thenReturn(new ResolverStatus(ResolverStatus.StatusEnum.ENTITY_COULD_NOT_BE_RESOLVED));

    UpdateCatalogRequest request =
        new UpdateCatalogRequest(1, Map.of(), catalogWithFileStorage().getStorageConfigInfo());

    assertThatThrownBy(() -> polarisService.updateCatalog("missing", request, null, null))
        .isInstanceOf(NotFoundException.class);
  }

  private void resolveCatalogSuccessfully() {
    Mockito.reset(resolutionManifestFactory);
    PolarisResolutionManifest manifest =
        Mockito.mock(PolarisResolutionManifest.class, Mockito.RETURNS_DEEP_STUBS);
    when(resolutionManifestFactory.createResolutionManifest(any(), any())).thenReturn(manifest);
    when(manifest.getPrimaryResolverStatusOrThrow())
        .thenReturn(new ResolverStatus(ResolverStatus.StatusEnum.SUCCESS));
  }

  private void denyEverythingAndAllowOnlyS3() {
    PolarisResolutionManifest manifest = Mockito.mock(PolarisResolutionManifest.class);
    when(resolutionManifestFactory.createResolutionManifest(any(), any())).thenReturn(manifest);
    when(polarisAuthorizer.authorize(any(), any(AuthorizationRequest.class)))
        .thenReturn(AuthorizationDecision.deny("denied"));
    when(realmConfig.getConfig(FeatureConfiguration.SUPPORTED_CATALOG_STORAGE_TYPES))
        .thenReturn(List.of("S3"));
    when(realmConfig.getConfig(FeatureConfiguration.ALLOW_SETTING_S3_ENDPOINTS)).thenReturn(true);
    when(realmConfig.getConfig(
            FeatureConfiguration.ALLOW_SETTING_SUB_CATALOG_RBAC_FOR_FEDERATED_CATALOGS))
        .thenReturn(true);
  }

  private static AwsStorageConfigInfo s3Storage() {
    return AwsStorageConfigInfo.builder(StorageConfigInfo.StorageTypeEnum.S3)
        .setRoleArn("arn:aws:iam::123456789012:role/r")
        .setAllowedLocations(List.of("s3://bucket/base/"))
        .build();
  }

  private static Catalog catalogWithFileStorage() {
    return PolarisCatalog.builder()
        .setType(Catalog.TypeEnum.INTERNAL)
        .setName("second")
        .setProperties(new CatalogProperties("file:///tmp/base/"))
        .setStorageConfigInfo(
            FileStorageConfigInfo.builder(StorageConfigInfo.StorageTypeEnum.FILE)
                .setAllowedLocations(List.of("file:///tmp/base/"))
                .build())
        .build();
  }

  /**
   * A grant change that failed because of a concurrent modification is reported as a conflict, so
   * that clients can retry it; other failures remain bad requests.
   */
  @ParameterizedTest
  @CsvSource({"TARGET_ENTITY_CONCURRENTLY_MODIFIED, 409", "GRANT_NOT_FOUND, 400"})
  void failedGrantChangeResponseStatus(BaseResult.ReturnStatus returnStatus, int httpStatus) {
    PolarisAdminService mockAdminService = Mockito.mock(PolarisAdminService.class);
    when(mockAdminService.revokePrincipalRole("principal", "principalRole"))
        .thenReturn(new PrivilegeResult(returnStatus, null));
    PolarisServiceImpl service =
        new PolarisServiceImpl(reservedProperties, mockAdminService, serviceIdentityProvider);

    Response response = service.revokePrincipalRole("principal", "principalRole", null, null);

    assertThat(response.getStatus()).isEqualTo(httpStatus);
    assertThat(response.getEntity())
        .asInstanceOf(InstanceOfAssertFactories.type(ErrorResponse.class))
        .satisfies(error -> {
          assertThat(error.code()).isEqualTo(httpStatus);
          assertThat(error.type()).isEqualTo(returnStatus.toString());
        });
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("requestsMissingWrappedField")
  void requestMissingWrappedFieldIsBadRequest(
      String operation, Consumer<PolarisServiceImpl> call, String missingField) {
    assertThatThrownBy(() -> call.accept(polarisService))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining(missingField);
  }

  static Stream<Arguments> requestsMissingWrappedField() {
    return Stream.of(
        arguments(
            "createPrincipal",
            (Consumer<PolarisServiceImpl>)
                service ->
                    service.createPrincipal(new CreatePrincipalRequest(null, null), null, null),
            "principal"),
        arguments(
            "createPrincipalRole",
            (Consumer<PolarisServiceImpl>)
                service ->
                    service.createPrincipalRole(new CreatePrincipalRoleRequest(null), null, null),
            "principalRole"),
        arguments(
            "createCatalogRole",
            (Consumer<PolarisServiceImpl>)
                service ->
                    service.createCatalogRole(
                        "cat", new CreateCatalogRoleRequest(null), null, null),
            "catalogRole"),
        arguments(
            "assignPrincipalRole",
            (Consumer<PolarisServiceImpl>)
                service ->
                    service.assignPrincipalRole(
                        "principal", new GrantPrincipalRoleRequest(null), null, null),
            "principalRole"),
        arguments(
            "assignCatalogRoleToPrincipalRole",
            (Consumer<PolarisServiceImpl>)
                service ->
                    service.assignCatalogRoleToPrincipalRole(
                        "principalRole", "cat", new GrantCatalogRoleRequest(null), null, null),
            "catalogRole"),
        arguments(
            "addGrantToCatalogRole",
            (Consumer<PolarisServiceImpl>)
                service ->
                    service.addGrantToCatalogRole(
                        "cat", "catalogRole", new AddGrantRequest(null), null, null),
            "grant"),
        arguments(
            "revokeGrantFromCatalogRole",
            (Consumer<PolarisServiceImpl>)
                service ->
                    service.revokeGrantFromCatalogRole(
                        "cat", "catalogRole", null, new RevokeGrantRequest(null), null, null),
            "grant"));
  }

  @Test
  void testValidateExternalCatalog_InternalCatalog() {
    StorageConfigInfo storageConfig =
        FileStorageConfigInfo.builder(StorageConfigInfo.StorageTypeEnum.FILE)
            .setAllowedLocations(List.of("file://tmp"))
            .build();

    PolarisCatalog internalCatalog =
        PolarisCatalog.builder()
            .setType(Catalog.TypeEnum.INTERNAL)
            .setName("test-catalog")
            .setProperties(new CatalogProperties("file://tmp"))
            .setStorageConfigInfo(storageConfig)
            .build();

    assertThatCode(() -> invokeValidateExternalCatalog(adminService, internalCatalog))
        .doesNotThrowAnyException();
  }

  @Test
  void testValidateExternalCatalog_LegacyExternalCatalog() {
    StorageConfigInfo storageConfig =
        FileStorageConfigInfo.builder(StorageConfigInfo.StorageTypeEnum.FILE)
            .setAllowedLocations(List.of("file://tmp"))
            .build();
    ExternalCatalog externalCatalog =
        ExternalCatalog.builder()
            .setType(Catalog.TypeEnum.EXTERNAL)
            .setName("test-catalog")
            .setProperties(new CatalogProperties("file://tmp"))
            .setStorageConfigInfo(storageConfig)
            .setConnectionConfigInfo(null)
            .build();

    assertThatCode(() -> invokeValidateExternalCatalog(adminService, externalCatalog))
        .doesNotThrowAnyException();
  }

  @Test
  void testValidateExternalCatalog_SupportedExternalCatalog() {
    StorageConfigInfo storageConfig =
        FileStorageConfigInfo.builder(StorageConfigInfo.StorageTypeEnum.FILE)
            .setAllowedLocations(List.of("file://tmp"))
            .build();

    ConnectionConfigInfo connectionConfigInfo = Mockito.mock(ConnectionConfigInfo.class);
    AuthenticationParameters authenticationParameters =
        Mockito.mock(AuthenticationParameters.class);
    when(connectionConfigInfo.getConnectionType())
        .thenReturn(ConnectionConfigInfo.ConnectionTypeEnum.ICEBERG_REST);
    when(connectionConfigInfo.getAuthenticationParameters()).thenReturn(authenticationParameters);
    when(authenticationParameters.getAuthenticationType())
        .thenReturn(AuthenticationParameters.AuthenticationTypeEnum.OAUTH);

    ExternalCatalog externalCatalog =
        ExternalCatalog.builder()
            .setType(Catalog.TypeEnum.EXTERNAL)
            .setName("test-catalog")
            .setProperties(new CatalogProperties("file://tmp"))
            .setStorageConfigInfo(storageConfig)
            .setConnectionConfigInfo(connectionConfigInfo)
            .build();

    assertThatCode(() -> invokeValidateExternalCatalog(adminService, externalCatalog))
        .doesNotThrowAnyException();
  }

  @Test
  void testValidateExternalCatalog_UnsupportedConnectionType() {
    StorageConfigInfo storageConfig =
        FileStorageConfigInfo.builder(StorageConfigInfo.StorageTypeEnum.FILE)
            .setAllowedLocations(List.of("file://tmp"))
            .build();

    ConnectionConfigInfo connectionConfigInfo = Mockito.mock(ConnectionConfigInfo.class);
    AuthenticationParameters authenticationParameters =
        Mockito.mock(AuthenticationParameters.class);
    when(connectionConfigInfo.getConnectionType())
        .thenReturn(ConnectionConfigInfo.ConnectionTypeEnum.HADOOP);
    when(connectionConfigInfo.getAuthenticationParameters()).thenReturn(authenticationParameters);
    when(authenticationParameters.getAuthenticationType())
        .thenReturn(AuthenticationParameters.AuthenticationTypeEnum.OAUTH);

    ExternalCatalog externalCatalog =
        ExternalCatalog.builder()
            .setType(Catalog.TypeEnum.EXTERNAL)
            .setName("test-catalog")
            .setProperties(new CatalogProperties("file://tmp"))
            .setStorageConfigInfo(storageConfig)
            .setConnectionConfigInfo(connectionConfigInfo)
            .build();

    assertThatThrownBy(() -> invokeValidateExternalCatalog(adminService, externalCatalog))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Unsupported connection type: HADOOP");
  }

  @Test
  void testValidateExternalCatalog_UnsupportedAuthenticationType() {
    StorageConfigInfo storageConfig =
        FileStorageConfigInfo.builder(StorageConfigInfo.StorageTypeEnum.FILE)
            .setAllowedLocations(List.of("file://tmp"))
            .build();

    ConnectionConfigInfo connectionConfigInfo = Mockito.mock(ConnectionConfigInfo.class);
    AuthenticationParameters authenticationParameters =
        Mockito.mock(AuthenticationParameters.class);
    when(connectionConfigInfo.getConnectionType())
        .thenReturn(ConnectionConfigInfo.ConnectionTypeEnum.ICEBERG_REST);
    when(connectionConfigInfo.getAuthenticationParameters()).thenReturn(authenticationParameters);
    when(authenticationParameters.getAuthenticationType())
        .thenReturn(AuthenticationParameters.AuthenticationTypeEnum.BEARER);

    ExternalCatalog externalCatalog =
        ExternalCatalog.builder()
            .setType(Catalog.TypeEnum.EXTERNAL)
            .setName("test-catalog")
            .setProperties(new CatalogProperties("file://tmp"))
            .setStorageConfigInfo(storageConfig)
            .setConnectionConfigInfo(connectionConfigInfo)
            .build();

    assertThatThrownBy(() -> invokeValidateExternalCatalog(adminService, externalCatalog))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Unsupported authentication type: BEARER");
  }

  @Test
  void testValidateExternalCatalog_MissingAuthenticationParameters() {
    StorageConfigInfo storageConfig =
        FileStorageConfigInfo.builder(StorageConfigInfo.StorageTypeEnum.FILE)
            .setAllowedLocations(List.of("file://tmp"))
            .build();

    ConnectionConfigInfo connectionConfigInfo = Mockito.mock(ConnectionConfigInfo.class);
    when(connectionConfigInfo.getConnectionType())
        .thenReturn(ConnectionConfigInfo.ConnectionTypeEnum.ICEBERG_REST);
    when(connectionConfigInfo.getAuthenticationParameters()).thenReturn(null);

    ExternalCatalog externalCatalog =
        ExternalCatalog.builder()
            .setType(Catalog.TypeEnum.EXTERNAL)
            .setName("test-catalog")
            .setProperties(new CatalogProperties("file://tmp"))
            .setStorageConfigInfo(storageConfig)
            .setConnectionConfigInfo(connectionConfigInfo)
            .build();

    assertThatThrownBy(() -> invokeValidateExternalCatalog(adminService, externalCatalog))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("authenticationParameters is required for an external catalog");
  }

  @Test
  void testValidateExternalCatalog_SigV4Allowed() {
    when(realmConfig.getConfig(
            FeatureConfiguration.SUPPORTED_EXTERNAL_CATALOG_AUTHENTICATION_TYPES))
        .thenReturn(List.of("SIGV4"));

    assertThatCode(() -> invokeValidateExternalCatalog(adminService, sigV4ExternalCatalog()))
        .doesNotThrowAnyException();
  }

  private ExternalCatalog sigV4ExternalCatalog() {
    StorageConfigInfo storageConfig =
        FileStorageConfigInfo.builder(StorageConfigInfo.StorageTypeEnum.FILE)
            .setAllowedLocations(List.of("file://tmp"))
            .build();
    SigV4AuthenticationParameters authenticationParameters =
        SigV4AuthenticationParameters.builder()
            .setAuthenticationType(AuthenticationParameters.AuthenticationTypeEnum.SIGV4)
            .setRoleArn("arn:aws:iam::123456789012:role/customer-role")
            .setSigningRegion("us-west-2")
            .build();
    ConnectionConfigInfo connectionConfigInfo = Mockito.mock(ConnectionConfigInfo.class);
    when(connectionConfigInfo.getConnectionType())
        .thenReturn(ConnectionConfigInfo.ConnectionTypeEnum.ICEBERG_REST);
    when(connectionConfigInfo.getAuthenticationParameters()).thenReturn(authenticationParameters);

    return ExternalCatalog.builder()
        .setType(Catalog.TypeEnum.EXTERNAL)
        .setName("test-catalog")
        .setProperties(new CatalogProperties("file://tmp"))
        .setStorageConfigInfo(storageConfig)
        .setConnectionConfigInfo(connectionConfigInfo)
        .build();
  }

  private void invokeValidateExternalCatalog(PolarisAdminService service, Catalog catalog)
      throws Exception {
    Method method =
        PolarisAdminService.class.getDeclaredMethod("validateExternalCatalog", Catalog.class);
    method.setAccessible(true);
    try {
      method.invoke(service, catalog);
    } catch (java.lang.reflect.InvocationTargetException e) {
      Throwable cause = e.getCause();
      if (cause instanceof Exception exception) {
        throw exception;
      } else {
        throw e;
      }
    }
  }
}
