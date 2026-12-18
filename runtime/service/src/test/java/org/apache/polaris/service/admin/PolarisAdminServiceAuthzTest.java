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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.polaris.core.admin.model.CreateCatalogRequest;
import org.apache.polaris.core.admin.model.FileStorageConfigInfo;
import org.apache.polaris.core.admin.model.ResetPrincipalRequest;
import org.apache.polaris.core.admin.model.StorageConfigInfo;
import org.apache.polaris.core.admin.model.UpdateCatalogRequest;
import org.apache.polaris.core.admin.model.UpdateCatalogRoleRequest;
import org.apache.polaris.core.admin.model.UpdatePrincipalRequest;
import org.apache.polaris.core.admin.model.UpdatePrincipalRoleRequest;
import org.apache.polaris.core.auth.PolarisPrincipal;
import org.apache.polaris.core.auth.PolarisPrincipalAttributes;
import org.apache.polaris.core.collection.ImmutableAttributeMap;
import org.apache.polaris.core.entity.CatalogEntity;
import org.apache.polaris.core.entity.CatalogRoleEntity;
import org.apache.polaris.core.entity.PolarisPrincipalSecrets;
import org.apache.polaris.core.entity.PolarisPrivilege;
import org.apache.polaris.core.entity.PrincipalEntity;
import org.apache.polaris.core.entity.PrincipalRoleEntity;
import org.apache.polaris.core.storage.aws.S3CredentialVendingMechanism;
import org.apache.polaris.service.Profiles;
import org.apache.polaris.service.storage.S3CredentialVendingMechanisms;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DynamicNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

@QuarkusTest
@TestProfile(Profiles.PolarisAuthzBaseProfile.class)
public class PolarisAdminServiceAuthzTest extends PolarisAuthzTestBase {
  private final S3CredentialVendingMechanism stsMechanism =
      Mockito.mock(S3CredentialVendingMechanism.class);
  private final S3CredentialVendingMechanisms vendingMechanisms =
      new S3CredentialVendingMechanisms(Map.of("STS", stsMechanism));

  private PolarisAdminService newTestAdminService() {
    final PolarisPrincipal authenticatedPrincipal =
        PolarisPrincipal.of(
            principalEntity.getName(),
            ImmutableAttributeMap.builder()
                .put(PolarisPrincipalAttributes.PRINCIPAL_ENTITY_ATTRIBUTE_KEY, principalEntity)
                .put(PolarisPrincipalAttributes.PRINCIPAL_ROLE_ALL_ATTRIBUTE_KEY, true)
                .build(),
            Set.of());
    return new PolarisAdminService(
        callContext,
        resolutionManifestFactory,
        metaStoreManager,
        userSecretsManager,
        serviceIdentityProvider,
        authenticatedPrincipal,
        polarisAuthorizer,
        reservedProperties,
        vendingMechanisms,
        new CatalogConfigValidators(List.of()));
  }

  private PolarisAdminService newTestAdminService(@Nullable String credentialsVersion) {
    ImmutableAttributeMap.Builder attributes =
        ImmutableAttributeMap.builder()
            .put(PolarisPrincipalAttributes.PRINCIPAL_ENTITY_ATTRIBUTE_KEY, principalEntity)
            .put(PolarisPrincipalAttributes.PRINCIPAL_ROLE_ALL_ATTRIBUTE_KEY, true);
    if (credentialsVersion != null) {
      attributes.put(
          PolarisPrincipalAttributes.CREDENTIALS_VERSION_ATTRIBUTE_KEY, credentialsVersion);
    }
    return PolarisAdminServiceTestSupport.newAdminService(
        callContext,
        resolutionManifestFactory,
        metaStoreManager,
        userSecretsManager,
        serviceIdentityProvider,
        PolarisPrincipal.of(principalEntity.getName(), attributes.build(), Set.of()),
        polarisAuthorizer,
        reservedProperties);
  }

  private PolarisAdminService newNarrowedScopeTestAdminService(String credentialsVersion) {
    ImmutableAttributeMap.Builder attributes =
        ImmutableAttributeMap.builder()
            .put(PolarisPrincipalAttributes.PRINCIPAL_ENTITY_ATTRIBUTE_KEY, principalEntity)
            .put(PolarisPrincipalAttributes.PRINCIPAL_ROLE_ALL_ATTRIBUTE_KEY, false)
            .put(PolarisPrincipalAttributes.CREDENTIALS_VERSION_ATTRIBUTE_KEY, credentialsVersion);
    return PolarisAdminServiceTestSupport.newAdminService(
        callContext,
        resolutionManifestFactory,
        metaStoreManager,
        userSecretsManager,
        serviceIdentityProvider,
        PolarisPrincipal.of(principalEntity.getName(), attributes.build(), Set.of()),
        polarisAuthorizer,
        reservedProperties);
  }

  private PolarisAdminService newExternalTestAdminService(String principalName) {
    final PolarisPrincipal externalPrincipal =
        PolarisPrincipal.of(
            principalName,
            ImmutableAttributeMap.builder()
                .put(PolarisPrincipalAttributes.EXTERNAL_PRINCIPAL_ATTRIBUTE_KEY, true)
                .build(),
            Set.of());
    return new PolarisAdminService(
        callContext,
        resolutionManifestFactory,
        metaStoreManager,
        userSecretsManager,
        serviceIdentityProvider,
        externalPrincipal,
        polarisAuthorizer,
        reservedProperties,
        vendingMechanisms,
        new CatalogConfigValidators(List.of()));
  }

  private PolarisAdminService newTestAdminService(Set<String> activatedPrincipalRoles) {
    final PolarisPrincipal authenticatedPrincipal =
        PolarisPrincipal.of(
            principalEntity.getName(),
            ImmutableAttributeMap.builder()
                .put(PolarisPrincipalAttributes.PRINCIPAL_ENTITY_ATTRIBUTE_KEY, principalEntity)
                .build(),
            activatedPrincipalRoles);
    return PolarisAdminServiceTestSupport.newAdminService(
        callContext,
        resolutionManifestFactory,
        metaStoreManager,
        userSecretsManager,
        serviceIdentityProvider,
        authenticatedPrincipal,
        polarisAuthorizer,
        reservedProperties);
  }

  @TestFactory
  Stream<DynamicNode> testListCatalogsPrivileges() {
    return authzTestsBuilder("listCatalogs")
        .action(() -> newTestAdminService().listCatalogs())
        .grantAction(privilege ->
            newRootAdminService()
                .grantPrivilegeOnRootContainerToPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .revokeAction(privilege ->
            newRootAdminService()
                .revokePrivilegeOnRootContainerFromPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .shouldPassWith(PolarisPrivilege.CATALOG_LIST)
        .shouldPassWith(PolarisPrivilege.CATALOG_CREATE)
        .shouldPassWith(PolarisPrivilege.CATALOG_FULL_METADATA)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_CONTENT)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_METADATA)
        .shouldPassWith(PolarisPrivilege.CATALOG_READ_PROPERTIES)
        .shouldPassWith(PolarisPrivilege.CATALOG_WRITE_PROPERTIES)
        .shouldPassWith(PolarisPrivilege.SERVICE_MANAGE_ACCESS)
        .createTests();
  }

  private CreateCatalogRequest newCatalogRequest() {
    String location = "file:///tmp/new_catalog";
    CatalogEntity newCatalog =
        new CatalogEntity.Builder()
            .setName("new_catalog")
            .setCatalogType("INTERNAL")
            .setDefaultBaseLocation(location)
            .setStorageConfigurationInfo(
                realmConfig,
                FileStorageConfigInfo.builder()
                    .setStorageType(StorageConfigInfo.StorageTypeEnum.FILE)
                    .setAllowedLocations(List.of(location))
                    .build())
            .build();
    return new CreateCatalogRequest(newCatalog.asCatalog(serviceIdentityProvider));
  }

  @TestFactory
  Stream<DynamicNode> testCreateCatalogPrivileges() {
    // Cleanup with PRINCIPAL_ROLE2
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnRootContainerToPrincipalRole(
                PRINCIPAL_ROLE2, PolarisPrivilege.CATALOG_DROP));
    final CreateCatalogRequest createRequest = newCatalogRequest();

    return authzTestsBuilder("createCatalog")
        .action(() -> newTestAdminService(Set.of(PRINCIPAL_ROLE1)).createCatalog(createRequest))
        .cleanupAction(
            () -> newTestAdminService(Set.of(PRINCIPAL_ROLE2)).deleteCatalog("new_catalog"))
        .grantAction(privilege ->
            newRootAdminService()
                .grantPrivilegeOnRootContainerToPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .revokeAction(privilege ->
            newRootAdminService()
                .revokePrivilegeOnRootContainerFromPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .shouldPassWith(PolarisPrivilege.CATALOG_CREATE)
        .shouldPassWith(PolarisPrivilege.CATALOG_FULL_METADATA)
        .shouldPassWith(PolarisPrivilege.SERVICE_MANAGE_ACCESS)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testGetCatalogPrivileges() {
    return authzTestsBuilder("getCatalog")
        .action(() -> newTestAdminService().getCatalog(CATALOG_NAME))
        .grantAction(privilege ->
            newRootAdminService()
                .grantPrivilegeOnRootContainerToPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .revokeAction(privilege ->
            newRootAdminService()
                .revokePrivilegeOnRootContainerFromPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .shouldPassWith(PolarisPrivilege.CATALOG_READ_PROPERTIES)
        .shouldPassWith(PolarisPrivilege.CATALOG_FULL_METADATA)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_CONTENT)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_METADATA)
        .shouldPassWith(PolarisPrivilege.CATALOG_WRITE_PROPERTIES)
        .shouldPassWith(PolarisPrivilege.SERVICE_MANAGE_ACCESS)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testUpdateCatalogPrivileges() {
    return authzTestsBuilder("updateCatalog")
        .action(() -> {
          // Use the test-permission admin service instead of the root adminService to also
          // perform the initial GET to illustrate that the actual user workflow for update
          // *must* also encompass GET privileges to be able to set entityVersion properly.
          UpdateCatalogRequest updateRequest =
              UpdateCatalogRequest.builder()
                  .setCurrentEntityVersion(
                      newTestAdminService().getCatalog(CATALOG_NAME).getEntityVersion())
                  .setProperties(Map.of("foo", Long.toString(System.currentTimeMillis())))
                  .build();
          newTestAdminService().updateCatalog(CATALOG_NAME, updateRequest);
        })
        .grantAction(privilege ->
            newRootAdminService()
                .grantPrivilegeOnRootContainerToPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .revokeAction(privilege ->
            newRootAdminService()
                .revokePrivilegeOnRootContainerFromPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .shouldPassWith(PolarisPrivilege.CATALOG_WRITE_PROPERTIES)
        .shouldPassWith(PolarisPrivilege.CATALOG_FULL_METADATA)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_CONTENT)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_METADATA)
        .shouldPassWith(PolarisPrivilege.SERVICE_MANAGE_ACCESS)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testDeleteCatalogPrivileges() {
    // Cleanup with PRINCIPAL_ROLE2
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnRootContainerToPrincipalRole(
                PRINCIPAL_ROLE2, PolarisPrivilege.CATALOG_CREATE));
    final CreateCatalogRequest createRequest = newCatalogRequest();
    newRootAdminService().createCatalog(createRequest);

    return authzTestsBuilder("deleteCatalog")
        .action(() -> newTestAdminService(Set.of(PRINCIPAL_ROLE1)).deleteCatalog("new_catalog"))
        .cleanupAction(
            () -> newTestAdminService(Set.of(PRINCIPAL_ROLE2)).createCatalog(createRequest))
        .grantAction(privilege ->
            newRootAdminService()
                .grantPrivilegeOnRootContainerToPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .revokeAction(privilege ->
            newRootAdminService()
                .revokePrivilegeOnRootContainerFromPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .shouldPassWith(PolarisPrivilege.CATALOG_DROP)
        .shouldPassWith(PolarisPrivilege.CATALOG_FULL_METADATA)
        .shouldPassWith(PolarisPrivilege.SERVICE_MANAGE_ACCESS)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testListPrincipalsPrivileges() {
    return authzTestsBuilder("listPrincipals")
        .action(() -> newTestAdminService().listPrincipals())
        .grantAction(privilege ->
            newRootAdminService()
                .grantPrivilegeOnRootContainerToPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .revokeAction(privilege ->
            newRootAdminService()
                .revokePrivilegeOnRootContainerFromPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .shouldPassWith(PolarisPrivilege.PRINCIPAL_LIST)
        .shouldPassWith(PolarisPrivilege.PRINCIPAL_CREATE)
        .shouldPassWith(PolarisPrivilege.PRINCIPAL_READ_PROPERTIES)
        .shouldPassWith(PolarisPrivilege.PRINCIPAL_WRITE_PROPERTIES)
        .shouldPassWith(PolarisPrivilege.PRINCIPAL_FULL_METADATA)
        .shouldPassWith(PolarisPrivilege.SERVICE_MANAGE_ACCESS)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testCreatePrincipalPrivileges() {
    // Cleanup with PRINCIPAL_ROLE2
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnRootContainerToPrincipalRole(
                PRINCIPAL_ROLE2, PolarisPrivilege.PRINCIPAL_DROP));
    final PrincipalEntity newPrincipal =
        new PrincipalEntity.Builder().setName("new_principal").build();

    return authzTestsBuilder("createPrincipal")
        .action(() -> newTestAdminService(Set.of(PRINCIPAL_ROLE1)).createPrincipal(newPrincipal))
        .cleanupAction(() ->
            newTestAdminService(Set.of(PRINCIPAL_ROLE2)).deletePrincipal(newPrincipal.getName()))
        .grantAction(privilege ->
            newRootAdminService()
                .grantPrivilegeOnRootContainerToPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .revokeAction(privilege ->
            newRootAdminService()
                .revokePrivilegeOnRootContainerFromPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .shouldPassWith(PolarisPrivilege.PRINCIPAL_CREATE)
        .shouldPassWith(PolarisPrivilege.PRINCIPAL_FULL_METADATA)
        .shouldPassWith(PolarisPrivilege.SERVICE_MANAGE_ACCESS)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testGetPrincipalPrivileges() {
    return authzTestsBuilder("getPrincipal")
        .action(() -> newTestAdminService().getPrincipal(PRINCIPAL_NAME))
        .grantAction(privilege ->
            newRootAdminService()
                .grantPrivilegeOnRootContainerToPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .revokeAction(privilege ->
            newRootAdminService()
                .revokePrivilegeOnRootContainerFromPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .shouldPassWith(PolarisPrivilege.PRINCIPAL_READ_PROPERTIES)
        .shouldPassWith(PolarisPrivilege.PRINCIPAL_WRITE_PROPERTIES)
        .shouldPassWith(PolarisPrivilege.PRINCIPAL_FULL_METADATA)
        .shouldPassWith(PolarisPrivilege.SERVICE_MANAGE_ACCESS)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testUpdatePrincipalPrivileges() {
    return authzTestsBuilder("updatePrincipal")
        .action(() -> {
          // Use the test-permission admin service instead of the root adminService to also
          // perform the initial GET to illustrate that the actual user workflow for update
          // *must* also encompass GET privileges to be able to set entityVersion properly.
          UpdatePrincipalRequest updateRequest =
              UpdatePrincipalRequest.builder()
                  .setCurrentEntityVersion(
                      newTestAdminService().getPrincipal(PRINCIPAL_NAME).getEntityVersion())
                  .setProperties(Map.of("foo", Long.toString(System.currentTimeMillis())))
                  .build();
          newTestAdminService().updatePrincipal(PRINCIPAL_NAME, updateRequest);
        })
        .grantAction(privilege ->
            newRootAdminService()
                .grantPrivilegeOnRootContainerToPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .revokeAction(privilege ->
            newRootAdminService()
                .revokePrivilegeOnRootContainerFromPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .shouldPassWith(PolarisPrivilege.PRINCIPAL_WRITE_PROPERTIES)
        .shouldPassWith(PolarisPrivilege.PRINCIPAL_FULL_METADATA)
        .shouldPassWith(PolarisPrivilege.SERVICE_MANAGE_ACCESS)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testDeletePrincipalPrivileges() {
    // Cleanup with PRINCIPAL_ROLE2
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnRootContainerToPrincipalRole(
                PRINCIPAL_ROLE2, PolarisPrivilege.PRINCIPAL_CREATE));
    final PrincipalEntity newPrincipal =
        new PrincipalEntity.Builder().setName("new_principal").build();
    newRootAdminService().createPrincipal(newPrincipal);

    return authzTestsBuilder("deletePrincipal")
        .action(() ->
            newTestAdminService(Set.of(PRINCIPAL_ROLE1)).deletePrincipal(newPrincipal.getName()))
        .cleanupAction(
            () -> newTestAdminService(Set.of(PRINCIPAL_ROLE2)).createPrincipal(newPrincipal))
        .grantAction(privilege ->
            newRootAdminService()
                .grantPrivilegeOnRootContainerToPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .revokeAction(privilege ->
            newRootAdminService()
                .revokePrivilegeOnRootContainerFromPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .shouldPassWith(PolarisPrivilege.PRINCIPAL_DROP)
        .shouldPassWith(PolarisPrivilege.PRINCIPAL_FULL_METADATA)
        .shouldPassWith(PolarisPrivilege.SERVICE_MANAGE_ACCESS)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testListPrincipalRolesPrivileges() {
    return authzTestsBuilder("listPrincipalRoles")
        .action(() -> newTestAdminService().listPrincipalRoles())
        .grantAction(privilege ->
            newRootAdminService()
                .grantPrivilegeOnRootContainerToPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .revokeAction(privilege ->
            newRootAdminService()
                .revokePrivilegeOnRootContainerFromPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .shouldPassWith(PolarisPrivilege.PRINCIPAL_ROLE_LIST)
        .shouldPassWith(PolarisPrivilege.PRINCIPAL_ROLE_CREATE)
        .shouldPassWith(PolarisPrivilege.PRINCIPAL_ROLE_READ_PROPERTIES)
        .shouldPassWith(PolarisPrivilege.PRINCIPAL_ROLE_WRITE_PROPERTIES)
        .shouldPassWith(PolarisPrivilege.PRINCIPAL_ROLE_FULL_METADATA)
        .shouldPassWith(PolarisPrivilege.SERVICE_MANAGE_ACCESS)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testCreatePrincipalRolePrivileges() {
    // Cleanup with PRINCIPAL_ROLE2
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnRootContainerToPrincipalRole(
                PRINCIPAL_ROLE2, PolarisPrivilege.PRINCIPAL_ROLE_DROP));
    final PrincipalRoleEntity newPrincipalRole =
        new PrincipalRoleEntity.Builder().setName("new_principal_role").build();

    return authzTestsBuilder("createPrincipalRole")
        .action(() ->
            newTestAdminService(Set.of(PRINCIPAL_ROLE1)).createPrincipalRole(newPrincipalRole))
        .cleanupAction(() ->
            newTestAdminService(Set.of(PRINCIPAL_ROLE2))
                .deletePrincipalRole(newPrincipalRole.getName()))
        .grantAction(privilege ->
            newRootAdminService()
                .grantPrivilegeOnRootContainerToPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .revokeAction(privilege ->
            newRootAdminService()
                .revokePrivilegeOnRootContainerFromPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .shouldPassWith(PolarisPrivilege.PRINCIPAL_ROLE_CREATE)
        .shouldPassWith(PolarisPrivilege.PRINCIPAL_ROLE_FULL_METADATA)
        .shouldPassWith(PolarisPrivilege.SERVICE_MANAGE_ACCESS)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testGetPrincipalRolePrivileges() {
    return authzTestsBuilder("getPrincipalRole")
        .action(() -> newTestAdminService().getPrincipalRole(PRINCIPAL_ROLE2))
        .grantAction(privilege ->
            newRootAdminService()
                .grantPrivilegeOnRootContainerToPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .revokeAction(privilege ->
            newRootAdminService()
                .revokePrivilegeOnRootContainerFromPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .shouldPassWith(PolarisPrivilege.PRINCIPAL_ROLE_READ_PROPERTIES)
        .shouldPassWith(PolarisPrivilege.PRINCIPAL_ROLE_WRITE_PROPERTIES)
        .shouldPassWith(PolarisPrivilege.PRINCIPAL_ROLE_FULL_METADATA)
        .shouldPassWith(PolarisPrivilege.SERVICE_MANAGE_ACCESS)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testUpdatePrincipalRolePrivileges() {
    return authzTestsBuilder("updatePrincipalRole")
        .action(() -> {
          // Use the test-permission admin service instead of the root adminService to also
          // perform the initial GET to illustrate that the actual user workflow for update
          // *must* also encompass GET privileges to be able to set entityVersion properly.
          UpdatePrincipalRoleRequest updateRequest =
              UpdatePrincipalRoleRequest.builder()
                  .setCurrentEntityVersion(
                      newTestAdminService().getPrincipalRole(PRINCIPAL_ROLE2).getEntityVersion())
                  .setProperties(Map.of("foo", Long.toString(System.currentTimeMillis())))
                  .build();
          newTestAdminService().updatePrincipalRole(PRINCIPAL_ROLE2, updateRequest);
        })
        .grantAction(privilege ->
            newRootAdminService()
                .grantPrivilegeOnRootContainerToPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .revokeAction(privilege ->
            newRootAdminService()
                .revokePrivilegeOnRootContainerFromPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .shouldPassWith(PolarisPrivilege.PRINCIPAL_ROLE_WRITE_PROPERTIES)
        .shouldPassWith(PolarisPrivilege.PRINCIPAL_ROLE_FULL_METADATA)
        .shouldPassWith(PolarisPrivilege.SERVICE_MANAGE_ACCESS)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testDeletePrincipalRolePrivileges() {
    // Cleanup with PRINCIPAL_ROLE2
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnRootContainerToPrincipalRole(
                PRINCIPAL_ROLE2, PolarisPrivilege.PRINCIPAL_ROLE_CREATE));
    final PrincipalRoleEntity newPrincipalRole =
        new PrincipalRoleEntity.Builder().setName("new_principal_role").build();
    newRootAdminService().createPrincipalRole(newPrincipalRole);

    return authzTestsBuilder("deletePrincipalRole")
        .action(() ->
            newTestAdminService(Set.of(PRINCIPAL_ROLE1))
                .deletePrincipalRole(newPrincipalRole.getName()))
        .cleanupAction(() ->
            newTestAdminService(Set.of(PRINCIPAL_ROLE2)).createPrincipalRole(newPrincipalRole))
        .grantAction(privilege ->
            newRootAdminService()
                .grantPrivilegeOnRootContainerToPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .revokeAction(privilege ->
            newRootAdminService()
                .revokePrivilegeOnRootContainerFromPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .shouldPassWith(PolarisPrivilege.PRINCIPAL_ROLE_DROP)
        .shouldPassWith(PolarisPrivilege.PRINCIPAL_ROLE_FULL_METADATA)
        .shouldPassWith(PolarisPrivilege.SERVICE_MANAGE_ACCESS)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testListCatalogRolesPrivileges() {
    return authzTestsBuilder("listCatalogRoles")
        .action(() -> newTestAdminService().listCatalogRoles(CATALOG_NAME))
        .shouldPassWith(PolarisPrivilege.CATALOG_ROLE_LIST)
        .shouldPassWith(PolarisPrivilege.CATALOG_ROLE_CREATE)
        .shouldPassWith(PolarisPrivilege.CATALOG_ROLE_READ_PROPERTIES)
        .shouldPassWith(PolarisPrivilege.CATALOG_ROLE_WRITE_PROPERTIES)
        .shouldPassWith(PolarisPrivilege.CATALOG_ROLE_FULL_METADATA)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_ACCESS)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testCreateCatalogRolePrivileges() {
    // Cleanup with CATALOG_ROLE2
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnCatalogToRole(
                CATALOG_NAME, CATALOG_ROLE2, PolarisPrivilege.CATALOG_ROLE_DROP));
    final CatalogRoleEntity newCatalogRole =
        new CatalogRoleEntity.Builder().setName("new_catalog_role").build();

    return authzTestsBuilder("createCatalogRole")
        .action(() ->
            newTestAdminService(Set.of(PRINCIPAL_ROLE1))
                .createCatalogRole(CATALOG_NAME, newCatalogRole))
        .cleanupAction(() ->
            newTestAdminService(Set.of(PRINCIPAL_ROLE2))
                .deleteCatalogRole(CATALOG_NAME, newCatalogRole.getName()))
        .shouldPassWith(PolarisPrivilege.CATALOG_ROLE_CREATE)
        .shouldPassWith(PolarisPrivilege.CATALOG_ROLE_FULL_METADATA)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_ACCESS)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testGetCatalogRolePrivileges() {
    return authzTestsBuilder("getCatalogRole")
        .action(() -> newTestAdminService().getCatalogRole(CATALOG_NAME, CATALOG_ROLE2))
        .shouldPassWith(PolarisPrivilege.CATALOG_ROLE_READ_PROPERTIES)
        .shouldPassWith(PolarisPrivilege.CATALOG_ROLE_WRITE_PROPERTIES)
        .shouldPassWith(PolarisPrivilege.CATALOG_ROLE_FULL_METADATA)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_ACCESS)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testUpdateCatalogRolePrivileges() {
    return authzTestsBuilder("updateCatalogRole")
        .action(() -> {
          // Use the test-permission admin service instead of the root adminService to also
          // perform the initial GET to illustrate that the actual user workflow for update
          // *must* also encompass GET privileges to be able to set entityVersion properly.
          UpdateCatalogRoleRequest updateRequest =
              UpdateCatalogRoleRequest.builder()
                  .setCurrentEntityVersion(
                      newTestAdminService()
                          .getCatalogRole(CATALOG_NAME, CATALOG_ROLE2)
                          .getEntityVersion())
                  .setProperties(Map.of("foo", Long.toString(System.currentTimeMillis())))
                  .build();
          newTestAdminService().updateCatalogRole(CATALOG_NAME, CATALOG_ROLE2, updateRequest);
        })
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_ACCESS)
        .shouldPassWith(PolarisPrivilege.CATALOG_ROLE_WRITE_PROPERTIES)
        .shouldPassWith(PolarisPrivilege.CATALOG_ROLE_FULL_METADATA)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testDeleteCatalogRolePrivileges() {
    // Cleanup with CATALOG_ROLE2
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnCatalogToRole(
                CATALOG_NAME, CATALOG_ROLE2, PolarisPrivilege.CATALOG_ROLE_CREATE));
    final CatalogRoleEntity newCatalogRole =
        new CatalogRoleEntity.Builder().setName("new_catalog_role").build();
    newRootAdminService().createCatalogRole(CATALOG_NAME, newCatalogRole);

    return authzTestsBuilder("deleteCatalogRole")
        .action(() ->
            newTestAdminService(Set.of(PRINCIPAL_ROLE1))
                .deleteCatalogRole(CATALOG_NAME, newCatalogRole.getName()))
        .cleanupAction(() ->
            newTestAdminService(Set.of(PRINCIPAL_ROLE2))
                .createCatalogRole(CATALOG_NAME, newCatalogRole))
        .shouldPassWith(PolarisPrivilege.CATALOG_ROLE_DROP)
        .shouldPassWith(PolarisPrivilege.CATALOG_ROLE_FULL_METADATA)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_ACCESS)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testAssignPrincipalRolePrivileges() {
    newRootAdminService()
        .createPrincipal(new PrincipalEntity.Builder().setName("newprincipal").build());

    // Assign only requires privileges on the securable.
    return authzTestsBuilder("assignPrincipalRole")
        .action(() ->
            newTestAdminService(Set.of(PRINCIPAL_ROLE1))
                .assignPrincipalRole("newprincipal", PRINCIPAL_ROLE2))
        .grantAction(privilege ->
            newRootAdminService()
                .grantPrivilegeOnRootContainerToPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .revokeAction(privilege ->
            newRootAdminService()
                .revokePrivilegeOnRootContainerFromPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .shouldPassWith(PolarisPrivilege.PRINCIPAL_ROLE_MANAGE_GRANTS_ON_SECURABLE)
        .shouldPassWith(PolarisPrivilege.SERVICE_MANAGE_ACCESS)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testRevokePrincipalRolePrivileges() {
    newRootAdminService()
        .createPrincipal(new PrincipalEntity.Builder().setName("newprincipal").build());

    // Revoke requires privileges both on the "securable" (PrincipalRole) as well as the "grantee"
    // (Principal).
    return authzTestsBuilder("revokePrincipalRole")
        .action(() ->
            newTestAdminService(Set.of(PRINCIPAL_ROLE1))
                .revokePrincipalRole("newprincipal", PRINCIPAL_ROLE2))
        .grantAction(privilege ->
            newRootAdminService()
                .grantPrivilegeOnRootContainerToPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .revokeAction(privilege ->
            newRootAdminService()
                .revokePrivilegeOnRootContainerFromPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .shouldPassWith(PolarisPrivilege.SERVICE_MANAGE_ACCESS)
        .shouldPassWith(
            PolarisPrivilege.PRINCIPAL_ROLE_MANAGE_GRANTS_ON_SECURABLE,
            PolarisPrivilege.PRINCIPAL_MANAGE_GRANTS_FOR_GRANTEE)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testAssignCatalogRoleToPrincipalRolePrivileges() {
    // Assign only requires privileges on the securable.
    return authzTestsBuilder("assignCatalogRoleToPrincipalRole")
        .action(() ->
            newTestAdminService(Set.of(PRINCIPAL_ROLE1))
                .assignCatalogRoleToPrincipalRole(PRINCIPAL_ROLE2, CATALOG_NAME, CATALOG_ROLE1))
        .grantAction(privilege ->
            newRootAdminService()
                .grantPrivilegeOnRootContainerToPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .revokeAction(privilege ->
            newRootAdminService()
                .revokePrivilegeOnRootContainerFromPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .shouldPassWith(PolarisPrivilege.CATALOG_ROLE_MANAGE_GRANTS_ON_SECURABLE)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_ACCESS)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testRevokeCatalogRoleFromPrincipalRolePrivileges() {
    // Revoke only requires privileges on the securable (CatalogRole).
    return authzTestsBuilder("revokeCatalogRoleFromPrincipalRole")
        .action(() ->
            newTestAdminService(Set.of(PRINCIPAL_ROLE1))
                .revokeCatalogRoleFromPrincipalRole(PRINCIPAL_ROLE2, CATALOG_NAME, CATALOG_ROLE1))
        .grantAction(privilege ->
            newRootAdminService()
                .grantPrivilegeOnRootContainerToPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .revokeAction(privilege ->
            newRootAdminService()
                .revokePrivilegeOnRootContainerFromPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .shouldPassWith(PolarisPrivilege.CATALOG_ROLE_MANAGE_GRANTS_ON_SECURABLE)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_ACCESS)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testListAssigneePrincipalRolesForCatalogRolePrivileges() {
    return authzTestsBuilder("listAssigneePrincipalRolesForCatalogRole")
        .action(() ->
            newTestAdminService(Set.of(PRINCIPAL_ROLE1))
                .listAssigneePrincipalRolesForCatalogRole(CATALOG_NAME, CATALOG_ROLE2))
        .grantAction(privilege ->
            newRootAdminService()
                .grantPrivilegeOnCatalogToRole(CATALOG_NAME, CATALOG_ROLE1, privilege))
        .revokeAction(privilege ->
            newRootAdminService()
                .revokePrivilegeOnCatalogFromRole(CATALOG_NAME, CATALOG_ROLE1, privilege))
        .shouldPassWith(PolarisPrivilege.CATALOG_ROLE_LIST_GRANTS)
        .shouldPassWith(PolarisPrivilege.CATALOG_ROLE_MANAGE_GRANTS_ON_SECURABLE)
        .shouldPassWith(PolarisPrivilege.CATALOG_ROLE_MANAGE_GRANTS_FOR_GRANTEE)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_ACCESS)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testListGrantsForCatalogRolePrivileges() {
    return authzTestsBuilder("listGrantsForCatalogRole")
        .action(() ->
            newTestAdminService(Set.of(PRINCIPAL_ROLE1))
                .listGrantsForCatalogRole(CATALOG_NAME, CATALOG_ROLE2))
        .grantAction(privilege ->
            newRootAdminService()
                .grantPrivilegeOnCatalogToRole(CATALOG_NAME, CATALOG_ROLE1, privilege))
        .revokeAction(privilege ->
            newRootAdminService()
                .revokePrivilegeOnCatalogFromRole(CATALOG_NAME, CATALOG_ROLE1, privilege))
        .shouldPassWith(PolarisPrivilege.CATALOG_ROLE_LIST_GRANTS)
        .shouldPassWith(PolarisPrivilege.CATALOG_ROLE_MANAGE_GRANTS_ON_SECURABLE)
        .shouldPassWith(PolarisPrivilege.CATALOG_ROLE_MANAGE_GRANTS_FOR_GRANTEE)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_ACCESS)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testGrantPrivilegeOnRootContainerToPrincipalRolePrivileges() {
    return authzTestsBuilder("grantPrivilegeOnRootContainerToPrincipalRole")
        .action(() ->
            newTestAdminService(Set.of(PRINCIPAL_ROLE1))
                .grantPrivilegeOnRootContainerToPrincipalRole(
                    PRINCIPAL_ROLE2, PolarisPrivilege.SERVICE_MANAGE_ACCESS))
        .grantAction(privilege ->
            newRootAdminService()
                .grantPrivilegeOnRootContainerToPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .revokeAction(privilege ->
            newRootAdminService()
                .revokePrivilegeOnRootContainerFromPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .shouldPassWith(PolarisPrivilege.SERVICE_MANAGE_ACCESS)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testRevokePrivilegeOnRootContainerFromPrincipalRolePrivileges() {
    return authzTestsBuilder("revokePrivilegeOnRootContainerFromPrincipalRole")
        .action(() ->
            newTestAdminService(Set.of(PRINCIPAL_ROLE1))
                .revokePrivilegeOnRootContainerFromPrincipalRole(
                    PRINCIPAL_ROLE2, PolarisPrivilege.SERVICE_MANAGE_ACCESS))
        .grantAction(privilege ->
            newRootAdminService()
                .grantPrivilegeOnRootContainerToPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .revokeAction(privilege ->
            newRootAdminService()
                .revokePrivilegeOnRootContainerFromPrincipalRole(PRINCIPAL_ROLE1, privilege))
        .shouldPassWith(PolarisPrivilege.SERVICE_MANAGE_ACCESS)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testGrantPrivilegeOnCatalogToRolePrivileges() {
    return authzTestsBuilder("grantPrivilegeOnCatalogToRole")
        .action(() ->
            newTestAdminService(Set.of(PRINCIPAL_ROLE1))
                .grantPrivilegeOnCatalogToRole(
                    CATALOG_NAME, CATALOG_ROLE2, PolarisPrivilege.CATALOG_MANAGE_ACCESS))
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_GRANTS_ON_SECURABLE)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_ACCESS)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testRevokePrivilegeOnCatalogFromRolePrivileges() {
    return authzTestsBuilder("revokePrivilegeOnCatalogFromRole")
        .action(() ->
            newTestAdminService(Set.of(PRINCIPAL_ROLE1))
                .revokePrivilegeOnCatalogFromRole(
                    CATALOG_NAME, CATALOG_ROLE2, PolarisPrivilege.CATALOG_MANAGE_ACCESS))
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_ACCESS)
        .shouldPassWith(
            PolarisPrivilege.CATALOG_MANAGE_GRANTS_ON_SECURABLE,
            PolarisPrivilege.CATALOG_ROLE_MANAGE_GRANTS_FOR_GRANTEE)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testGrantPrivilegeOnNamespaceToRolePrivileges() {
    return Stream.of(CATALOG_NAME, FEDERATED_CATALOG_NAME)
        .flatMap(catalogName ->
            authzTestsBuilder("grantPrivilegeOnNamespaceToRole[" + catalogName + "]")
                .action(() ->
                    newTestAdminService(Set.of(PRINCIPAL_ROLE1))
                        .grantPrivilegeOnNamespaceToRole(
                            catalogName,
                            CATALOG_ROLE2,
                            NS1,
                            PolarisPrivilege.CATALOG_MANAGE_ACCESS))
                .grantAction(privilege ->
                    newRootAdminService()
                        .grantPrivilegeOnCatalogToRole(catalogName, CATALOG_ROLE1, privilege))
                .revokeAction(privilege ->
                    newRootAdminService()
                        .revokePrivilegeOnCatalogFromRole(catalogName, CATALOG_ROLE1, privilege))
                .shouldPassWith(PolarisPrivilege.NAMESPACE_MANAGE_GRANTS_ON_SECURABLE)
                .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_ACCESS)
                .createTests());
  }

  @TestFactory
  Stream<DynamicNode>
      testGrantPrivilegeOnNamespaceToRoleSufficientPrivileges_FederationNestedNamespace() {
    return authzTestsBuilder("grantPrivilegeOnNamespaceToRole_FederationNestedNamespace")
        .action(() ->
            newTestAdminService(Set.of(PRINCIPAL_ROLE1))
                .grantPrivilegeOnNamespaceToRole(
                    FEDERATED_CATALOG_NAME,
                    CATALOG_ROLE2,
                    NS1AA,
                    PolarisPrivilege.CATALOG_MANAGE_ACCESS))
        .grantAction(privilege ->
            newRootAdminService()
                .grantPrivilegeOnCatalogToRole(FEDERATED_CATALOG_NAME, CATALOG_ROLE1, privilege))
        .revokeAction(privilege ->
            newRootAdminService()
                .revokePrivilegeOnCatalogFromRole(FEDERATED_CATALOG_NAME, CATALOG_ROLE1, privilege))
        .shouldPassWith(PolarisPrivilege.NAMESPACE_MANAGE_GRANTS_ON_SECURABLE)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_ACCESS)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testRevokePrivilegeOnNamespaceFromRolePrivileges() {
    return authzTestsBuilder("revokePrivilegeOnNamespaceFromRole")
        .action(() ->
            newTestAdminService(Set.of(PRINCIPAL_ROLE1))
                .revokePrivilegeOnNamespaceFromRole(
                    CATALOG_NAME, CATALOG_ROLE2, NS1, PolarisPrivilege.CATALOG_MANAGE_ACCESS))
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_ACCESS)
        .shouldPassWith(
            PolarisPrivilege.NAMESPACE_MANAGE_GRANTS_ON_SECURABLE,
            PolarisPrivilege.CATALOG_ROLE_MANAGE_GRANTS_FOR_GRANTEE)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testGrantPrivilegeOnTableToRolePrivileges() {
    return Stream.of(CATALOG_NAME, FEDERATED_CATALOG_NAME)
        .flatMap(catalogName ->
            authzTestsBuilder("grantPrivilegeOnTableToRole[" + catalogName + "]")
                .action(() ->
                    newTestAdminService(Set.of(PRINCIPAL_ROLE1))
                        .grantPrivilegeOnTableToRole(
                            catalogName,
                            CATALOG_ROLE2,
                            TABLE_NS1_1,
                            PolarisPrivilege.CATALOG_MANAGE_ACCESS))
                .grantAction(privilege ->
                    newRootAdminService()
                        .grantPrivilegeOnCatalogToRole(catalogName, CATALOG_ROLE1, privilege))
                .revokeAction(privilege ->
                    newRootAdminService()
                        .revokePrivilegeOnCatalogFromRole(catalogName, CATALOG_ROLE1, privilege))
                .shouldPassWith(PolarisPrivilege.TABLE_MANAGE_GRANTS_ON_SECURABLE)
                .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_ACCESS)
                .createTests());
  }

  @TestFactory
  Stream<DynamicNode> testRevokePrivilegeOnTableFromRolePrivileges() {
    return authzTestsBuilder("revokePrivilegeOnTableFromRole")
        .action(() ->
            newTestAdminService(Set.of(PRINCIPAL_ROLE1))
                .revokePrivilegeOnTableFromRole(
                    CATALOG_NAME,
                    CATALOG_ROLE2,
                    TABLE_NS1_1,
                    PolarisPrivilege.CATALOG_MANAGE_ACCESS))
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_ACCESS)
        .shouldPassWith(
            PolarisPrivilege.TABLE_MANAGE_GRANTS_ON_SECURABLE,
            PolarisPrivilege.CATALOG_ROLE_MANAGE_GRANTS_FOR_GRANTEE)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testGrantPrivilegeOnViewToRolePrivileges() {
    return authzTestsBuilder("grantPrivilegeOnViewToRole")
        .action(() ->
            newTestAdminService(Set.of(PRINCIPAL_ROLE1))
                .grantPrivilegeOnViewToRole(
                    CATALOG_NAME,
                    CATALOG_ROLE2,
                    VIEW_NS1_1,
                    PolarisPrivilege.CATALOG_MANAGE_ACCESS))
        .shouldPassWith(PolarisPrivilege.VIEW_MANAGE_GRANTS_ON_SECURABLE)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_ACCESS)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testRevokePrivilegeOnViewFromRolePrivileges() {
    return authzTestsBuilder("revokePrivilegeOnViewFromRole")
        .action(() ->
            newTestAdminService(Set.of(PRINCIPAL_ROLE1))
                .revokePrivilegeOnViewFromRole(
                    CATALOG_NAME,
                    CATALOG_ROLE2,
                    VIEW_NS1_1,
                    PolarisPrivilege.CATALOG_MANAGE_ACCESS))
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_ACCESS)
        .shouldPassWith(
            PolarisPrivilege.VIEW_MANAGE_GRANTS_ON_SECURABLE,
            PolarisPrivilege.CATALOG_ROLE_MANAGE_GRANTS_FOR_GRANTEE)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testGrantPrivilegeOnPolicyToRolePrivileges() {
    return authzTestsBuilder("grantPrivilegeOnPolicyToRole")
        .action(() ->
            newTestAdminService(Set.of(PRINCIPAL_ROLE1))
                .grantPrivilegeOnPolicyToRole(
                    CATALOG_NAME,
                    CATALOG_ROLE2,
                    POLICY_NS1_1,
                    PolarisPrivilege.CATALOG_MANAGE_ACCESS))
        .shouldPassWith(PolarisPrivilege.POLICY_MANAGE_GRANTS_ON_SECURABLE)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_ACCESS)
        .createTests();
  }

  /**
   * An external principal must not benefit from the "rotate own credentials" self-service shortcut
   * just because it happens to share a name with a stored principal. External principals are not
   * backed by the metastore, so a name match is an accidental collision, not genuine self-service;
   * the rotation must be denied by the authorizer and the stored secret must remain unchanged.
   */
  @Test
  void testExternalPrincipalCannotRotateSameNamedStoredPrincipalCredentials() {
    String clientId = principalEntity.getClientId();
    String secretHashBefore =
        metaStoreManager
            .loadPrincipalSecrets(polarisContext, clientId)
            .getPrincipalSecrets()
            .getMainSecretHash();

    assertThatThrownBy(
            () -> newExternalTestAdminService(PRINCIPAL_NAME).rotateCredentials(PRINCIPAL_NAME))
        .isInstanceOf(ForbiddenException.class);

    String secretHashAfter =
        metaStoreManager
            .loadPrincipalSecrets(polarisContext, clientId)
            .getPrincipalSecrets()
            .getMainSecretHash();
    assertThat(secretHashAfter).isEqualTo(secretHashBefore);
  }

  /**
   * A principal may rotate its own credentials when authenticated with a credential issued under
   * its current secrets.
   */
  @Test
  void testRotateOwnCredentialsWithCurrentCredentialsVersion() {
    String clientId = principalEntity.getClientId();
    PolarisPrincipalSecrets secretsBefore =
        metaStoreManager.loadPrincipalSecrets(polarisContext, clientId).getPrincipalSecrets();

    newTestAdminService(secretsBefore.getCredentialsVersion()).rotateCredentials(PRINCIPAL_NAME);

    String secretHashAfter =
        metaStoreManager
            .loadPrincipalSecrets(polarisContext, clientId)
            .getPrincipalSecrets()
            .getMainSecretHash();
    assertThat(secretHashAfter).isNotEqualTo(secretsBefore.getMainSecretHash());
  }

  /**
   * A token with a narrowed principal-role scope does not take the self-rotation shortcut and is
   * authorized through the authorizer, so without PRINCIPAL_ROTATE_CREDENTIALS it is refused even
   * when the credentials version is current.
   */
  @Test
  void testRotateOwnCredentialsWithNarrowedScopeIsForbidden() {
    String clientId = principalEntity.getClientId();
    PolarisPrincipalSecrets secretsBefore =
        metaStoreManager.loadPrincipalSecrets(polarisContext, clientId).getPrincipalSecrets();

    assertThatThrownBy(() ->
            newNarrowedScopeTestAdminService(secretsBefore.getCredentialsVersion())
                .rotateCredentials(PRINCIPAL_NAME))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("is not authorized");

    String secretHashAfter =
        metaStoreManager
            .loadPrincipalSecrets(polarisContext, clientId)
            .getPrincipalSecrets()
            .getMainSecretHash();
    assertThat(secretHashAfter).isEqualTo(secretsBefore.getMainSecretHash());
  }

  /**
   * A credential that carries no credentials version must not be able to rotate the principal's own
   * credentials. This covers tokens issued before credentials versions were tracked, and
   * credentials not issued by Polaris, such as tokens from an external identity provider with the
   * internal credential mode, which the authenticator maps to an internal principal without a
   * version.
   */
  @Test
  void testRotateOwnCredentialsWithoutCredentialsVersionIsForbidden() {
    String clientId = principalEntity.getClientId();
    String secretHashBefore =
        metaStoreManager
            .loadPrincipalSecrets(polarisContext, clientId)
            .getPrincipalSecrets()
            .getMainSecretHash();

    assertThatThrownBy(() -> newTestAdminService((String) null).rotateCredentials(PRINCIPAL_NAME))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("not bound");

    String secretHashAfter =
        metaStoreManager
            .loadPrincipalSecrets(polarisContext, clientId)
            .getPrincipalSecrets()
            .getMainSecretHash();
    assertThat(secretHashAfter).isEqualTo(secretHashBefore);
  }

  /**
   * A credential issued under principal secrets that are no longer current, for example a token
   * obtained before the principal's credentials were reset, must not be able to rotate the
   * principal's own credentials, which would issue a new client secret.
   */
  @Test
  void testRotateOwnCredentialsWithStaleCredentialsVersionIsForbidden() {
    String clientId = principalEntity.getClientId();
    PolarisPrincipalSecrets staleSecrets =
        metaStoreManager.loadPrincipalSecrets(polarisContext, clientId).getPrincipalSecrets();
    // Reset the principal's credentials, as PolarisAdminService.resetCredentials does.
    metaStoreManager.deletePrincipalSecrets(polarisContext, clientId, principalEntity.getId());
    metaStoreManager.resetPrincipalSecrets(polarisContext, principalEntity.getId(), clientId, null);
    String secretHashBefore =
        metaStoreManager
            .loadPrincipalSecrets(polarisContext, clientId)
            .getPrincipalSecrets()
            .getMainSecretHash();

    assertThatThrownBy(() ->
            newTestAdminService(staleSecrets.getCredentialsVersion())
                .rotateCredentials(PRINCIPAL_NAME))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("not bound");

    String secretHashAfter =
        metaStoreManager
            .loadPrincipalSecrets(polarisContext, clientId)
            .getPrincipalSecrets()
            .getMainSecretHash();
    assertThat(secretHashAfter).isEqualTo(secretHashBefore);
  }

  /**
   * Resetting credentials does not depend on the caller's credentials version: the root principal,
   * authenticated here with a credential that carries none, can reset its own credentials.
   */
  @Test
  void testResetOwnCredentialsIsNotAffectedByCredentialsVersion() {
    PrincipalEntity rootPrincipal =
        metaStoreManager.findRootPrincipal(polarisContext).orElseThrow();
    String clientId = rootPrincipal.getClientId();
    String secretHashBefore =
        metaStoreManager
            .loadPrincipalSecrets(polarisContext, clientId)
            .getPrincipalSecrets()
            .getMainSecretHash();

    newRootAdminService()
        .resetCredentials(rootPrincipal.getName(), new ResetPrincipalRequest(null, null));

    String secretHashAfter =
        metaStoreManager
            .loadPrincipalSecrets(polarisContext, clientId)
            .getPrincipalSecrets()
            .getMainSecretHash();
    assertThat(secretHashAfter).isNotEqualTo(secretHashBefore);
  }

  @ParameterizedTest
  @ValueSource(strings = {"missing", "ns1.missing"})
  void testGrantOnTableLikeInMissingNamespaceReportsMissingNamespace(String namespace) {
    PolarisAdminService service = newRootAdminService();
    Namespace missing = Namespace.of(namespace.split("\\."));
    TableIdentifier table = TableIdentifier.of(missing, "tbl");
    String message = "Namespace does not exist: " + missing;

    assertThatThrownBy(() ->
            service.grantPrivilegeOnTableToRole(
                CATALOG_NAME, CATALOG_ROLE2, table, PolarisPrivilege.TABLE_READ_DATA))
        .isInstanceOf(NoSuchNamespaceException.class)
        .hasMessage(message);
    assertThatThrownBy(() ->
            service.revokePrivilegeOnTableFromRole(
                CATALOG_NAME, CATALOG_ROLE2, table, PolarisPrivilege.TABLE_READ_DATA))
        .isInstanceOf(NoSuchNamespaceException.class)
        .hasMessage(message);
    assertThatThrownBy(() ->
            service.grantPrivilegeOnViewToRole(
                CATALOG_NAME, CATALOG_ROLE2, table, PolarisPrivilege.VIEW_READ_PROPERTIES))
        .isInstanceOf(NoSuchNamespaceException.class)
        .hasMessage(message);
    assertThatThrownBy(() ->
            service.revokePrivilegeOnViewFromRole(
                CATALOG_NAME, CATALOG_ROLE2, table, PolarisPrivilege.VIEW_READ_PROPERTIES))
        .isInstanceOf(NoSuchNamespaceException.class)
        .hasMessage(message);
  }
}
