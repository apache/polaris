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
package org.apache.polaris.service.catalog.policy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.polaris.core.auth.PolarisPrincipal;
import org.apache.polaris.core.auth.PolarisPrincipalAttributes;
import org.apache.polaris.core.catalog.PolarisCatalogHelpers;
import org.apache.polaris.core.collection.ImmutableAttributeMap;
import org.apache.polaris.core.entity.NamespaceEntity;
import org.apache.polaris.core.entity.PolarisEntity;
import org.apache.polaris.core.entity.PolarisPrivilege;
import org.apache.polaris.core.policy.PolicyEntity;
import org.apache.polaris.core.policy.PredefinedPolicyTypes;
import org.apache.polaris.service.Profiles;
import org.apache.polaris.service.admin.PolarisAuthzTestBase;
import org.apache.polaris.service.types.AttachPolicyRequest;
import org.apache.polaris.service.types.CreatePolicyRequest;
import org.apache.polaris.service.types.DetachPolicyRequest;
import org.apache.polaris.service.types.PolicyAttachmentTarget;
import org.apache.polaris.service.types.PolicyIdentifier;
import org.apache.polaris.service.types.UpdatePolicyRequest;
import org.junit.jupiter.api.DynamicNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

/**
 * Privilege-matrix coverage for {@link PolicyCatalogHandler}. {@code initializeCatalog()} carries
 * no S3 credential vending mechanism check: that mechanism is checked only where a catalog is
 * stored (create and update) and where it vends a credential, covered end-to-end, through the real
 * REST API and a stored catalog whose mechanism is removed from a live registry, by {@link
 * org.apache.polaris.service.storage.S3CredentialVendingMechanismCdiTest#anUninstalledMechanismIsRefusedAtCreateAndUpdateAndAStoredOneWhenItVends}.
 */
@QuarkusTest
@TestProfile(Profiles.PolarisAuthzBaseProfile.class)
public class PolicyCatalogHandlerAuthzTest extends PolarisAuthzTestBase {

  private PolicyCatalogHandler newHandler() {
    return newHandler(
        PolarisPrincipal.of(
            principalEntity.getName(),
            ImmutableAttributeMap.builder()
                .put(PolarisPrincipalAttributes.PRINCIPAL_ENTITY_ATTRIBUTE_KEY, principalEntity)
                .put(PolarisPrincipalAttributes.PRINCIPAL_ROLE_ALL_ATTRIBUTE_KEY, true)
                .build(),
            Set.of()));
  }

  private PolicyCatalogHandler newHandler(Set<String> activatedPrincipalRoles) {
    return newHandler(
        PolarisPrincipal.of(
            principalEntity.getName(),
            ImmutableAttributeMap.builder()
                .put(PolarisPrincipalAttributes.PRINCIPAL_ENTITY_ATTRIBUTE_KEY, principalEntity)
                .build(),
            activatedPrincipalRoles));
  }

  private PolicyCatalogHandler newHandler(PolarisPrincipal authenticatedPrincipal) {
    return ImmutablePolicyCatalogHandler.builder()
        .catalogName(CATALOG_NAME)
        .polarisPrincipal(authenticatedPrincipal)
        .callContext(callContext)
        .resolutionManifestFactory(resolutionManifestFactory)
        .metaStoreManager(metaStoreManager)
        .authorizer(polarisAuthorizer)
        .build();
  }

  @TestFactory
  Stream<DynamicNode> testListPoliciesPrivileges() {
    return authzTestsBuilder("listPolicies")
        .action(() -> newHandler().listPolicies(NS1, null, null, null))
        .shouldPassWith(PolarisPrivilege.POLICY_LIST)
        .shouldPassWith(PolarisPrivilege.POLICY_CREATE)
        .shouldPassWith(PolarisPrivilege.POLICY_WRITE)
        .shouldPassWith(PolarisPrivilege.POLICY_READ)
        .shouldPassWith(PolarisPrivilege.POLICY_FULL_METADATA)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_CONTENT)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_METADATA)
        .shouldFailWith(PolarisPrivilege.POLICY_DROP)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testCreatePolicyPrivileges() {
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnCatalogToRole(
                CATALOG_NAME, CATALOG_ROLE2, PolarisPrivilege.POLICY_DROP));

    final PolicyIdentifier newPolicy = new PolicyIdentifier(NS2, "newPolicy");
    final CreatePolicyRequest createPolicyRequest =
        CreatePolicyRequest.builder()
            .setName(newPolicy.name())
            .setType(PredefinedPolicyTypes.DATA_COMPACTION.getName())
            .setContent("{\"enable\": false}")
            .build();

    return authzTestsBuilder("createPolicy")
        .action(() -> newHandler(Set.of(PRINCIPAL_ROLE1)).createPolicy(NS2, createPolicyRequest))
        .cleanupAction(() -> newHandler(Set.of(PRINCIPAL_ROLE2)).dropPolicy(newPolicy, true))
        .shouldPassWith(PolarisPrivilege.POLICY_CREATE)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_CONTENT)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_METADATA)
        .shouldPassWith(PolarisPrivilege.POLICY_FULL_METADATA)
        .shouldFailWith(PolarisPrivilege.POLICY_READ)
        .shouldFailWith(PolarisPrivilege.POLICY_LIST)
        .shouldFailWith(PolarisPrivilege.POLICY_DROP)
        .shouldFailWith(PolarisPrivilege.POLICY_WRITE)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testLoadPolicyPrivileges() {
    return authzTestsBuilder("loadPolicy")
        .action(() -> newHandler().loadPolicy(POLICY_NS1_1))
        .shouldPassWith(PolarisPrivilege.POLICY_READ)
        .shouldPassWith(PolarisPrivilege.POLICY_WRITE)
        .shouldPassWith(PolarisPrivilege.POLICY_FULL_METADATA)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_CONTENT)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_METADATA)
        .shouldFailWith(PolarisPrivilege.POLICY_LIST)
        .shouldFailWith(PolarisPrivilege.POLICY_DROP)
        .shouldFailWith(PolarisPrivilege.POLICY_CREATE)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testUpdatePolicyPrivileges() {
    return authzTestsBuilder("updatePolicy")
        .action(() ->
            newHandler()
                .updatePolicy(
                    POLICY_NS1_1,
                    UpdatePolicyRequest.builder()
                        .setCurrentPolicyVersion(0)
                        .setDescription("test_policy")
                        .setContent("{\"enable\": false}")
                        .build()))
        .shouldPassWith(PolarisPrivilege.POLICY_WRITE)
        .shouldPassWith(PolarisPrivilege.POLICY_FULL_METADATA)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_CONTENT)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_METADATA)
        .shouldFailWith(PolarisPrivilege.POLICY_LIST)
        .shouldFailWith(PolarisPrivilege.POLICY_DROP)
        .shouldFailWith(PolarisPrivilege.POLICY_CREATE)
        .shouldFailWith(PolarisPrivilege.POLICY_READ)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testDropPolicyPrivileges() {
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnCatalogToRole(
                CATALOG_NAME, CATALOG_ROLE2, PolarisPrivilege.POLICY_CREATE));

    final CreatePolicyRequest createPolicyRequest =
        CreatePolicyRequest.builder()
            .setName(POLICY_NS1_1.name())
            .setType(PredefinedPolicyTypes.DATA_COMPACTION.getName())
            .setDescription("test_policy")
            .setContent("{\"enable\": false}")
            .build();

    return authzTestsBuilder("dropPolicy")
        .action(() -> newHandler(Set.of(PRINCIPAL_ROLE1)).dropPolicy(POLICY_NS1_1, true))
        .cleanupAction(() ->
            newHandler(Set.of(PRINCIPAL_ROLE2))
                .createPolicy(POLICY_NS1_1.namespace(), createPolicyRequest))
        .shouldPassWith(PolarisPrivilege.POLICY_DROP)
        .shouldPassWith(PolarisPrivilege.POLICY_FULL_METADATA)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_CONTENT)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_METADATA)
        .shouldFailWith(PolarisPrivilege.POLICY_READ)
        .shouldFailWith(PolarisPrivilege.POLICY_LIST)
        .shouldFailWith(PolarisPrivilege.POLICY_CREATE)
        .shouldFailWith(PolarisPrivilege.POLICY_WRITE)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testAttachPolicyToCatalogPrivileges() {
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnCatalogToRole(
                CATALOG_NAME, CATALOG_ROLE2, PolarisPrivilege.POLICY_DETACH));
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnCatalogToRole(
                CATALOG_NAME, CATALOG_ROLE2, PolarisPrivilege.CATALOG_DETACH_POLICY));
    PolicyAttachmentTarget catalogTarget =
        PolicyAttachmentTarget.builder().setType(PolicyAttachmentTarget.TypeEnum.CATALOG).build();
    AttachPolicyRequest attachPolicyRequest =
        AttachPolicyRequest.builder().setTarget(catalogTarget).build();
    DetachPolicyRequest detachPolicyRequest =
        DetachPolicyRequest.builder().setTarget(catalogTarget).build();

    return authzTestsBuilder("attachPolicyToCatalog")
        .action(() ->
            newHandler(Set.of(PRINCIPAL_ROLE1)).attachPolicy(POLICY_NS1_1, attachPolicyRequest))
        .cleanupAction(() ->
            newHandler(Set.of(PRINCIPAL_ROLE2)).detachPolicy(POLICY_NS1_1, detachPolicyRequest))
        .shouldPassWith(PolarisPrivilege.POLICY_ATTACH, PolarisPrivilege.CATALOG_ATTACH_POLICY)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_METADATA)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_CONTENT)
        .shouldFailWith(PolarisPrivilege.POLICY_ATTACH, PolarisPrivilege.NAMESPACE_ATTACH_POLICY)
        .shouldFailWith(PolarisPrivilege.POLICY_ATTACH, PolarisPrivilege.TABLE_ATTACH_POLICY)
        .shouldFailWith(PolarisPrivilege.POLICY_ATTACH)
        .shouldFailWith(PolarisPrivilege.CATALOG_ATTACH_POLICY)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testAttachPolicyToNamespacePrivileges() {
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnCatalogToRole(
                CATALOG_NAME, CATALOG_ROLE2, PolarisPrivilege.POLICY_DETACH));
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnCatalogToRole(
                CATALOG_NAME, CATALOG_ROLE2, PolarisPrivilege.NAMESPACE_DETACH_POLICY));

    PolicyAttachmentTarget namespaceTarget =
        PolicyAttachmentTarget.builder()
            .setType(PolicyAttachmentTarget.TypeEnum.NAMESPACE)
            .setPath(Arrays.asList(NS2.levels()))
            .build();
    AttachPolicyRequest attachPolicyRequest =
        AttachPolicyRequest.builder().setTarget(namespaceTarget).build();
    DetachPolicyRequest detachPolicyRequest =
        DetachPolicyRequest.builder().setTarget(namespaceTarget).build();

    return authzTestsBuilder("attachPolicyToNamespace")
        .action(() ->
            newHandler(Set.of(PRINCIPAL_ROLE1)).attachPolicy(POLICY_NS1_1, attachPolicyRequest))
        .cleanupAction(() ->
            newHandler(Set.of(PRINCIPAL_ROLE2)).detachPolicy(POLICY_NS1_1, detachPolicyRequest))
        .shouldPassWith(PolarisPrivilege.POLICY_ATTACH, PolarisPrivilege.NAMESPACE_ATTACH_POLICY)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_METADATA)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_CONTENT)
        .shouldFailWith(PolarisPrivilege.POLICY_ATTACH, PolarisPrivilege.CATALOG_ATTACH_POLICY)
        .shouldFailWith(PolarisPrivilege.POLICY_ATTACH, PolarisPrivilege.TABLE_ATTACH_POLICY)
        .shouldFailWith(PolarisPrivilege.POLICY_ATTACH)
        .shouldFailWith(PolarisPrivilege.NAMESPACE_ATTACH_POLICY)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testAttachPolicyToTablePrivileges() {
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnCatalogToRole(
                CATALOG_NAME, CATALOG_ROLE2, PolarisPrivilege.POLICY_DETACH));
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnCatalogToRole(
                CATALOG_NAME, CATALOG_ROLE2, PolarisPrivilege.TABLE_DETACH_POLICY));

    PolicyAttachmentTarget tableTarget =
        PolicyAttachmentTarget.builder()
            .setType(PolicyAttachmentTarget.TypeEnum.TABLE_LIKE)
            .setPath(PolarisCatalogHelpers.tableIdentifierToList(TABLE_NS2_1))
            .build();
    AttachPolicyRequest attachPolicyRequest =
        AttachPolicyRequest.builder().setTarget(tableTarget).build();
    DetachPolicyRequest detachPolicyRequest =
        DetachPolicyRequest.builder().setTarget(tableTarget).build();

    return authzTestsBuilder("attachPolicyToTable")
        .action(() ->
            newHandler(Set.of(PRINCIPAL_ROLE1)).attachPolicy(POLICY_NS1_1, attachPolicyRequest))
        .cleanupAction(() ->
            newHandler(Set.of(PRINCIPAL_ROLE2)).detachPolicy(POLICY_NS1_1, detachPolicyRequest))
        .shouldPassWith(PolarisPrivilege.POLICY_ATTACH, PolarisPrivilege.TABLE_ATTACH_POLICY)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_METADATA)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_CONTENT)
        .shouldFailWith(PolarisPrivilege.POLICY_ATTACH, PolarisPrivilege.CATALOG_ATTACH_POLICY)
        .shouldFailWith(PolarisPrivilege.POLICY_ATTACH, PolarisPrivilege.NAMESPACE_ATTACH_POLICY)
        .shouldFailWith(PolarisPrivilege.POLICY_ATTACH)
        .shouldFailWith(PolarisPrivilege.TABLE_ATTACH_POLICY)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testDetachPolicyFromCatalogPrivileges() {
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnCatalogToRole(
                CATALOG_NAME, CATALOG_ROLE2, PolarisPrivilege.POLICY_ATTACH));
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnCatalogToRole(
                CATALOG_NAME, CATALOG_ROLE2, PolarisPrivilege.CATALOG_ATTACH_POLICY));
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnCatalogToRole(
                CATALOG_NAME, CATALOG_ROLE2, PolarisPrivilege.POLICY_DETACH));
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnCatalogToRole(
                CATALOG_NAME, CATALOG_ROLE2, PolarisPrivilege.CATALOG_DETACH_POLICY));
    PolicyAttachmentTarget catalogTarget =
        PolicyAttachmentTarget.builder().setType(PolicyAttachmentTarget.TypeEnum.CATALOG).build();
    AttachPolicyRequest attachPolicyRequest =
        AttachPolicyRequest.builder().setTarget(catalogTarget).build();
    DetachPolicyRequest detachPolicyRequest =
        DetachPolicyRequest.builder().setTarget(catalogTarget).build();

    newHandler(Set.of(PRINCIPAL_ROLE2)).attachPolicy(POLICY_NS1_1, attachPolicyRequest);

    return authzTestsBuilder("detachPolicyFromCatalog")
        .action(() ->
            newHandler(Set.of(PRINCIPAL_ROLE1)).detachPolicy(POLICY_NS1_1, detachPolicyRequest))
        .cleanupAction(() ->
            newHandler(Set.of(PRINCIPAL_ROLE2)).attachPolicy(POLICY_NS1_1, attachPolicyRequest))
        .shouldPassWith(PolarisPrivilege.POLICY_DETACH, PolarisPrivilege.CATALOG_DETACH_POLICY)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_METADATA)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_CONTENT)
        .shouldFailWith(PolarisPrivilege.POLICY_DETACH, PolarisPrivilege.NAMESPACE_DETACH_POLICY)
        .shouldFailWith(PolarisPrivilege.POLICY_DETACH, PolarisPrivilege.TABLE_DETACH_POLICY)
        .shouldFailWith(PolarisPrivilege.POLICY_DETACH)
        .shouldFailWith(PolarisPrivilege.CATALOG_DETACH_POLICY)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testDetachPolicyFromNamespacePrivileges() {
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnCatalogToRole(
                CATALOG_NAME, CATALOG_ROLE2, PolarisPrivilege.POLICY_ATTACH));
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnCatalogToRole(
                CATALOG_NAME, CATALOG_ROLE2, PolarisPrivilege.NAMESPACE_ATTACH_POLICY));
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnCatalogToRole(
                CATALOG_NAME, CATALOG_ROLE2, PolarisPrivilege.POLICY_DETACH));
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnCatalogToRole(
                CATALOG_NAME, CATALOG_ROLE2, PolarisPrivilege.NAMESPACE_DETACH_POLICY));

    PolicyAttachmentTarget namespaceTarget =
        PolicyAttachmentTarget.builder()
            .setType(PolicyAttachmentTarget.TypeEnum.NAMESPACE)
            .setPath(Arrays.asList(NS2.levels()))
            .build();
    AttachPolicyRequest attachPolicyRequest =
        AttachPolicyRequest.builder().setTarget(namespaceTarget).build();
    DetachPolicyRequest detachPolicyRequest =
        DetachPolicyRequest.builder().setTarget(namespaceTarget).build();

    newHandler(Set.of(PRINCIPAL_ROLE2)).attachPolicy(POLICY_NS1_1, attachPolicyRequest);

    return authzTestsBuilder("detachPolicyFromNamespace")
        .action(() ->
            newHandler(Set.of(PRINCIPAL_ROLE1)).detachPolicy(POLICY_NS1_1, detachPolicyRequest))
        .cleanupAction(() ->
            newHandler(Set.of(PRINCIPAL_ROLE2)).attachPolicy(POLICY_NS1_1, attachPolicyRequest))
        .shouldPassWith(PolarisPrivilege.POLICY_DETACH, PolarisPrivilege.NAMESPACE_DETACH_POLICY)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_METADATA)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_CONTENT)
        .shouldFailWith(PolarisPrivilege.POLICY_DETACH, PolarisPrivilege.CATALOG_DETACH_POLICY)
        .shouldFailWith(PolarisPrivilege.POLICY_DETACH, PolarisPrivilege.TABLE_DETACH_POLICY)
        .shouldFailWith(PolarisPrivilege.POLICY_DETACH)
        .shouldFailWith(PolarisPrivilege.NAMESPACE_DETACH_POLICY)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testDetachPolicyFromTablePrivileges() {
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnCatalogToRole(
                CATALOG_NAME, CATALOG_ROLE2, PolarisPrivilege.POLICY_ATTACH));
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnCatalogToRole(
                CATALOG_NAME, CATALOG_ROLE2, PolarisPrivilege.TABLE_ATTACH_POLICY));
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnCatalogToRole(
                CATALOG_NAME, CATALOG_ROLE2, PolarisPrivilege.POLICY_DETACH));
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnCatalogToRole(
                CATALOG_NAME, CATALOG_ROLE2, PolarisPrivilege.TABLE_DETACH_POLICY));

    PolicyAttachmentTarget tableTarget =
        PolicyAttachmentTarget.builder()
            .setType(PolicyAttachmentTarget.TypeEnum.TABLE_LIKE)
            .setPath(PolarisCatalogHelpers.tableIdentifierToList(TABLE_NS2_1))
            .build();
    AttachPolicyRequest attachPolicyRequest =
        AttachPolicyRequest.builder().setTarget(tableTarget).build();
    DetachPolicyRequest detachPolicyRequest =
        DetachPolicyRequest.builder().setTarget(tableTarget).build();

    newHandler(Set.of(PRINCIPAL_ROLE2)).attachPolicy(POLICY_NS1_1, attachPolicyRequest);

    return authzTestsBuilder("detachPolicyFromTable")
        .action(() ->
            newHandler(Set.of(PRINCIPAL_ROLE1)).detachPolicy(POLICY_NS1_1, detachPolicyRequest))
        .cleanupAction(() ->
            newHandler(Set.of(PRINCIPAL_ROLE2)).attachPolicy(POLICY_NS1_1, attachPolicyRequest))
        .shouldPassWith(PolarisPrivilege.POLICY_DETACH, PolarisPrivilege.TABLE_DETACH_POLICY)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_METADATA)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_CONTENT)
        .shouldFailWith(PolarisPrivilege.POLICY_DETACH, PolarisPrivilege.CATALOG_DETACH_POLICY)
        .shouldFailWith(PolarisPrivilege.POLICY_DETACH, PolarisPrivilege.NAMESPACE_DETACH_POLICY)
        .shouldFailWith(PolarisPrivilege.POLICY_DETACH)
        .shouldFailWith(PolarisPrivilege.TABLE_DETACH_POLICY)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testGetApplicablePoliciesOnCatalogPrivileges() {
    return authzTestsBuilder("getApplicablePoliciesOnCatalog")
        .action(() -> newHandler().getApplicablePolicies(null, null, null))
        .shouldPassWith(PolarisPrivilege.CATALOG_READ_PROPERTIES)
        .shouldPassWith(PolarisPrivilege.CATALOG_WRITE_PROPERTIES)
        .shouldPassWith(PolarisPrivilege.CATALOG_FULL_METADATA)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_METADATA)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_CONTENT)
        .shouldPassWith(PolarisPrivilege.SERVICE_MANAGE_ACCESS)
        .shouldFailWith(PolarisPrivilege.NAMESPACE_READ_PROPERTIES)
        .shouldFailWith(PolarisPrivilege.POLICY_READ)
        .shouldFailWith(PolarisPrivilege.TABLE_READ_PROPERTIES)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testGetApplicablePoliciesOnNamespacePrivileges() {
    return authzTestsBuilder("getApplicablePoliciesOnNamespace")
        .action(() -> newHandler().getApplicablePolicies(NS1, null, null))
        .shouldPassWith(PolarisPrivilege.NAMESPACE_READ_PROPERTIES)
        .shouldPassWith(PolarisPrivilege.NAMESPACE_WRITE_PROPERTIES)
        .shouldPassWith(PolarisPrivilege.NAMESPACE_FULL_METADATA)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_METADATA)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_CONTENT)
        .shouldFailWith(PolarisPrivilege.CATALOG_READ_PROPERTIES)
        .shouldFailWith(PolarisPrivilege.POLICY_READ)
        .shouldFailWith(PolarisPrivilege.TABLE_READ_PROPERTIES)
        .createTests();
  }

  @TestFactory
  Stream<DynamicNode> testGetApplicablePoliciesOnTablePrivileges() {
    return authzTestsBuilder("getApplicablePoliciesOnTable")
        .action(() ->
            newHandler().getApplicablePolicies(TABLE_NS1_1.namespace(), TABLE_NS1_1.name(), null))
        .shouldPassWith(PolarisPrivilege.TABLE_READ_PROPERTIES)
        .shouldPassWith(PolarisPrivilege.TABLE_WRITE_PROPERTIES)
        .shouldPassWith(PolarisPrivilege.TABLE_READ_DATA)
        .shouldPassWith(PolarisPrivilege.TABLE_WRITE_DATA)
        .shouldPassWith(PolarisPrivilege.TABLE_FULL_METADATA)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_METADATA)
        .shouldPassWith(PolarisPrivilege.TABLE_MANAGE_STRUCTURE)
        .shouldPassWith(PolarisPrivilege.TABLE_ASSIGN_UUID)
        .shouldPassWith(PolarisPrivilege.TABLE_UPGRADE_FORMAT_VERSION)
        .shouldPassWith(PolarisPrivilege.TABLE_ADD_SCHEMA)
        .shouldPassWith(PolarisPrivilege.TABLE_SET_CURRENT_SCHEMA)
        .shouldPassWith(PolarisPrivilege.TABLE_ADD_PARTITION_SPEC)
        .shouldPassWith(PolarisPrivilege.TABLE_ADD_SORT_ORDER)
        .shouldPassWith(PolarisPrivilege.TABLE_SET_DEFAULT_SORT_ORDER)
        .shouldPassWith(PolarisPrivilege.TABLE_ADD_SNAPSHOT)
        .shouldPassWith(PolarisPrivilege.TABLE_SET_SNAPSHOT_REF)
        .shouldPassWith(PolarisPrivilege.TABLE_REMOVE_SNAPSHOTS)
        .shouldPassWith(PolarisPrivilege.TABLE_REMOVE_SNAPSHOT_REF)
        .shouldPassWith(PolarisPrivilege.TABLE_SET_LOCATION)
        .shouldPassWith(PolarisPrivilege.TABLE_SET_PROPERTIES)
        .shouldPassWith(PolarisPrivilege.TABLE_REMOVE_PROPERTIES)
        .shouldPassWith(PolarisPrivilege.TABLE_SET_STATISTICS)
        .shouldPassWith(PolarisPrivilege.TABLE_REMOVE_STATISTICS)
        .shouldPassWith(PolarisPrivilege.TABLE_REMOVE_PARTITION_SPECS)
        .shouldPassWith(PolarisPrivilege.CATALOG_MANAGE_CONTENT)
        .shouldFailWith(PolarisPrivilege.CATALOG_READ_PROPERTIES)
        .shouldFailWith(PolarisPrivilege.POLICY_READ)
        .shouldFailWith(PolarisPrivilege.NAMESPACE_READ_PROPERTIES)
        .createTests();
  }

  /**
   * A catalog-level policy lookup against a catalog that does not exist must be denied, since no
   * caller holds privileges in such a catalog, rather than failing while reading the results of a
   * resolution that did not succeed.
   */
  @Test
  void testGetApplicablePoliciesOnMissingCatalogIsForbidden() {
    PolicyCatalogHandler handler =
        ImmutablePolicyCatalogHandler.builder()
            .catalogName("nonexistent_catalog")
            .polarisPrincipal(
                PolarisPrincipal.of(
                    principalEntity.getName(),
                    ImmutableAttributeMap.builder()
                        .put(
                            PolarisPrincipalAttributes.PRINCIPAL_ENTITY_ATTRIBUTE_KEY,
                            principalEntity)
                        .put(PolarisPrincipalAttributes.PRINCIPAL_ROLE_ALL_ATTRIBUTE_KEY, true)
                        .build(),
                    Set.of()))
            .callContext(callContext)
            .resolutionManifestFactory(resolutionManifestFactory)
            .metaStoreManager(metaStoreManager)
            .authorizer(polarisAuthorizer)
            .build();

    assertThatThrownBy(() -> handler.getApplicablePolicies(null, null, null))
        .isInstanceOf(ForbiddenException.class);
  }

  /** The path of a catalog target is not used: the policy is attached to the catalog. */
  @Test
  void testAttachPolicyToCatalogIgnoresTargetPath() {
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnCatalogToRole(
                CATALOG_NAME, CATALOG_ROLE1, PolarisPrivilege.CATALOG_MANAGE_CONTENT));
    PolicyAttachmentTarget catalogTargetWithPath =
        PolicyAttachmentTarget.builder()
            .setType(PolicyAttachmentTarget.TypeEnum.CATALOG)
            .setPath(List.of(NS1.level(0)))
            .build();
    PolicyAttachmentTarget catalogTarget =
        PolicyAttachmentTarget.builder().setType(PolicyAttachmentTarget.TypeEnum.CATALOG).build();
    PolicyCatalogHandler handler = newHandler(Set.of(PRINCIPAL_ROLE1));

    assertThat(
            handler.attachPolicy(
                POLICY_NS1_1,
                AttachPolicyRequest.builder().setTarget(catalogTargetWithPath).build()))
        .isTrue();
    assertThat(
            handler.detachPolicy(
                POLICY_NS1_1, DetachPolicyRequest.builder().setTarget(catalogTarget).build()))
        .isTrue();
  }

  /**
   * In a passthrough facade catalog, a target that exists only in the remote catalog resolves to
   * its deepest local parent. Attaching a policy to it reports the target as missing rather than
   * attaching the policy to that parent or failing.
   */
  @Test
  void testAttachPolicyToTargetMissingLocallyInFederatedCatalogIsNotFound() {
    // The entities are created directly: in a passthrough facade catalog, PolicyCatalog resolves
    // a policy that does not exist yet to its namespace.
    Namespace namespace = Namespace.of("fed_ns");
    PolarisEntity catalog = PolarisEntity.of(federatedCatalogEntity);
    NamespaceEntity namespaceEntity =
        new NamespaceEntity.Builder(namespace)
            .setCatalogId(catalog.getId())
            .setParentId(catalog.getId())
            .setId(metaStoreManager.generateNewEntityId(polarisContext).getId())
            .setCreateTimestamp(System.currentTimeMillis())
            .build();
    metaStoreManager.createEntityIfNotExists(
        polarisContext, PolarisEntity.toCoreList(List.of(catalog)), namespaceEntity);
    PolicyIdentifier policy = new PolicyIdentifier(namespace, "fed_policy");
    metaStoreManager.createEntityIfNotExists(
        polarisContext,
        PolarisEntity.toCoreList(List.of(catalog, namespaceEntity)),
        new PolicyEntity.Builder(namespace, policy.name(), PredefinedPolicyTypes.DATA_COMPACTION)
            .setCatalogId(catalog.getId())
            .setParentId(namespaceEntity.getId())
            .setContent("{\"enable\": false}")
            .setId(metaStoreManager.generateNewEntityId(polarisContext).getId())
            .setCreateTimestamp(System.currentTimeMillis())
            .build());
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnCatalogToRole(
                FEDERATED_CATALOG_NAME, CATALOG_ROLE1, PolarisPrivilege.CATALOG_MANAGE_CONTENT));

    PolicyCatalogHandler handler =
        ImmutablePolicyCatalogHandler.builder()
            .from(newHandler(Set.of(PRINCIPAL_ROLE1)))
            .catalogName(FEDERATED_CATALOG_NAME)
            .build();
    AttachPolicyRequest tableRequest =
        AttachPolicyRequest.builder()
            .setTarget(
                PolicyAttachmentTarget.builder()
                    .setType(PolicyAttachmentTarget.TypeEnum.TABLE_LIKE)
                    .setPath(List.of("fed_ns", "remote_table"))
                    .build())
            .build();
    AttachPolicyRequest namespaceRequest =
        AttachPolicyRequest.builder()
            .setTarget(
                PolicyAttachmentTarget.builder()
                    .setType(PolicyAttachmentTarget.TypeEnum.NAMESPACE)
                    .setPath(List.of("fed_ns", "remote_ns"))
                    .build())
            .build();

    assertThatThrownBy(() -> handler.attachPolicy(policy, tableRequest))
        .isInstanceOf(NoSuchTableException.class);
    assertThatThrownBy(() -> handler.attachPolicy(policy, namespaceRequest))
        .isInstanceOf(NoSuchNamespaceException.class);
  }
}
