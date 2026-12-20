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
package org.apache.polaris.core.auth;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.polaris.core.auth.AuthorizationIntentResolver.ResolvedIntent;
import org.apache.polaris.core.collection.AttributeMap;
import org.apache.polaris.core.entity.PolarisEntity;
import org.apache.polaris.core.entity.PolarisEntitySubType;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.entity.PolarisPrivilege;
import org.apache.polaris.core.persistence.PolarisResolvedPathWrapper;
import org.apache.polaris.core.persistence.ResolvedPolarisEntity;
import org.apache.polaris.core.persistence.resolver.PolarisResolutionManifest;
import org.apache.polaris.core.persistence.resolver.ResolvedPathKey;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentMatchers;

public class PolarisAuthorizerImplTest {

  @ParameterizedTest
  @EnumSource(PolarisPrivilege.class)
  void subsumingPrivilegesOf(PolarisPrivilege privilege) {
    Set<PolarisPrivilege> actual = PolarisAuthorizerImpl.subsumingPrivilegesOf(privilege);
    assertThat(actual).isNotEmpty().contains(privilege);
    Set<PolarisPrivilege> expected =
        PolarisAuthorizerImpl.SUPER_PRIVILEGES.containsKey(privilege)
            ? PolarisAuthorizerImpl.SUPER_PRIVILEGES.get(privilege)
            : EnumSet.of(privilege);
    assertThat(actual).isEqualTo(expected);
  }

  @ParameterizedTest
  @EnumSource(
      value = PolarisPrivilege.class,
      names = {
        "TABLE_ADD_PARTITION_SPEC",
        "TABLE_ADD_SCHEMA",
        "TABLE_ADD_SNAPSHOT",
        "TABLE_ADD_SORT_ORDER",
        "TABLE_ASSIGN_UUID",
        "TABLE_MANAGE_STRUCTURE",
        "TABLE_REMOVE_PARTITION_SPECS",
        "TABLE_REMOVE_PROPERTIES",
        "TABLE_REMOVE_SNAPSHOTS",
        "TABLE_REMOVE_SNAPSHOT_REF",
        "TABLE_REMOVE_STATISTICS",
        "TABLE_SET_CURRENT_SCHEMA",
        "TABLE_SET_DEFAULT_SORT_ORDER",
        "TABLE_SET_LOCATION",
        "TABLE_SET_PROPERTIES",
        "TABLE_SET_SNAPSHOT_REF",
        "TABLE_SET_STATISTICS",
        "TABLE_UPGRADE_FORMAT_VERSION"
      })
  void catalogReadConfigSubsumedByFineGrainedTablePrivileges(PolarisPrivilege privilege) {
    // Catalog-scoped holders of these Iceberg table-update privileges must still bootstrap
    // GET /v1/config when ENFORCE_CATALOG_CONFIG_AUTHORIZATION is enabled.
    assertThat(PolarisAuthorizerImpl.subsumingPrivilegesOf(PolarisPrivilege.CATALOG_READ_CONFIG))
        .contains(privilege);
  }

  @ParameterizedTest
  @EnumSource(
      value = PolarisPrivilege.class,
      names = {
        "POLICY_ATTACH",
        "POLICY_CREATE",
        "POLICY_DETACH",
        "POLICY_DROP",
        "POLICY_FULL_METADATA",
        "POLICY_LIST",
        "POLICY_MANAGE_GRANTS_ON_SECURABLE",
        "POLICY_READ",
        "POLICY_WRITE",
        "SEMANTIC_MODEL_CREATE",
        "SEMANTIC_MODEL_DROP",
        "SEMANTIC_MODEL_FULL_METADATA",
        "SEMANTIC_MODEL_LIST",
        "SEMANTIC_MODEL_MANAGE_GRANTS_ON_SECURABLE",
        "SEMANTIC_MODEL_READ",
        "SEMANTIC_MODEL_WRITE"
      })
  void catalogReadConfigSubsumedByPolicyAndSemanticModelPrivileges(PolarisPrivilege privilege) {
    // Catalog-scoped POLICY_* / SEMANTIC_MODEL_* grants must still bootstrap GET /v1/config
    // because that endpoint advertises those APIs.
    assertThat(PolarisAuthorizerImpl.subsumingPrivilegesOf(PolarisPrivilege.CATALOG_READ_CONFIG))
        .contains(privilege);
  }

  // Expected sets are spelled out literally: subsumingPrivilegesOf falls back to
  // EnumSet.of(privilege) for an absent key, so deriving them from SUPER_PRIVILEGES would pass
  // whether or not the lineage keys were registered.

  @Test
  void tableReadLineageIsSubsumedByTableReadAndWriteUberGrants() {
    assertThat(PolarisAuthorizerImpl.subsumingPrivilegesOf(PolarisPrivilege.TABLE_READ_LINEAGE))
        .containsExactlyInAnyOrder(
            PolarisPrivilege.TABLE_READ_LINEAGE,
            PolarisPrivilege.TABLE_READ_PROPERTIES,
            PolarisPrivilege.TABLE_READ_DATA,
            PolarisPrivilege.TABLE_WRITE_PROPERTIES,
            PolarisPrivilege.TABLE_WRITE_DATA,
            PolarisPrivilege.TABLE_FULL_METADATA,
            PolarisPrivilege.CATALOG_MANAGE_METADATA,
            PolarisPrivilege.CATALOG_MANAGE_CONTENT);
  }

  @Test
  void tableIngestLineageIsSubsumedByTableWriteUberGrants() {
    assertThat(PolarisAuthorizerImpl.subsumingPrivilegesOf(PolarisPrivilege.TABLE_INGEST_LINEAGE))
        .containsExactlyInAnyOrder(
            PolarisPrivilege.TABLE_INGEST_LINEAGE,
            PolarisPrivilege.TABLE_WRITE_PROPERTIES,
            PolarisPrivilege.TABLE_WRITE_DATA,
            PolarisPrivilege.TABLE_FULL_METADATA,
            PolarisPrivilege.CATALOG_MANAGE_METADATA,
            PolarisPrivilege.CATALOG_MANAGE_CONTENT);
  }

  @Test
  void viewReadLineageIsSubsumedByViewReadAndWriteUberGrants() {
    assertThat(PolarisAuthorizerImpl.subsumingPrivilegesOf(PolarisPrivilege.VIEW_READ_LINEAGE))
        .containsExactlyInAnyOrder(
            PolarisPrivilege.VIEW_READ_LINEAGE,
            PolarisPrivilege.VIEW_READ_PROPERTIES,
            PolarisPrivilege.VIEW_WRITE_PROPERTIES,
            PolarisPrivilege.VIEW_FULL_METADATA,
            PolarisPrivilege.CATALOG_MANAGE_METADATA,
            PolarisPrivilege.CATALOG_MANAGE_CONTENT);
  }

  @Test
  void viewIngestLineageIsSubsumedByViewWriteUberGrants() {
    assertThat(PolarisAuthorizerImpl.subsumingPrivilegesOf(PolarisPrivilege.VIEW_INGEST_LINEAGE))
        .containsExactlyInAnyOrder(
            PolarisPrivilege.VIEW_INGEST_LINEAGE,
            PolarisPrivilege.VIEW_WRITE_PROPERTIES,
            PolarisPrivilege.VIEW_FULL_METADATA,
            PolarisPrivilege.CATALOG_MANAGE_METADATA,
            PolarisPrivilege.CATALOG_MANAGE_CONTENT);
  }

  @ParameterizedTest
  @EnumSource(
      value = PolarisPrivilege.class,
      names = {"TABLE_READ_LINEAGE", "TABLE_INGEST_LINEAGE"})
  void noViewPrivilegeConfersTableLineage(PolarisPrivilege tableLineage) {
    // Subsumption ignores the leaf type, so a VIEW_* grant on a namespace that confers a table
    // lineage privilege would apply to every table in that namespace.
    assertNoPrivilegeWithPrefixConfers("VIEW_", tableLineage);
  }

  @ParameterizedTest
  @EnumSource(
      value = PolarisPrivilege.class,
      names = {"VIEW_READ_LINEAGE", "VIEW_INGEST_LINEAGE"})
  void noTablePrivilegeConfersViewLineage(PolarisPrivilege viewLineage) {
    // The converse of noViewPrivilegeConfersTableLineage.
    assertNoPrivilegeWithPrefixConfers("TABLE_", viewLineage);
  }

  @Test
  void lineageReadAndIngestDoNotConferEachOther() {
    PolarisAuthorizerImpl authorizer = new PolarisAuthorizerImpl();

    // The asymmetry is deliberate: ingest is append-only submission, so an engine principal has no
    // need to read the graph back out. An edit that "fixes" it must justify itself here.
    assertThat(
            authorizer.matchesOrIsSubsumedBy(
                PolarisPrivilege.TABLE_READ_LINEAGE, PolarisPrivilege.TABLE_INGEST_LINEAGE))
        .isFalse();
    assertThat(
            authorizer.matchesOrIsSubsumedBy(
                PolarisPrivilege.VIEW_READ_LINEAGE, PolarisPrivilege.VIEW_INGEST_LINEAGE))
        .isFalse();

    // And the converse: reading the graph confers no ability to write to it.
    assertThat(
            authorizer.matchesOrIsSubsumedBy(
                PolarisPrivilege.TABLE_INGEST_LINEAGE, PolarisPrivilege.TABLE_READ_LINEAGE))
        .isFalse();
    assertThat(
            authorizer.matchesOrIsSubsumedBy(
                PolarisPrivilege.VIEW_INGEST_LINEAGE, PolarisPrivilege.VIEW_READ_LINEAGE))
        .isFalse();
  }

  @ParameterizedTest
  @EnumSource(
      value = PolarisPrivilege.class,
      names = {
        "TABLE_READ_LINEAGE",
        "TABLE_INGEST_LINEAGE",
        "VIEW_READ_LINEAGE",
        "VIEW_INGEST_LINEAGE"
      })
  void serviceManageAccessDoesNotConferLineagePrivileges(PolarisPrivilege lineage) {
    // SERVICE_MANAGE_ACCESS is self-only as a SUPER_PRIVILEGES *key*, but it does appear as a
    // value under other privileges -- the CATALOG_* lifecycle/metadata set and every PRINCIPAL_* /
    // PRINCIPAL_ROLE_* entry. It is therefore not a universal super-privilege: it is absent from
    // all TABLE_* / VIEW_* value lists and from CATALOG_MANAGE_METADATA / CATALOG_MANAGE_CONTENT,
    // which are exactly the lists the lineage entries mirror. Service-level access administration
    // must not imply reading or writing lineage.
    assertThat(
            new PolarisAuthorizerImpl()
                .matchesOrIsSubsumedBy(lineage, PolarisPrivilege.SERVICE_MANAGE_ACCESS))
        .isFalse();
  }

  @ParameterizedTest
  @EnumSource(
      value = PolarisPrivilege.class,
      names = {
        "TABLE_READ_LINEAGE",
        "TABLE_INGEST_LINEAGE",
        "VIEW_READ_LINEAGE",
        "VIEW_INGEST_LINEAGE"
      })
  void noNamespacePrivilegeConfersLineagePrivileges(PolarisPrivilege lineage) {
    // Namespace-level property access does not confer table- or view-level access anywhere in the
    // map -- TABLE_READ_PROPERTIES is likewise not subsumed by NAMESPACE_READ_PROPERTIES.
    // Namespace-scope *grantability* for lineage comes from hasTransitivePrivilege's walk over the
    // resolved path, not from this map, so no NAMESPACE_* entry belongs in the lineage value lists.
    assertNoPrivilegeWithPrefixConfers("NAMESPACE_", lineage);
  }

  @ParameterizedTest
  @EnumSource(
      value = PolarisPrivilege.class,
      names = {
        "TABLE_READ_DATA",
        "TABLE_READ_PROPERTIES",
        "TABLE_WRITE_DATA",
        "VIEW_READ_PROPERTIES",
        "VIEW_WRITE_PROPERTIES",
        "CATALOG_MANAGE_CONTENT"
      })
  void lineageInputReferenceIsSatisfiedByReadAccess(PolarisPrivilege granted) {
    // REFERENCE_LINEAGE_INPUT_{TABLE,VIEW} require the entity's *_READ_PROPERTIES rather than a
    // lineage privilege: citing a table or view as a lineage source is not reading its lineage, and
    // requiring the ingest privilege on inputs would break ordinary ETL, since ingest rides
    // write-only uber-grants and a job that merely reads a source would record nothing.
    PolarisPrivilege required =
        granted.name().startsWith("VIEW_")
            ? PolarisPrivilege.VIEW_READ_PROPERTIES
            : PolarisPrivilege.TABLE_READ_PROPERTIES;
    assertThat(new PolarisAuthorizerImpl().matchesOrIsSubsumedBy(required, granted)).isTrue();
  }

  @Test
  void createDoesNotSatisfyLineageInputReference() {
    // A principal who may only create tables or views in a namespace must not be able to cite an
    // existing one it cannot read as a lineage input. TABLE_LIST *is* satisfied by TABLE_CREATE,
    // which is exactly why TABLE_LIST was rejected as the input check in favour of
    // TABLE_READ_PROPERTIES.
    PolarisAuthorizerImpl authorizer = new PolarisAuthorizerImpl();

    assertThat(
            authorizer.matchesOrIsSubsumedBy(
                PolarisPrivilege.TABLE_READ_PROPERTIES, PolarisPrivilege.TABLE_CREATE))
        .isFalse();
    assertThat(
            authorizer.matchesOrIsSubsumedBy(
                PolarisPrivilege.VIEW_READ_PROPERTIES, PolarisPrivilege.VIEW_CREATE))
        .isFalse();
    assertThat(
            authorizer.matchesOrIsSubsumedBy(
                PolarisPrivilege.TABLE_LIST, PolarisPrivilege.TABLE_CREATE))
        .isTrue();
  }

  private static void assertNoPrivilegeWithPrefixConfers(String prefix, PolarisPrivilege lineage) {
    PolarisAuthorizerImpl authorizer = new PolarisAuthorizerImpl();
    Set<PolarisPrivilege> candidates =
        Stream.of(PolarisPrivilege.values())
            .filter(privilege -> privilege.name().startsWith(prefix))
            .collect(Collectors.toSet());
    assertThat(candidates).isNotEmpty();

    for (PolarisPrivilege granted : candidates) {
      assertThat(authorizer.matchesOrIsSubsumedBy(lineage, granted))
          .as("%s must not confer %s", granted, lineage)
          .isFalse();
    }
  }

  @Test
  void resolveAuthorizationInputsResolvesAll() {
    PolarisAuthorizerImpl authorizer = new PolarisAuthorizerImpl();
    PolarisResolutionManifest manifest = mock(PolarisResolutionManifest.class);
    AuthorizationState authzState = new AuthorizationState(manifest);
    PolarisPrincipal principal = PolarisPrincipal.of("alice", AttributeMap.EMPTY, Set.of("role"));
    AuthorizationRequest request =
        new AuthorizationRequest(
            principal,
            List.of(
                new SingleTargetAuthorizationIntent(
                    PolarisAuthorizableOperation.GET_CATALOG,
                    PolarisSecurable.of(new PathSegment(PolarisEntityType.CATALOG, "catalog")))));

    authorizer.resolveAuthorizationInputs(authzState, request);

    verify(manifest).resolveAll();
  }

  @Test
  void authorizeUsesRootTargetForRootGrantRequestWithoutPrimaryTarget() {
    // Verify that new authorize SPI call without primary target uses root_container
    // for resolution and authorization
    PolarisAuthorizerImpl authorizer = spy(new PolarisAuthorizerImpl());
    PolarisResolutionManifest manifest = mock(PolarisResolutionManifest.class);
    AuthorizationState authzState = new AuthorizationState(manifest);
    PolarisResolvedPathWrapper rootWrapper = mock(PolarisResolvedPathWrapper.class);
    PolarisResolvedPathWrapper principalRoleWrapper = mock(PolarisResolvedPathWrapper.class);
    PolarisPrincipal principal = PolarisPrincipal.of("alice", AttributeMap.EMPTY, Set.of("role"));

    when(manifest.getRootContainerAuthorizationPath()).thenReturn(rootWrapper);
    when(manifest.getTopLevelEntityAuthorizationPath(
            "analytics-admin", PolarisEntityType.PRINCIPAL_ROLE))
        .thenReturn(principalRoleWrapper);
    when(manifest.getAllActivatedCatalogRoleAndPrincipalRoles()).thenReturn(Set.of());
    doReturn(List.of())
        .when(authorizer)
        .findMissingPrivileges(
            any(PolarisPrincipal.class),
            ArgumentMatchers.any(),
            eq(PolarisAuthorizableOperation.ADD_ROOT_GRANT_TO_PRINCIPAL_ROLE),
            any(ResolvedIntent.class));

    AuthorizationRequest request =
        new AuthorizationRequest(
            principal,
            List.of(
                new RootPrivilegeGrantAuthorizationIntent(
                    PolarisAuthorizableOperation.ADD_ROOT_GRANT_TO_PRINCIPAL_ROLE,
                    PolarisSecurable.of(
                        new PathSegment(PolarisEntityType.PRINCIPAL_ROLE, "analytics-admin")))));

    AuthorizationDecision decision = authorizer.authorize(authzState, request);

    assertThat(decision.isAllowed()).isTrue();
    verify(authorizer)
        .findMissingPrivileges(
            eq(principal),
            eq(Set.of()),
            eq(PolarisAuthorizableOperation.ADD_ROOT_GRANT_TO_PRINCIPAL_ROLE),
            eq(new ResolvedIntent(List.of(rootWrapper), List.of(principalRoleWrapper))));
  }

  @Test
  void authorizeUsesRootTargetForListCatalogsRequestWithoutPrimaryTarget() {
    // Verify that new authorize SPI call without primary target uses root_container
    // for resolution and authorization
    PolarisAuthorizerImpl authorizer = spy(new PolarisAuthorizerImpl());
    PolarisResolutionManifest manifest = mock(PolarisResolutionManifest.class);
    AuthorizationState authzState = new AuthorizationState(manifest);
    PolarisResolvedPathWrapper rootWrapper = mock(PolarisResolvedPathWrapper.class);
    PolarisPrincipal principal = PolarisPrincipal.of("alice", AttributeMap.EMPTY, Set.of("role"));

    when(manifest.getRootContainerAuthorizationPath()).thenReturn(rootWrapper);
    when(manifest.getAllActivatedCatalogRoleAndPrincipalRoles()).thenReturn(Set.of());
    doReturn(List.of())
        .when(authorizer)
        .findMissingPrivileges(
            any(PolarisPrincipal.class),
            ArgumentMatchers.any(),
            eq(PolarisAuthorizableOperation.LIST_CATALOGS),
            any(ResolvedIntent.class));

    AuthorizationRequest request =
        new AuthorizationRequest(
            principal,
            List.of(new TargetlessAuthorizationIntent(PolarisAuthorizableOperation.LIST_CATALOGS)));

    AuthorizationDecision decision = authorizer.authorize(authzState, request);

    assertThat(decision.isAllowed()).isTrue();
    verify(authorizer)
        .findMissingPrivileges(
            eq(principal),
            eq(Set.of()),
            eq(PolarisAuthorizableOperation.LIST_CATALOGS),
            eq(new ResolvedIntent(List.of(rootWrapper), null)));
  }

  @Test
  void authorizeResolvesNamespaceTargetUsingCatalog() {
    // Verify authorize call that includes Catalog name in the PolarisSecurable
    // successfully resolves the correct namespace
    PolarisAuthorizerImpl authorizer = spy(new PolarisAuthorizerImpl());
    PolarisResolutionManifest manifest = mock(PolarisResolutionManifest.class);
    AuthorizationState authzState = new AuthorizationState(manifest);
    PolarisResolvedPathWrapper namespaceWrapper = mock(PolarisResolvedPathWrapper.class);
    PolarisPrincipal principal = PolarisPrincipal.of("alice", AttributeMap.EMPTY, Set.of("role"));

    when(manifest.getAuthorizationPath(
            ResolvedPathKey.of(List.of("ns"), PolarisEntityType.NAMESPACE), true))
        .thenReturn(namespaceWrapper);
    when(manifest.getAllActivatedCatalogRoleAndPrincipalRoles()).thenReturn(Set.of());
    doReturn(List.of())
        .when(authorizer)
        .findMissingPrivileges(
            any(PolarisPrincipal.class),
            ArgumentMatchers.any(),
            eq(PolarisAuthorizableOperation.LIST_NAMESPACES),
            any(ResolvedIntent.class));

    AuthorizationRequest request =
        new AuthorizationRequest(
            principal,
            List.of(
                new SingleTargetAuthorizationIntent(
                    PolarisAuthorizableOperation.LIST_NAMESPACES,
                    PolarisSecurable.of(
                        new PathSegment(PolarisEntityType.CATALOG, "catalog"),
                        new PathSegment(PolarisEntityType.NAMESPACE, "ns")))));

    AuthorizationDecision decision = authorizer.authorize(authzState, request);

    assertThat(decision.isAllowed()).isTrue();
    verify(manifest)
        .getAuthorizationPath(ResolvedPathKey.of(List.of("ns"), PolarisEntityType.NAMESPACE), true);
    verify(authorizer)
        .findMissingPrivileges(
            eq(principal),
            eq(Set.of()),
            eq(PolarisAuthorizableOperation.LIST_NAMESPACES),
            eq(new ResolvedIntent(List.of(namespaceWrapper), null)));
  }

  @Test
  void authorizeSingleOperationMultiIntentRequestEvaluatesSequentially() {
    PolarisAuthorizerImpl authorizer = spy(new PolarisAuthorizerImpl());
    PolarisResolutionManifest manifest = mock(PolarisResolutionManifest.class);
    AuthorizationState authzState = new AuthorizationState(manifest);
    PolarisResolvedPathWrapper firstCatalogWrapper = mock(PolarisResolvedPathWrapper.class);
    PolarisResolvedPathWrapper secondCatalogWrapper = mock(PolarisResolvedPathWrapper.class);
    PolarisPrincipal principal = PolarisPrincipal.of("alice", AttributeMap.EMPTY, Set.of("role"));

    when(manifest.getReferenceCatalogAuthorizationPath(true))
        .thenReturn(firstCatalogWrapper, secondCatalogWrapper);
    when(manifest.getAllActivatedCatalogRoleAndPrincipalRoles()).thenReturn(Set.of());
    doReturn(List.of())
        .when(authorizer)
        .findMissingPrivileges(
            any(PolarisPrincipal.class),
            ArgumentMatchers.any(),
            eq(PolarisAuthorizableOperation.GET_CATALOG),
            any(ResolvedIntent.class));

    AuthorizationDecision decision =
        authorizer.authorize(
            authzState,
            new AuthorizationRequest(
                principal,
                List.of(
                    new SingleTargetAuthorizationIntent(
                        PolarisAuthorizableOperation.GET_CATALOG,
                        PolarisSecurable.of(
                            new PathSegment(PolarisEntityType.CATALOG, "catalog1"))),
                    new SingleTargetAuthorizationIntent(
                        PolarisAuthorizableOperation.GET_CATALOG,
                        PolarisSecurable.of(
                            new PathSegment(PolarisEntityType.CATALOG, "catalog2"))))));

    assertThat(decision.isAllowed()).isTrue();
    verify(authorizer, times(1))
        .findMissingPrivileges(
            eq(principal),
            eq(Set.of()),
            eq(PolarisAuthorizableOperation.GET_CATALOG),
            eq(new ResolvedIntent(List.of(firstCatalogWrapper), null)));
    verify(authorizer, times(1))
        .findMissingPrivileges(
            eq(principal),
            eq(Set.of()),
            eq(PolarisAuthorizableOperation.GET_CATALOG),
            eq(new ResolvedIntent(List.of(secondCatalogWrapper), null)));
  }

  @Test
  void authorizeUpdateTableMultiIntentRequestEvaluatesSequentially() {
    PolarisAuthorizerImpl authorizer = spy(new PolarisAuthorizerImpl());
    PolarisResolutionManifest manifest = mock(PolarisResolutionManifest.class);
    AuthorizationState authzState = new AuthorizationState(manifest);
    PolarisResolvedPathWrapper tableWrapper = mock(PolarisResolvedPathWrapper.class);
    PolarisPrincipal principal = PolarisPrincipal.of("alice", AttributeMap.EMPTY, Set.of("role"));

    when(manifest.getAuthorizationPath(
            ResolvedPathKey.of(List.of("ns", "table"), PolarisEntityType.TABLE_LIKE), true))
        .thenReturn(tableWrapper);
    when(manifest.getAllActivatedCatalogRoleAndPrincipalRoles()).thenReturn(Set.of());
    doReturn(List.of())
        .when(authorizer)
        .findMissingPrivileges(
            any(PolarisPrincipal.class),
            ArgumentMatchers.any(),
            any(PolarisAuthorizableOperation.class),
            any(ResolvedIntent.class));

    PolarisSecurable tableTarget =
        PolarisSecurable.of(
            new PathSegment(PolarisEntityType.CATALOG, "catalog"),
            new PathSegment(PolarisEntityType.NAMESPACE, "ns"),
            new PathSegment(PolarisEntityType.TABLE_LIKE, "table"));

    AuthorizationDecision decision =
        authorizer.authorize(
            authzState,
            new AuthorizationRequest(
                principal,
                List.of(
                    new SingleTargetAuthorizationIntent(
                        PolarisAuthorizableOperation.REMOVE_TABLE_PROPERTIES, tableTarget),
                    new SingleTargetAuthorizationIntent(
                        PolarisAuthorizableOperation.SET_TABLE_SNAPSHOT_REF, tableTarget))));

    assertThat(decision.isAllowed()).isTrue();
    verify(authorizer, times(1))
        .findMissingPrivileges(
            eq(principal),
            eq(Set.of()),
            eq(PolarisAuthorizableOperation.REMOVE_TABLE_PROPERTIES),
            eq(new ResolvedIntent(List.of(tableWrapper), null)));
    verify(authorizer, times(1))
        .findMissingPrivileges(
            eq(principal),
            eq(Set.of()),
            eq(PolarisAuthorizableOperation.SET_TABLE_SNAPSHOT_REF),
            eq(new ResolvedIntent(List.of(tableWrapper), null)));
  }

  @Test
  void authorizationRequestThrowsWhenIntentsAreEmpty() {
    PolarisPrincipal principal = PolarisPrincipal.of("alice", AttributeMap.EMPTY, Set.of("role"));

    org.assertj.core.api.Assertions.assertThatThrownBy(
            () -> new AuthorizationRequest(principal, List.of()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("must contain at least one intent");
  }

  @Test
  void authorizeReturnsDenyDecision() {
    PolarisAuthorizerImpl authorizer = spy(new PolarisAuthorizerImpl());
    PolarisResolutionManifest manifest = mock(PolarisResolutionManifest.class);
    AuthorizationState authzState = new AuthorizationState(manifest);
    PolarisResolvedPathWrapper catalogWrapper = mock(PolarisResolvedPathWrapper.class);
    PolarisPrincipal principal = PolarisPrincipal.of("alice", AttributeMap.EMPTY, Set.of("role"));

    when(manifest.getReferenceCatalogAuthorizationPath(true)).thenReturn(catalogWrapper);
    when(manifest.getAllActivatedCatalogRoleAndPrincipalRoles()).thenReturn(Set.of());
    doReturn(false)
        .when(authorizer)
        .isAuthorized(
            any(PolarisPrincipal.class),
            ArgumentMatchers.any(),
            eq(PolarisAuthorizableOperation.GET_CATALOG),
            ArgumentMatchers.any(),
            ArgumentMatchers.<List<PolarisResolvedPathWrapper>>any());

    AuthorizationRequest request =
        new AuthorizationRequest(
            principal,
            List.of(
                new SingleTargetAuthorizationIntent(
                    PolarisAuthorizableOperation.GET_CATALOG,
                    PolarisSecurable.of(new PathSegment(PolarisEntityType.CATALOG, "catalog")))));

    AuthorizationDecision decision = authorizer.authorize(authzState, request);

    assertThat(decision.isAllowed()).isFalse();
    assertThat(decision.getMessage().orElseThrow()).contains("is not authorized");
  }

  // ----- Tests for server-side missing privilege logging -----

  @Test
  void authorizeLogsMissingPrivilegeDetailsServerSide() {
    PolarisAuthorizerImpl authorizer = new PolarisAuthorizerImpl();
    PolarisPrincipal principal = PolarisPrincipal.of("alice", AttributeMap.EMPTY, Set.of("reader"));
    PolarisResolvedPathWrapper namespace = resolvedPath(namespaceEntity("ns1"));
    PolarisResolutionManifest manifest = mock(PolarisResolutionManifest.class);
    when(manifest.getAllActivatedCatalogRoleAndPrincipalRoles()).thenReturn(Set.of());
    when(manifest.getAuthorizationPath(
            eq(ResolvedPathKey.of(List.of("ns1"), PolarisEntityType.NAMESPACE)),
            ArgumentMatchers.anyBoolean()))
        .thenReturn(namespace);
    AuthorizationRequest request =
        new AuthorizationRequest(
            principal,
            List.of(
                new SingleTargetAuthorizationIntent(
                    PolarisAuthorizableOperation.CREATE_TABLE_DIRECT,
                    PolarisSecurable.of(
                        new PathSegment(PolarisEntityType.CATALOG, "catalog"),
                        new PathSegment(PolarisEntityType.NAMESPACE, "ns1")))));

    assertThatThrownBy(
            () -> authorizer.authorize(new AuthorizationState(manifest), request).throwIfDenied())
        .isInstanceOf(ForbiddenException.class)
        // Client-facing message is generic (no missing privilege details).
        .hasMessage(
            "Principal 'alice' with activated PrincipalRoles '[reader]'"
                + " and activated grants via '[]' is not authorized for op CREATE_TABLE_DIRECT")
        .hasMessageNotContaining("TABLE_CREATE")
        .hasMessageNotContaining("NAMESPACE");
    // Server-side log contains the detailed missing privilege info (verified via log capture
    // in integration tests; unit tests here verify the exception message stays generic).
  }

  @Test
  void authorizeLogsAllMissingTargetPrivilegesWithoutShortCircuit() {
    // CREATE_TABLE_DIRECT_WITH_WRITE_DELEGATION requires both TABLE_CREATE and TABLE_WRITE_DATA
    // on the target namespace. With no grants at all, both should be logged server-side but NOT
    // exposed in the client-facing exception.
    PolarisAuthorizerImpl authorizer = new PolarisAuthorizerImpl();
    PolarisPrincipal principal = PolarisPrincipal.of("alice", AttributeMap.EMPTY, Set.of("reader"));
    PolarisResolvedPathWrapper namespace = resolvedPath(namespaceEntity("ns1"));
    PolarisResolutionManifest manifest = mock(PolarisResolutionManifest.class);
    when(manifest.getAllActivatedCatalogRoleAndPrincipalRoles()).thenReturn(Set.of());
    when(manifest.getAuthorizationPath(
            eq(ResolvedPathKey.of(List.of("ns1"), PolarisEntityType.NAMESPACE)),
            ArgumentMatchers.anyBoolean()))
        .thenReturn(namespace);
    AuthorizationRequest request =
        new AuthorizationRequest(
            principal,
            List.of(
                new SingleTargetAuthorizationIntent(
                    PolarisAuthorizableOperation.CREATE_TABLE_DIRECT_WITH_WRITE_DELEGATION,
                    PolarisSecurable.of(
                        new PathSegment(PolarisEntityType.CATALOG, "catalog"),
                        new PathSegment(PolarisEntityType.NAMESPACE, "ns1")))));

    assertThatThrownBy(
            () -> authorizer.authorize(new AuthorizationState(manifest), request).throwIfDenied())
        .isInstanceOf(ForbiddenException.class)
        // Generic client message.
        .hasMessage(
            "Principal 'alice' with activated PrincipalRoles '[reader]'"
                + " and activated grants via '[]' is not authorized for op CREATE_TABLE_DIRECT_WITH_WRITE_DELEGATION")
        // No privilege details leaked to client.
        .hasMessageNotContaining("TABLE_CREATE")
        .hasMessageNotContaining("TABLE_WRITE_DATA");
  }

  @Test
  void authorizeLogsSecondaryMissingPrivilegeServerSide() {
    // RENAME_TABLE: target privilege TABLE_DROP on the existing table; secondary privileges
    // TABLE_LIST and TABLE_CREATE on the destination namespace. Secondary details must NOT
    // appear in the client-facing exception.
    PolarisAuthorizerImpl authorizer = new PolarisAuthorizerImpl();
    PolarisPrincipal principal = PolarisPrincipal.of("alice", AttributeMap.EMPTY, Set.of("reader"));
    PolarisResolvedPathWrapper srcTable = resolvedPath(tableEntity("src_t"));
    PolarisResolvedPathWrapper dstNamespace = resolvedPath(namespaceEntity("dst_ns"));
    PolarisResolutionManifest manifest = mock(PolarisResolutionManifest.class);
    when(manifest.getAllActivatedCatalogRoleAndPrincipalRoles()).thenReturn(Set.of());
    when(manifest.getAuthorizationPath(
            eq(ResolvedPathKey.of(List.of("namespace", "src_t"), PolarisEntityType.TABLE_LIKE)),
            ArgumentMatchers.anyBoolean()))
        .thenReturn(srcTable);
    when(manifest.getAuthorizationPath(
            eq(ResolvedPathKey.of(List.of("dst_ns"), PolarisEntityType.NAMESPACE)),
            ArgumentMatchers.anyBoolean()))
        .thenReturn(dstNamespace);
    AuthorizationRequest request =
        new AuthorizationRequest(
            principal,
            List.of(
                new RenameAuthorizationIntent(
                    PolarisAuthorizableOperation.RENAME_TABLE,
                    PolarisSecurable.of(
                        new PathSegment(PolarisEntityType.CATALOG, "catalog"),
                        new PathSegment(PolarisEntityType.NAMESPACE, "namespace"),
                        new PathSegment(PolarisEntityType.TABLE_LIKE, "src_t")),
                    PolarisSecurable.of(
                        new PathSegment(PolarisEntityType.CATALOG, "catalog"),
                        new PathSegment(PolarisEntityType.NAMESPACE, "dst_ns")))));

    assertThatThrownBy(
            () -> authorizer.authorize(new AuthorizationState(manifest), request).throwIfDenied())
        .isInstanceOf(ForbiddenException.class)
        // Generic client message.
        .hasMessage(
            "Principal 'alice' with activated PrincipalRoles '[reader]'"
                + " and activated grants via '[]' is not authorized for op RENAME_TABLE")
        // No secondary details leaked to client.
        .hasMessageNotContaining("TABLE_DROP")
        .hasMessageNotContaining("TABLE_LIST")
        .hasMessageNotContaining("TABLE_CREATE")
        .hasMessageNotContaining("secondary");
  }

  @Test
  void findMissingPrivilegesReturnsEmptyWhenNothingRequiredFails() {
    // When the authorizer would say "yes", the helper must return an empty list — this is the
    // invariant relied on by isAuthorized.
    PolarisAuthorizerImpl authorizer = spy(new PolarisAuthorizerImpl());
    PolarisResolvedPathWrapper namespace = resolvedPath(namespaceEntity("ns1"));
    // Stub hasTransitivePrivilege to always return true so we exercise the empty-result branch
    // of findMissingPrivileges without rebuilding a full grant graph.
    doReturn(true)
        .when(authorizer)
        .hasTransitivePrivilege(
            any(PolarisPrincipal.class),
            ArgumentMatchers.any(),
            any(PolarisPrivilege.class),
            any(PolarisResolvedPathWrapper.class));

    List<PolarisAuthorizerImpl.MissingPrivilege> missing =
        authorizer.findMissingPrivileges(
            PolarisPrincipal.of("alice", AttributeMap.EMPTY, Set.of("reader")),
            Set.of(),
            PolarisAuthorizableOperation.CREATE_TABLE_DIRECT,
            new ResolvedIntent(List.of(namespace), null));

    assertThat(missing).isEmpty();
  }

  @Test
  void missingPrivilegeDescribeHandlesNullLeafGracefully() {
    // Defensive: the error-formatting path must never throw, even on partial mocks.
    PolarisAuthorizerImpl.MissingPrivilege m =
        PolarisAuthorizerImpl.MissingPrivilege.onTarget(
            PolarisPrivilege.TABLE_CREATE, mock(PolarisResolvedPathWrapper.class));

    assertThat(m.describe()).contains("TABLE_CREATE", "<unknown>");
  }

  // ----- helpers -----

  private static PolarisResolvedPathWrapper resolvedPath(PolarisEntity leaf) {
    // Single-entry path with no grants — the privilege check will always miss.
    return new PolarisResolvedPathWrapper(
        List.of(new ResolvedPolarisEntity(leaf, List.of(), List.of())));
  }

  private static PolarisEntity namespaceEntity(String name) {
    return new PolarisEntity.Builder()
        .setId(1)
        .setCatalogId(0)
        .setType(PolarisEntityType.NAMESPACE)
        .setSubType(PolarisEntitySubType.NULL_SUBTYPE)
        .setName(name)
        .build();
  }

  private static PolarisEntity tableEntity(String name) {
    return new PolarisEntity.Builder()
        .setId(2)
        .setCatalogId(0)
        .setType(PolarisEntityType.TABLE_LIKE)
        .setSubType(PolarisEntitySubType.ICEBERG_TABLE)
        .setName(name)
        .build();
  }
}
