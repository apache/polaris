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
package org.apache.polaris.core.persistence;

import static org.apache.polaris.core.persistence.PrincipalSecretsGenerator.RANDOM_SECRETS;

import java.time.Clock;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.auth.PolarisPrincipal;
import org.apache.polaris.core.auth.PolarisPrincipalAttributes;
import org.apache.polaris.core.collection.AttributeMap;
import org.apache.polaris.core.collection.ImmutableAttributeMap;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.entity.PrincipalEntity;
import org.apache.polaris.core.persistence.resolver.Resolvable;
import org.apache.polaris.core.persistence.resolver.Resolver;
import org.apache.polaris.core.persistence.resolver.ResolverPath;
import org.apache.polaris.core.persistence.resolver.ResolverStatus;
import org.apache.polaris.core.persistence.transactional.TransactionalMetaStoreManagerImpl;
import org.apache.polaris.core.persistence.transactional.TreeMapMetaStore;
import org.apache.polaris.core.persistence.transactional.TreeMapTransactionalPersistenceImpl;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mockito;

public class ResolverTest extends BaseResolverTest {

  private final Clock clock = Clock.systemUTC();
  private PolarisCallContext callCtx;
  private PolarisTestMetaStoreManager tm;
  private TransactionalMetaStoreManagerImpl metaStoreManager;

  @Override
  protected PolarisCallContext callCtx() {
    if (callCtx == null) {
      TreeMapMetaStore store = new TreeMapMetaStore(diagServices);
      TreeMapTransactionalPersistenceImpl metaStore =
          new TreeMapTransactionalPersistenceImpl(
              diagServices, store, Mockito.mock(), RANDOM_SECRETS);
      callCtx = new PolarisCallContext(() -> "testRealm", metaStore);
    }
    return callCtx;
  }

  @Override
  protected PolarisMetaStoreManager metaStoreManager() {
    if (metaStoreManager == null) {
      metaStoreManager = new TransactionalMetaStoreManagerImpl(clock, diagServices);
    }
    return metaStoreManager;
  }

  @Override
  protected PolarisTestMetaStoreManager tm() {
    if (tm == null) {
      // bootstrap the meta store with our test schema
      tm = new PolarisTestMetaStoreManager(metaStoreManager(), callCtx());
    }
    return tm;
  }

  static Stream<Set<Resolvable>> selectionsNotInvolvingCaller() {
    return Stream.of(
        Set.of(Resolvable.REFERENCE_CATALOG),
        Set.of(Resolvable.REQUESTED_PATHS),
        Set.of(Resolvable.REQUESTED_TOP_LEVEL_ENTITIES),
        Set.of(Resolvable.REFERENCE_CATALOG, Resolvable.REQUESTED_PATHS),
        Set.of(Resolvable.REFERENCE_CATALOG, Resolvable.REQUESTED_TOP_LEVEL_ENTITIES),
        Set.of(Resolvable.REQUESTED_PATHS, Resolvable.REQUESTED_TOP_LEVEL_ENTITIES),
        Set.of(
            Resolvable.REFERENCE_CATALOG,
            Resolvable.REQUESTED_PATHS,
            Resolvable.REQUESTED_TOP_LEVEL_ENTITIES));
  }

  @ParameterizedTest
  @MethodSource("selectionsNotInvolvingCaller")
  public void testExternalCallerPrincipalIsNotResolvedFromMetastore(Set<Resolvable> selections) {
    Resolver resolver =
        new Resolver(
            diagServices,
            callCtx(),
            metaStoreManager(),
            PolarisPrincipal.of(
                "ext-user",
                ImmutableAttributeMap.builder()
                    .put(PolarisPrincipalAttributes.EXTERNAL_PRINCIPAL_ATTRIBUTE_KEY, true)
                    .build(),
                Set.of("ext-role")),
            null,
            "test");
    resolver.addPath(new ResolverPath(List.of("N1"), PolarisEntityType.NAMESPACE));
    // This principal is NOT the caller principal!
    resolver.addEntityByName(PolarisEntityType.PRINCIPAL, "P1");

    // Selections that do not involve the caller succeed without a stored principal.
    ResolverStatus status = resolver.resolveSelections(selections);
    Assertions.assertThat(status.getStatus()).isEqualTo(ResolverStatus.StatusEnum.SUCCESS);
    Assertions.assertThatThrownBy(resolver::getResolvedCallerPrincipal)
        .isInstanceOf(IllegalStateException.class);
    Assertions.assertThat(resolver.getResolvedCallerPrincipalRoles()).isEmpty();

    // Only what was selected is resolved.
    if (selections.contains(Resolvable.REFERENCE_CATALOG)
        || selections.contains(Resolvable.REQUESTED_PATHS)) {
      Assertions.assertThat(resolver.getResolvedReferenceCatalog()).isNotNull();
    }
    if (selections.contains(Resolvable.REQUESTED_PATHS)) {
      Assertions.assertThat(resolver.getResolvedPath())
          .last()
          .extracting(r -> r.getEntity().getName())
          .isEqualTo("N1");
    }
    if (selections.contains(Resolvable.REQUESTED_TOP_LEVEL_ENTITIES)) {
      Assertions.assertThat(resolver.getResolvedEntity(PolarisEntityType.PRINCIPAL, "P1"))
          .extracting(r -> r.getEntity().getId())
          .isEqualTo(P1.getId());
    }
  }

  @Test
  public void testExternalCallerPrincipalFailsWhenCallerResolutionIsRequested() {
    Resolver resolver =
        new Resolver(
            diagServices,
            callCtx(),
            metaStoreManager(),
            PolarisPrincipal.of(
                "ext-user",
                ImmutableAttributeMap.builder()
                    .put(PolarisPrincipalAttributes.EXTERNAL_PRINCIPAL_ATTRIBUTE_KEY, true)
                    .build(),
                Set.of()),
            null,
            null);

    Assertions.assertThat(resolver.resolveAll().getStatus())
        .isEqualTo(ResolverStatus.StatusEnum.CALLER_PRINCIPAL_DOES_NOT_EXIST);
  }

  @Test
  public void testMissingPathsRetainResolvedAncestors() {
    Resolver resolver = resolverForP1("test");
    ResolverPath missingTable =
        new ResolverPath(List.of("N1", "missing-table"), PolarisEntityType.TABLE_LIKE);
    resolver.addPath(missingTable);
    resolver.addPath(
        new ResolverPath(List.of("N5", "missing-ns", "table"), PolarisEntityType.TABLE_LIKE));
    resolver.addPath(new ResolverPath(List.of("R1"), PolarisEntityType.CATALOG_ROLE));

    ResolverStatus status = resolver.resolveAll();

    // The status reports the first path that is missing, and the paths after it are resolved too.
    Assertions.assertThat(status.getStatus())
        .isEqualTo(ResolverStatus.StatusEnum.PATH_COULD_NOT_BE_FULLY_RESOLVED);
    Assertions.assertThat(status.getFailedToResolvePath()).isEqualTo(missingTable);
    Assertions.assertThat(resolver.getResolvedPaths())
        .extracting(path -> path.stream().map(entity -> entity.getEntity().getName()).toList())
        .containsExactly(List.of("N1"), List.of("N5"), List.of("R1"));
    Assertions.assertThat(resolver.getResolvedReferenceCatalog()).isNotNull();
    Assertions.assertThat(resolver.getResolvedCatalogRoles()).isNotEmpty();
  }

  @Test
  public void testMissingCatalogRetainsCallerRolesAndTopLevelEntities() {
    Resolver resolver = resolverForP1("missing-catalog");
    resolver.addEntityByName(PolarisEntityType.PRINCIPAL, "missing-principal");
    resolver.addEntityByName(PolarisEntityType.PRINCIPAL, "P2");
    resolver.addEntityByName(PolarisEntityType.CATALOG_ROLE, "R1");
    resolver.addPath(new ResolverPath(List.of("N1", "T4"), PolarisEntityType.TABLE_LIKE));

    ResolverStatus status = resolver.resolveAll();

    Assertions.assertThat(status.getStatus())
        .isEqualTo(ResolverStatus.StatusEnum.ENTITY_COULD_NOT_BE_RESOLVED);
    Assertions.assertThat(status.getFailedToResolvedEntityName()).isEqualTo("missing-catalog");
    Assertions.assertThat(resolver.getResolvedReferenceCatalog()).isNull();
    Assertions.assertThat(resolver.getResolvedCallerPrincipalRoles()).isNotEmpty();
    Assertions.assertThat(resolver.getResolvedCatalogRoles()).isEmpty();
    Assertions.assertThat(resolver.getResolvedEntity(PolarisEntityType.PRINCIPAL, "P2"))
        .isNotNull();
    Assertions.assertThat(
            resolver.getResolvedEntity(PolarisEntityType.PRINCIPAL, "missing-principal"))
        .isNull();
  }

  private Resolver resolverForP1(String catalogName) {
    PolarisPrincipal principal =
        PolarisPrincipal.of(
            "P1",
            ImmutableAttributeMap.builder()
                .put(
                    PolarisPrincipalAttributes.PRINCIPAL_ENTITY_ATTRIBUTE_KEY,
                    PrincipalEntity.of(P1))
                .build(),
            Set.of("PR1"));
    return new Resolver(diagServices, callCtx(), metaStoreManager(), principal, null, catalogName);
  }

  @Test
  public void testResolveSelectionsSkipsCallerPrincipalForReferenceCatalog() {
    Resolver resolver =
        new Resolver(
            diagServices,
            callCtx(),
            metaStoreManager(),
            PolarisPrincipal.of("missing", AttributeMap.EMPTY, Set.of()),
            null,
            "test");
    ResolverStatus status = resolver.resolveSelections(Set.of(Resolvable.REFERENCE_CATALOG));
    Assertions.assertThat(status.getStatus()).isEqualTo(ResolverStatus.StatusEnum.SUCCESS);
  }

  @Test
  public void testResolveSelectionsSkipsCallerPrincipalForRequestedPaths() {
    Resolver pathResolver =
        new Resolver(
            diagServices,
            callCtx(),
            metaStoreManager(),
            PolarisPrincipal.of("missing", AttributeMap.EMPTY, Set.of()),
            null,
            "test");
    pathResolver.addPath(new ResolverPath(List.of("N1"), PolarisEntityType.NAMESPACE));
    ResolverStatus pathStatus = pathResolver.resolveSelections(Set.of(Resolvable.REQUESTED_PATHS));
    Assertions.assertThat(pathStatus.getStatus()).isEqualTo(ResolverStatus.StatusEnum.SUCCESS);
  }

  @Test
  public void testResolveSelectionsSkipsCallerPrincipalForRequestedTopLevelEntities() {
    Resolver entityResolver =
        new Resolver(
            diagServices,
            callCtx(),
            metaStoreManager(),
            PolarisPrincipal.of("missing", AttributeMap.EMPTY, Set.of()),
            null,
            null);
    entityResolver.addEntityByName(PolarisEntityType.PRINCIPAL, "P1");
    ResolverStatus entityStatus =
        entityResolver.resolveSelections(Set.of(Resolvable.REQUESTED_TOP_LEVEL_ENTITIES));
    Assertions.assertThat(entityStatus.getStatus()).isEqualTo(ResolverStatus.StatusEnum.SUCCESS);
  }

  @Test
  public void testResolveSelectionsRequiresCallerPrincipalForCallerCatalogRoles() {
    Resolver resolver =
        new Resolver(
            diagServices,
            callCtx(),
            metaStoreManager(),
            PolarisPrincipal.of(
                "missing",
                ImmutableAttributeMap.builder()
                    .put(
                        PolarisPrincipalAttributes.PRINCIPAL_ENTITY_ATTRIBUTE_KEY,
                        new PrincipalEntity.Builder().setName("missing").build())
                    .build(),
                Set.of()),
            null,
            "test");
    ResolverStatus status = resolver.resolveSelections(Set.of(Resolvable.CALLER_CATALOG_ROLES));
    Assertions.assertThat(status.getStatus())
        .isEqualTo(ResolverStatus.StatusEnum.CALLER_PRINCIPAL_DOES_NOT_EXIST);
  }

  @Test
  public void
      testResolveSelectionsRequestedTopLevelEntitiesWithCatalogRoleResolvesReferenceCatalog() {
    Resolver resolver =
        new Resolver(
            diagServices,
            callCtx(),
            metaStoreManager(),
            PolarisPrincipal.of("missing", AttributeMap.EMPTY, Set.of()),
            null,
            "test");
    resolver.addOptionalEntityByName(PolarisEntityType.CATALOG_ROLE, "role1");
    ResolverStatus status =
        resolver.resolveSelections(Set.of(Resolvable.REQUESTED_TOP_LEVEL_ENTITIES));
    Assertions.assertThat(status.getStatus()).isEqualTo(ResolverStatus.StatusEnum.SUCCESS);
    ResolvedPolarisEntity resolvedCatalog = resolver.getResolvedReferenceCatalog();
    Assertions.assertThat(resolvedCatalog).isNotNull();
    Assertions.assertThat(resolvedCatalog.getEntity().getName()).isEqualTo("test");
  }

  @Test
  public void testResolveSelectionsRequiresCallerPrincipalForCallerPrincipal() {
    Resolver resolver =
        new Resolver(
            diagServices,
            callCtx(),
            metaStoreManager(),
            PolarisPrincipal.of(
                "missing",
                ImmutableAttributeMap.builder()
                    .put(
                        PolarisPrincipalAttributes.PRINCIPAL_ENTITY_ATTRIBUTE_KEY,
                        new PrincipalEntity.Builder().setName("missing").build())
                    .build(),
                Set.of()),
            null,
            "test");
    ResolverStatus status = resolver.resolveSelections(Set.of(Resolvable.CALLER_PRINCIPAL));
    Assertions.assertThat(status.getStatus())
        .isEqualTo(ResolverStatus.StatusEnum.CALLER_PRINCIPAL_DOES_NOT_EXIST);
  }

  @Test
  public void testResolveSelectionsRequiresCallerPrincipalForCallerPrincipalRoles() {
    Resolver resolver =
        new Resolver(
            diagServices,
            callCtx(),
            metaStoreManager(),
            PolarisPrincipal.of(
                "missing",
                ImmutableAttributeMap.builder()
                    .put(
                        PolarisPrincipalAttributes.PRINCIPAL_ENTITY_ATTRIBUTE_KEY,
                        new PrincipalEntity.Builder().setName("missing").build())
                    .build(),
                Set.of()),
            null,
            "test");
    ResolverStatus status = resolver.resolveSelections(Set.of(Resolvable.CALLER_PRINCIPAL_ROLES));
    Assertions.assertThat(status.getStatus())
        .isEqualTo(ResolverStatus.StatusEnum.CALLER_PRINCIPAL_DOES_NOT_EXIST);
  }

  @Test
  public void testResolveSelectionsThrowsOnGetResolvedCallerPrincipal() {
    Resolver resolver =
        new Resolver(
            diagServices,
            callCtx(),
            metaStoreManager(),
            PolarisPrincipal.of("missing", AttributeMap.EMPTY, Set.of()),
            null,
            "test");
    ResolverStatus status = resolver.resolveSelections(Set.of(Resolvable.REFERENCE_CATALOG));
    Assertions.assertThat(status.getStatus()).isEqualTo(ResolverStatus.StatusEnum.SUCCESS);
    Assertions.assertThatThrownBy(resolver::getResolvedCallerPrincipal)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("caller_principal_not_resolved");
  }
}
