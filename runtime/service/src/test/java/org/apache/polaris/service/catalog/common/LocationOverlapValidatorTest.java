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

package org.apache.polaris.service.catalog.common;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.polaris.core.PolarisDiagnostics;
import org.apache.polaris.core.auth.PolarisPrincipal;
import org.apache.polaris.core.collection.AttributeMap;
import org.apache.polaris.core.config.FeatureConfiguration;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.context.CallContext;
import org.apache.polaris.core.context.RealmContext;
import org.apache.polaris.core.entity.CatalogEntity;
import org.apache.polaris.core.entity.NamespaceEntity;
import org.apache.polaris.core.entity.PolarisBaseEntity;
import org.apache.polaris.core.entity.PolarisEntity;
import org.apache.polaris.core.entity.PolarisEntitySubType;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.entity.table.IcebergTableLikeEntity;
import org.apache.polaris.core.exceptions.CommitConflictException;
import org.apache.polaris.core.persistence.LocationOverlapResult;
import org.apache.polaris.core.persistence.PolarisMetaStoreManager;
import org.apache.polaris.core.persistence.ResolvedPolarisEntity;
import org.apache.polaris.core.persistence.dao.entity.BaseResult;
import org.apache.polaris.core.persistence.dao.entity.ListEntitiesResult;
import org.apache.polaris.core.persistence.pagination.Page;
import org.apache.polaris.core.persistence.resolver.ResolutionManifestFactoryImpl;
import org.apache.polaris.core.persistence.resolver.Resolvable;
import org.apache.polaris.core.persistence.resolver.ResolvedPathKey;
import org.apache.polaris.core.persistence.resolver.Resolver;
import org.apache.polaris.core.persistence.resolver.ResolverFactory;
import org.apache.polaris.core.persistence.resolver.ResolverPath;
import org.apache.polaris.core.persistence.resolver.ResolverStatus;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class LocationOverlapValidatorTest {
  @Mock ResolverFactory resolverFactory;
  @Mock Resolver resolver;
  @Mock CallContext callContext;
  @Mock RealmContext realmContext;
  @Mock RealmConfig realmConfig;
  @Mock PolarisMetaStoreManager metaStoreManager;
  @Mock PolarisDiagnostics diagnostics;
  @Mock PolarisEntity ns1;
  @Mock PolarisEntity ns2;
  @Mock PolarisEntity table3;

  private LocationOverlapValidator validator;
  private ResolvedPolarisEntity rns1;
  private ResolvedPolarisEntity rns2;
  private ResolvedPolarisEntity rt3;

  @BeforeEach
  void setUp() {
    lenient().when(resolverFactory.createResolver(any(), any())).thenReturn(resolver);
    lenient()
        .when(resolver.resolveSelections(any()))
        .thenReturn(new ResolverStatus(ResolverStatus.StatusEnum.SUCCESS));
    rns1 = new ResolvedPolarisEntity(ns1, List.of(), List.of());
    rns2 = new ResolvedPolarisEntity(ns2, List.of(), List.of());
    rt3 = new ResolvedPolarisEntity(table3, List.of(), List.of());
    validator =
        new LocationOverlapValidator(
            callContext,
            new ResolutionManifestFactoryImpl(diagnostics, realmContext, resolverFactory),
            PolarisPrincipal.of("test", AttributeMap.EMPTY, Set.of()));
  }

  @Test
  void testOptimizedOverlapCheckFailsWhenChildNamespaceListingFails() {
    when(callContext.getRealmConfig()).thenReturn(realmConfig);
    when(realmConfig.getConfig(FeatureConfiguration.OPTIMIZED_SIBLING_CHECK)).thenReturn(true);
    when(metaStoreManager.hasOverlappingSiblings(any(), any(), any(), any()))
        .thenReturn(new LocationOverlapResult.NoOverlap());
    when(metaStoreManager.listEntities(
            any(),
            any(),
            eq(PolarisEntityType.NAMESPACE),
            eq(PolarisEntitySubType.ANY_SUBTYPE),
            any()))
        .thenReturn(
            new ListEntitiesResult(BaseResult.ReturnStatus.CATALOG_PATH_CANNOT_BE_RESOLVED, null));

    CatalogEntity catalog = new CatalogEntity.Builder().setName("catalog").setId(1L).build();
    NamespaceEntity target =
        new NamespaceEntity.Builder(Namespace.of("target"))
            .setCatalogId(catalog.getId())
            .setParentId(catalog.getId())
            .setBaseLocation("s3://bucket/target")
            .build();

    Assertions.assertThatThrownBy(
            () -> validator.validate(metaStoreManager, target, List.of(catalog), null))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("could not list namespaces");
  }

  @Test
  void testStagedLocationRejectsPathContainingAnAncestorNamespace() {
    CatalogEntity catalog = new CatalogEntity.Builder().setName("catalog").setId(1L).build();
    NamespaceEntity parent =
        new NamespaceEntity.Builder(Namespace.of("parent"))
            .setId(2L)
            .setCatalogId(catalog.getId())
            .setParentId(catalog.getId())
            .setBaseLocation("s3://bucket/nested/namespace")
            .build();
    when(metaStoreManager.listFullEntities(
            any(),
            eq(List.of(PolarisEntity.toCore(catalog))),
            eq(PolarisEntityType.TABLE_LIKE),
            eq(PolarisEntitySubType.ANY_SUBTYPE),
            any()))
        .thenReturn(Page.fromItems(List.of()));
    when(metaStoreManager.listFullEntities(
            any(),
            eq(List.of(PolarisEntity.toCore(catalog))),
            eq(PolarisEntityType.NAMESPACE),
            eq(PolarisEntitySubType.ANY_SUBTYPE),
            any()))
        .thenReturn(Page.fromItems(List.of(parent)));

    Assertions.assertThatThrownBy(() ->
            validator.validateStagedLocation(
                metaStoreManager, "s3://bucket/nested", List.of(catalog, parent)))
        .isInstanceOf(ForbiddenException.class)
        .hasMessage("Staged location overlaps an existing catalog location");
  }

  @ParameterizedTest
  @MethodSource("stagedViewMetadataConflicts")
  void testStagedLocationDoesNotDiscloseStoredViewMetadata(
      boolean catalogWideRead,
      String metadata,
      Class<? extends RuntimeException> errorType,
      String error) {
    CatalogEntity catalog = new CatalogEntity.Builder().setName("catalog").setId(1L).build();
    var view =
        new IcebergTableLikeEntity.Builder(
                PolarisEntitySubType.ICEBERG_VIEW, TableIdentifier.of("legacy"), metadata)
            .setId(2L)
            .setCatalogId(catalog.getId())
            .setParentId(catalog.getId())
            .build();
    if (catalogWideRead) {
      when(metaStoreManager.visitCatalogNamespacesAndTables(any(), eq(catalog.getId()), any()))
          .thenAnswer(invocation -> {
            Consumer<PolarisBaseEntity> visitor = invocation.getArgument(2);
            visitor.accept(view);
            return true;
          });
    } else {
      when(metaStoreManager.listFullEntities(
              any(),
              eq(List.of(PolarisEntity.toCore(catalog))),
              eq(PolarisEntityType.TABLE_LIKE),
              eq(PolarisEntitySubType.ANY_SUBTYPE),
              any()))
          .thenReturn(Page.fromItems(List.of(view)));
    }

    Assertions.assertThatThrownBy(() ->
            validator.validateStagedLocation(
                metaStoreManager, "s3://bucket/path", List.of(catalog)))
        .isInstanceOf(errorType)
        .hasMessage(error)
        .hasNoCause();
  }

  static List<Arguments> stagedViewMetadataConflicts() {
    return List.of(
        Arguments.of(
            false,
            "s3://bucket/path/metadata/old.json",
            ForbiddenException.class,
            "Staged location overlaps an existing catalog location"),
        Arguments.of(
            true,
            "s3://bucket/path/metadata/old.json",
            ForbiddenException.class,
            "Staged location overlaps an existing catalog location"),
        Arguments.of(
            false,
            "file:/invalid path/metadata/old.json",
            IllegalArgumentException.class,
            "Staged credential vending requires valid stored locations"),
        Arguments.of(
            true,
            "file:/invalid path/metadata/old.json",
            IllegalArgumentException.class,
            "Staged credential vending requires valid stored locations"));
  }

  @Test
  void testStagedLocationRequiresRecordedIcebergWritePaths() {
    CatalogEntity catalog = new CatalogEntity.Builder().setName("catalog").setId(1L).build();
    var legacyTable =
        new IcebergTableLikeEntity.Builder(
                PolarisEntitySubType.ICEBERG_TABLE,
                TableIdentifier.of("legacy_table"),
                "s3://bucket/existing/metadata/current.json")
            .setId(2L)
            .setCatalogId(catalog.getId())
            .setParentId(catalog.getId())
            .setBaseLocation("s3://bucket/existing")
            .build();
    when(metaStoreManager.listFullEntities(
            any(),
            eq(List.of(PolarisEntity.toCore(catalog))),
            eq(PolarisEntityType.TABLE_LIKE),
            eq(PolarisEntitySubType.ANY_SUBTYPE),
            any()))
        .thenReturn(Page.fromItems(List.of(legacyTable)));

    Assertions.assertThatThrownBy(() ->
            validator.validateStagedLocation(
                metaStoreManager, "s3://bucket/assigned", List.of(catalog)))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("requires recorded locations");
  }

  @Test
  void testFailedLocationSiblingResolutionException() {
    when(resolver.resolveSelections(any()))
        .thenReturn(new ResolverStatus(PolarisEntityType.TABLE_LIKE, "test-name"));
    Assertions.assertThatThrownBy(() -> validator.resolveOptionalPaths(List.of(), "test"))
        .isInstanceOf(CommitConflictException.class)
        .hasMessageContaining("Unable to resolve sibling entities to validate location")
        .hasMessageContaining("test-name")
        .hasMessageContaining(ResolverStatus.StatusEnum.ENTITY_COULD_NOT_BE_RESOLVED.name());

    when(resolver.resolveSelections(any()))
        .thenReturn(
            new ResolverStatus(
                new ResolverPath(
                    List.of("ns1", "ns2", "table3"), PolarisEntityType.TABLE_LIKE, true),
                123));
    Assertions.assertThatThrownBy(() -> validator.resolveOptionalPaths(List.of(), "test"))
        .isInstanceOf(CommitConflictException.class)
        .hasMessageContaining("Unable to resolve sibling entities to validate location")
        .hasMessageContaining("ns1.ns2.table3")
        .hasMessageContaining("failed index: 123")
        .hasMessageContaining(ResolverStatus.StatusEnum.PATH_COULD_NOT_BE_FULLY_RESOLVED.name());
  }

  @Test
  void testLocationSiblingResolution() {
    ResolvedPathKey k1 = ResolvedPathKey.ofTableLike(TableIdentifier.of("ns1", "ns2", "t3"));
    ResolvedPathKey k2 = ResolvedPathKey.ofTableLike(TableIdentifier.of("missing"));
    ResolvedPathKey k3 = ResolvedPathKey.ofNamespace(Namespace.of("ns1", "ns2"));
    ResolvedPathKey k4 = ResolvedPathKey.ofNamespace(Namespace.of("ns1", "ns2", "partial"));

    List<List<ResolvedPolarisEntity>> resolved = new ArrayList<>();
    resolved.add(List.of(rns1, rns2, rt3));
    resolved.add(List.of());
    resolved.add(List.of(rns1, rns2));
    resolved.add(List.of(rns1, rns2));

    when(resolver.getResolvedPaths()).thenReturn(resolved);
    List<PolarisEntity> entities = validator.resolveOptionalPaths(List.of(k1, k2, k3, k4), "test");
    assertThat(entities).hasSize(2);
    assertThat(entities.get(0)).isSameAs(table3);
    assertThat(entities.get(1)).isSameAs(ns2);

    verify(resolver)
        .resolveSelections(Set.of(Resolvable.REFERENCE_CATALOG, Resolvable.REQUESTED_PATHS));
  }
}
