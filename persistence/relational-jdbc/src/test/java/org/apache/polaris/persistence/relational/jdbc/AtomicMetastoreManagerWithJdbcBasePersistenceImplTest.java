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
package org.apache.polaris.persistence.relational.jdbc;

import static org.apache.polaris.core.persistence.PrincipalSecretsGenerator.RANDOM_SECRETS;

import java.io.IOException;
import java.io.InputStream;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.sql.DataSource;
import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.PolarisDefaultDiagServiceImpl;
import org.apache.polaris.core.PolarisDiagnostics;
import org.apache.polaris.core.context.RealmContext;
import org.apache.polaris.core.entity.LocationBasedEntity;
import org.apache.polaris.core.entity.PolarisBaseEntity;
import org.apache.polaris.core.entity.PolarisEntity;
import org.apache.polaris.core.entity.PolarisEntityConstants;
import org.apache.polaris.core.entity.PolarisEntityCore;
import org.apache.polaris.core.entity.PolarisEntitySubType;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.persistence.AtomicOperationMetaStoreManager;
import org.apache.polaris.core.persistence.BasePersistence;
import org.apache.polaris.core.persistence.BasePolarisMetaStoreManagerTest;
import org.apache.polaris.core.persistence.LocationOverlapResult;
import org.apache.polaris.core.persistence.PolarisMetaStoreManager;
import org.apache.polaris.core.persistence.PolarisTestMetaStoreManager;
import org.apache.polaris.core.persistence.dao.entity.BaseResult;
import org.apache.polaris.core.persistence.dao.entity.EntityResult;
import org.apache.polaris.core.persistence.pagination.PageToken;
import org.assertj.core.api.Assertions;
import org.h2.jdbcx.JdbcConnectionPool;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

public abstract class AtomicMetastoreManagerWithJdbcBasePersistenceImplTest
    extends BasePolarisMetaStoreManagerTest {

  protected DatabaseType databaseType() {
    return DatabaseType.H2;
  }

  protected DataSource createDataSource() {
    // The schema is provided by the datasource, not by the persistence code: INIT creates the
    // schema (the DBA step in a real deployment) and selects it as the session schema on every
    // connection (the currentSchema/SCHEMA driver setting in a real deployment).
    return JdbcConnectionPool.create(
        String.format(
            "jdbc:h2:file:./build/test_data/polaris/db_%s"
                + ";INIT=CREATE SCHEMA IF NOT EXISTS POLARIS_SCHEMA\\;SET SCHEMA POLARIS_SCHEMA",
            databaseType().getDisplayName()),
        "sa",
        "");
  }

  protected InputStream openSchemaScript() {
    return databaseType().openInitScriptResource();
  }

  @Override
  protected PolarisTestMetaStoreManager createPolarisTestMetaStoreManager() {
    PolarisDiagnostics diagServices = new PolarisDefaultDiagServiceImpl();
    DatasourceOperations datasourceOperations;
    try {
      datasourceOperations =
          new DatasourceOperations(
              createDataSource(),
              SimpleRelationalJdbcConfiguration.forDatabaseType(databaseType()));
      try (InputStream scriptStream = openSchemaScript()) {
        datasourceOperations.executeScript(scriptStream);
      }
    } catch (SQLException | IOException e) {
      throw new RuntimeException(
          String.format("Error executing %s schema script: %s", databaseType(), e.getMessage()), e);
    }

    RealmContext realmContext = () -> "REALM";
    JdbcBasePersistenceImpl basePersistence =
        new JdbcBasePersistenceImpl(
            diagServices, datasourceOperations, RANDOM_SECRETS, realmContext.getRealmIdentifier());
    AtomicOperationMetaStoreManager metaStoreManager =
        new AtomicOperationMetaStoreManager(clock, diagServices);
    PolarisCallContext callCtx = new PolarisCallContext(realmContext, basePersistence);
    return new PolarisTestMetaStoreManager(metaStoreManager, callCtx);
  }

  @Test
  void testHasOverlappingSiblingsUsesStoredBaseLocation() {
    var metaStoreManager = polarisTestMetaStoreManager.polarisMetaStoreManager();
    var callContext = polarisTestMetaStoreManager.polarisCallContext();
    PolarisBaseEntity catalog =
        new PolarisBaseEntity(
            PolarisEntityConstants.getNullId(),
            metaStoreManager.generateNewEntityId(callContext).getId(),
            PolarisEntityType.CATALOG,
            PolarisEntitySubType.NULL_SUBTYPE,
            PolarisEntityConstants.getRootEntityId(),
            "overlap_test_catalog");
    catalog = metaStoreManager.createCatalog(callContext, catalog, List.of()).getCatalog();

    PolarisBaseEntity existingNamespace =
        buildLocationBasedNamespace(
            catalog,
            metaStoreManager.generateNewEntityId(callContext).getId(),
            "existing",
            "s3://bucket/warehouse/existing/");
    metaStoreManager.createEntityIfNotExists(
        callContext, List.of(PolarisEntity.toCore(catalog)), existingNamespace);

    TestLocationBasedEntity candidateNamespace =
        new TestLocationBasedEntity(
            buildLocationBasedNamespace(
                catalog,
                metaStoreManager.generateNewEntityId(callContext).getId(),
                "candidate",
                "s3://bucket/warehouse/existing/child"));

    Assertions.assertThat(
            metaStoreManager.hasOverlappingSiblings(
                callContext, candidateNamespace, Set.of(catalog.getId()), null))
        .isEqualTo(new LocationOverlapResult.Overlap("s3://bucket/warehouse/existing/"));

    TestLocationBasedEntity nonOverlappingNamespace =
        new TestLocationBasedEntity(
            buildLocationBasedNamespace(
                catalog,
                metaStoreManager.generateNewEntityId(callContext).getId(),
                "non_overlapping",
                "s3://bucket/warehouse/non-overlapping"));

    Assertions.assertThat(
            metaStoreManager.hasOverlappingSiblings(
                callContext, nonOverlappingNamespace, Set.of(catalog.getId()), null))
        .isEqualTo(new LocationOverlapResult.NoOverlap());

    // The persisted entity itself, e.g. when renamed, does not conflict with its own location.
    TestLocationBasedEntity renamedNamespace =
        new TestLocationBasedEntity(
            buildLocationBasedNamespace(
                catalog, existingNamespace.getId(), "renamed", "s3://bucket/warehouse/existing/"));

    Assertions.assertThat(
            metaStoreManager.hasOverlappingSiblings(
                callContext, renamedNamespace, Set.of(catalog.getId()), null))
        .isEqualTo(new LocationOverlapResult.NoOverlap());
  }

  @Test
  void testVisitCatalogEntitiesFiltersByCatalogTypeAndSubtype() {
    var metaStoreManager = polarisTestMetaStoreManager.polarisMetaStoreManager();
    var callContext = polarisTestMetaStoreManager.polarisCallContext();
    var catalog = createCatalog(metaStoreManager, callContext, "catalog_entity_visit");
    var otherCatalog = createCatalog(metaStoreManager, callContext, "other_catalog_entity_visit");
    var firstNamespace = createNamespace(metaStoreManager, callContext, catalog, "first");
    var secondNamespace = createNamespace(metaStoreManager, callContext, catalog, "second");
    var otherNamespace = createNamespace(metaStoreManager, callContext, otherCatalog, "other");
    var firstGeneric =
        createTableLike(
            metaStoreManager,
            callContext,
            catalog,
            firstNamespace,
            PolarisEntitySubType.GENERIC_TABLE,
            "generic");
    var secondGeneric =
        createTableLike(
            metaStoreManager,
            callContext,
            catalog,
            secondNamespace,
            PolarisEntitySubType.GENERIC_TABLE,
            "generic");
    var iceberg =
        createTableLike(
            metaStoreManager,
            callContext,
            catalog,
            firstNamespace,
            PolarisEntitySubType.ICEBERG_TABLE,
            "iceberg");
    createTableLike(
        metaStoreManager,
        callContext,
        otherCatalog,
        otherNamespace,
        PolarisEntitySubType.GENERIC_TABLE,
        "generic");

    var visitorFailure = new IllegalArgumentException("Invalid stored location");
    Assertions.assertThatThrownBy(() ->
            metaStoreManager.visitCatalogEntities(
                callContext,
                catalog.getId(),
                PolarisEntityType.TABLE_LIKE,
                PolarisEntitySubType.GENERIC_TABLE,
                entity -> {
                  throw visitorFailure;
                }))
        .isSameAs(visitorFailure);

    List<PolarisBaseEntity> visited = new ArrayList<>();
    Assertions.assertThat(
            metaStoreManager.visitCatalogEntities(
                callContext,
                catalog.getId(),
                PolarisEntityType.TABLE_LIKE,
                PolarisEntitySubType.GENERIC_TABLE,
                visited::add))
        .isTrue();
    Assertions.assertThat(visited)
        .extracting(PolarisBaseEntity::getId)
        .containsExactlyInAnyOrder(firstGeneric.getId(), secondGeneric.getId());

    visited.clear();
    Assertions.assertThat(
            metaStoreManager.visitCatalogEntities(
                callContext,
                catalog.getId(),
                PolarisEntityType.TABLE_LIKE,
                PolarisEntitySubType.ANY_SUBTYPE,
                visited::add))
        .isTrue();
    Assertions.assertThat(visited)
        .extracting(PolarisBaseEntity::getId)
        .containsExactlyInAnyOrder(firstGeneric.getId(), secondGeneric.getId(), iceberg.getId());

    visited.clear();
    Assertions.assertThat(
            metaStoreManager.visitCatalogEntities(
                callContext,
                catalog.getId(),
                PolarisEntityType.NAMESPACE,
                PolarisEntitySubType.ANY_SUBTYPE,
                visited::add))
        .isTrue();
    Assertions.assertThat(visited)
        .extracting(PolarisBaseEntity::getId)
        .containsExactlyInAnyOrder(firstNamespace.getId(), secondNamespace.getId());
  }

  private static PolarisBaseEntity createCatalog(
      PolarisMetaStoreManager metaStoreManager, PolarisCallContext callContext, String name) {
    var catalog =
        new PolarisBaseEntity(
            PolarisEntityConstants.getNullId(),
            metaStoreManager.generateNewEntityId(callContext).getId(),
            PolarisEntityType.CATALOG,
            PolarisEntitySubType.NULL_SUBTYPE,
            PolarisEntityConstants.getRootEntityId(),
            name);
    var result = metaStoreManager.createCatalog(callContext, catalog, List.of());
    Assertions.assertThat(result.isSuccess()).isTrue();
    return result.getCatalog();
  }

  private static PolarisBaseEntity createTableLike(
      PolarisMetaStoreManager metaStoreManager,
      PolarisCallContext callContext,
      PolarisBaseEntity catalog,
      PolarisBaseEntity namespace,
      PolarisEntitySubType subType,
      String name) {
    var table =
        new PolarisBaseEntity(
            catalog.getId(),
            metaStoreManager.generateNewEntityId(callContext).getId(),
            PolarisEntityType.TABLE_LIKE,
            subType,
            namespace.getId(),
            name);
    var result =
        metaStoreManager.createEntityIfNotExists(callContext, List.of(catalog, namespace), table);
    Assertions.assertThat(result.isSuccess()).isTrue();
    return result.getEntity();
  }

  @Test
  void dropCatalogListsAtMostTwoCatalogRoleIdentities() {
    var metaStoreManager = polarisTestMetaStoreManager.polarisMetaStoreManager();
    var callContext = polarisTestMetaStoreManager.polarisCallContext();
    PolarisBaseEntity catalog =
        new PolarisBaseEntity(
            PolarisEntityConstants.getNullId(),
            metaStoreManager.generateNewEntityId(callContext).getId(),
            PolarisEntityType.CATALOG,
            PolarisEntitySubType.NULL_SUBTYPE,
            PolarisEntityConstants.getRootEntityId(),
            "counted_catalog_roles");
    catalog = metaStoreManager.createCatalog(callContext, catalog, List.of()).getCatalog();

    BasePersistence spiedPersistence = Mockito.spy(callContext.getMetaStore());
    PolarisCallContext spiedCallContext =
        new PolarisCallContext(callContext.getRealmContext(), spiedPersistence);

    metaStoreManager.dropEntityIfExists(spiedCallContext, null, catalog, Map.of(), false);

    Mockito.verify(spiedPersistence, Mockito.never())
        .listFullEntities(
            Mockito.any(),
            Mockito.anyLong(),
            Mockito.anyLong(),
            Mockito.eq(PolarisEntityType.CATALOG_ROLE),
            Mockito.any(),
            Mockito.any(),
            Mockito.any(),
            Mockito.any());

    ArgumentCaptor<PageToken> pageToken = ArgumentCaptor.forClass(PageToken.class);
    Mockito.verify(spiedPersistence)
        .listEntities(
            Mockito.any(),
            Mockito.anyLong(),
            Mockito.anyLong(),
            Mockito.eq(PolarisEntityType.CATALOG_ROLE),
            Mockito.any(),
            pageToken.capture());
    Assertions.assertThat(pageToken.getValue().pageSize()).hasValue(2);
  }

  @Test
  void renameThatLosesTheRaceForItsNameReportsAlreadyExists() {
    var metaStoreManager = polarisTestMetaStoreManager.polarisMetaStoreManager();
    var callContext = polarisTestMetaStoreManager.polarisCallContext();
    PolarisBaseEntity catalog =
        new PolarisBaseEntity(
            PolarisEntityConstants.getNullId(),
            metaStoreManager.generateNewEntityId(callContext).getId(),
            PolarisEntityType.CATALOG,
            PolarisEntitySubType.NULL_SUBTYPE,
            PolarisEntityConstants.getRootEntityId(),
            "rename_race_catalog");
    catalog = metaStoreManager.createCatalog(callContext, catalog, List.of()).getCatalog();
    List<PolarisEntityCore> catalogPath = List.of(catalog);
    PolarisBaseEntity source =
        createNamespace(metaStoreManager, callContext, catalog, "source_namespace");
    PolarisBaseEntity taken =
        createNamespace(metaStoreManager, callContext, catalog, "taken_namespace");

    // Hide the taken name from the pre-check, as if another writer claimed it right after.
    BasePersistence spiedPersistence = Mockito.spy(callContext.getMetaStore());
    Mockito.doReturn(null)
        .when(spiedPersistence)
        .lookupEntityIdAndSubTypeByName(
            Mockito.any(),
            Mockito.anyLong(),
            Mockito.anyLong(),
            Mockito.anyInt(),
            Mockito.eq(taken.getName()));
    PolarisCallContext spiedCallContext =
        new PolarisCallContext(callContext.getRealmContext(), spiedPersistence);

    PolarisEntity renamed =
        new PolarisEntity(new PolarisBaseEntity.Builder(source).name(taken.getName()).build());
    EntityResult result =
        metaStoreManager.renameEntity(spiedCallContext, catalogPath, source, null, renamed);

    Assertions.assertThat(result.getReturnStatus())
        .isEqualTo(BaseResult.ReturnStatus.ENTITY_ALREADY_EXISTS);
    Assertions.assertThat(
            metaStoreManager
                .loadEntity(
                    callContext, catalog.getId(), source.getId(), PolarisEntityType.NAMESPACE)
                .getEntity()
                .getName())
        .isEqualTo("source_namespace");
  }

  private static PolarisBaseEntity createNamespace(
      PolarisMetaStoreManager metaStoreManager,
      PolarisCallContext callContext,
      PolarisBaseEntity catalog,
      String name) {
    PolarisBaseEntity namespace =
        new PolarisBaseEntity.Builder()
            .catalogId(catalog.getId())
            .parentId(catalog.getId())
            .id(metaStoreManager.generateNewEntityId(callContext).getId())
            .typeCode(PolarisEntityType.NAMESPACE.getCode())
            .subTypeCode(PolarisEntitySubType.NULL_SUBTYPE.getCode())
            .name(name)
            .propertiesAsMap(Map.of())
            .internalPropertiesAsMap(Map.of())
            .build();
    return metaStoreManager
        .createEntityIfNotExists(callContext, List.of(catalog), namespace)
        .getEntity();
  }

  private static PolarisBaseEntity buildLocationBasedNamespace(
      PolarisBaseEntity catalog, long entityId, String name, String baseLocation) {
    return new PolarisBaseEntity.Builder()
        .catalogId(catalog.getId())
        .parentId(catalog.getId())
        .id(entityId)
        .typeCode(PolarisEntityType.NAMESPACE.getCode())
        .subTypeCode(PolarisEntitySubType.NULL_SUBTYPE.getCode())
        .name(name)
        .propertiesAsMap(Map.of(PolarisEntityConstants.ENTITY_BASE_LOCATION, baseLocation))
        .internalPropertiesAsMap(Map.of())
        .build();
  }

  private static class TestLocationBasedEntity extends PolarisEntity
      implements LocationBasedEntity {
    TestLocationBasedEntity(PolarisBaseEntity sourceEntity) {
      super(sourceEntity);
    }

    @Override
    public String getBaseLocation() {
      return getPropertiesAsMap().get(PolarisEntityConstants.ENTITY_BASE_LOCATION);
    }
  }
}
