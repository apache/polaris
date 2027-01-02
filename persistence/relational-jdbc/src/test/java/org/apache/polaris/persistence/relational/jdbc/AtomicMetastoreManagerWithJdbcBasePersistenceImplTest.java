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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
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
import org.apache.polaris.core.persistence.dao.entity.LoadPolicyMappingsResult;
import org.apache.polaris.core.persistence.pagination.PageToken;
import org.apache.polaris.core.policy.PolarisPolicyMappingRecord;
import org.apache.polaris.core.policy.PolicyEntity;
import org.apache.polaris.core.policy.PredefinedPolicyTypes;
import org.assertj.core.api.Assertions;
import org.h2.jdbcx.JdbcConnectionPool;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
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

  /** A drop deletes the policy before its mappings, so a read can run between the two. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void loadPoliciesWhileAnAttachedPolicyIsDropped(boolean byType) {
    var metaStoreManager = polarisTestMetaStoreManager.polarisMetaStoreManager();
    var callContext = polarisTestMetaStoreManager.polarisCallContext();
    PolarisBaseEntity catalog = createCatalog(metaStoreManager, callContext, "policy_drop_catalog");
    List<PolarisEntityCore> catalogPath = List.of(catalog);
    PolarisBaseEntity target = createNamespace(metaStoreManager, callContext, catalog, "target");
    PolicyEntity dropped =
        createPolicy(
            metaStoreManager,
            callContext,
            catalog,
            "dropped_policy",
            PredefinedPolicyTypes.DATA_COMPACTION);
    PolicyEntity live =
        createPolicy(
            metaStoreManager,
            callContext,
            catalog,
            "live_policy",
            PredefinedPolicyTypes.METADATA_COMPACTION);
    for (PolicyEntity policy : List.of(dropped, live)) {
      Assertions.assertThat(
              metaStoreManager
                  .attachPolicyToEntity(
                      callContext, catalogPath, target, catalogPath, policy, Map.of())
                  .isSuccess())
          .isTrue();
    }

    // Load the policies of the target right before the drop deletes the mappings.
    AtomicReference<LoadPolicyMappingsResult> loaded = new AtomicReference<>();
    BasePersistence spiedPersistence = Mockito.spy(callContext.getMetaStore());
    Mockito.doAnswer(
            invocation -> {
              loaded.set(
                  byType
                      ? metaStoreManager.loadPoliciesOnEntityByType(
                          callContext, target, PredefinedPolicyTypes.DATA_COMPACTION)
                      : metaStoreManager.loadPoliciesOnEntity(callContext, target));
              return invocation.callRealMethod();
            })
        .when(spiedPersistence)
        .deleteAllEntityPolicyMappingRecords(
            Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any());
    PolarisCallContext spiedCallContext =
        new PolarisCallContext(callContext.getRealmContext(), spiedPersistence);
    Assertions.assertThat(
            metaStoreManager
                .dropEntityIfExists(spiedCallContext, catalogPath, dropped, Map.of(), true)
                .isSuccess())
        .isTrue();

    Assertions.assertThat(loaded.get()).isNotNull();
    Assertions.assertThat(loaded.get().isSuccess()).isTrue();
    Assertions.assertThat(loaded.get().getEntities())
        .extracting(PolarisBaseEntity::getId)
        .isEqualTo(byType ? List.of() : List.of(live.getId()));
  }

  /** A drop that ends right before the mapping is written cannot delete it, so the attach does. */
  @Test
  void attachPolicyWhileItIsDropped() {
    var metaStoreManager = polarisTestMetaStoreManager.polarisMetaStoreManager();
    var callContext = polarisTestMetaStoreManager.polarisCallContext();
    PolarisBaseEntity catalog =
        createCatalog(metaStoreManager, callContext, "policy_attach_catalog");
    List<PolarisEntityCore> catalogPath = List.of(catalog);
    PolarisBaseEntity target = createNamespace(metaStoreManager, callContext, catalog, "target");
    PolicyEntity dropped =
        createPolicy(
            metaStoreManager,
            callContext,
            catalog,
            "dropped_policy",
            PredefinedPolicyTypes.DATA_COMPACTION);

    BasePersistence spiedPersistence = Mockito.spy(callContext.getMetaStore());
    Mockito.doAnswer(
            invocation -> {
              Assertions.assertThat(
                      metaStoreManager
                          .dropEntityIfExists(callContext, catalogPath, dropped, Map.of(), true)
                          .isSuccess())
                  .isTrue();
              return invocation.callRealMethod();
            })
        .when(spiedPersistence)
        .writeToPolicyMappingRecords(Mockito.any(), Mockito.any());

    Assertions.assertThat(
            metaStoreManager
                .attachPolicyToEntity(
                    new PolarisCallContext(callContext.getRealmContext(), spiedPersistence),
                    catalogPath,
                    target,
                    catalogPath,
                    dropped,
                    Map.of())
                .getReturnStatus())
        .isEqualTo(BaseResult.ReturnStatus.ENTITY_NOT_FOUND);
    Assertions.assertThat(
            metaStoreManager.loadPoliciesOnEntity(callContext, target).getPolicyMappingRecords())
        .isEmpty();
  }

  /** The mapping that an interrupted drop leaves behind is skipped, and replaced when it blocks. */
  @Test
  void attachPolicyAfterAnInterruptedDrop() {
    var metaStoreManager = polarisTestMetaStoreManager.polarisMetaStoreManager();
    var callContext = polarisTestMetaStoreManager.polarisCallContext();
    PolarisBaseEntity catalog =
        createCatalog(metaStoreManager, callContext, "policy_interrupted_catalog");
    List<PolarisEntityCore> catalogPath = List.of(catalog);
    PolarisBaseEntity target = createNamespace(metaStoreManager, callContext, catalog, "target");
    PolicyEntity dropped =
        createPolicy(
            metaStoreManager,
            callContext,
            catalog,
            "dropped_policy",
            PredefinedPolicyTypes.DATA_COMPACTION);
    PolicyEntity other =
        createPolicy(
            metaStoreManager,
            callContext,
            catalog,
            "other_policy",
            PredefinedPolicyTypes.DATA_COMPACTION);
    Assertions.assertThat(
            metaStoreManager
                .attachPolicyToEntity(
                    callContext, catalogPath, target, catalogPath, dropped, Map.of())
                .isSuccess())
        .isTrue();

    BasePersistence spiedPersistence = Mockito.spy(callContext.getMetaStore());
    Mockito.doThrow(new RuntimeException("interrupted"))
        .when(spiedPersistence)
        .deleteAllEntityPolicyMappingRecords(
            Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any());
    PolarisCallContext spiedCallContext =
        new PolarisCallContext(callContext.getRealmContext(), spiedPersistence);
    Assertions.assertThatThrownBy(() ->
            metaStoreManager.dropEntityIfExists(
                spiedCallContext, catalogPath, dropped, Map.of(), true))
        .hasMessage("interrupted");

    LoadPolicyMappingsResult leftover = metaStoreManager.loadPoliciesOnEntity(callContext, target);
    Assertions.assertThat(leftover.getPolicyMappingRecords()).hasSize(1);
    Assertions.assertThat(leftover.getEntities()).isEmpty();

    Assertions.assertThat(
            metaStoreManager
                .attachPolicyToEntity(
                    callContext, catalogPath, target, catalogPath, other, Map.of())
                .isSuccess())
        .isTrue();
    Assertions.assertThat(
            metaStoreManager.loadPoliciesOnEntity(callContext, target).getPolicyMappingRecords())
        .extracting(PolarisPolicyMappingRecord::getPolicyId)
        .containsExactly(other.getId());
  }

  private static PolarisBaseEntity createCatalog(
      PolarisMetaStoreManager metaStoreManager, PolarisCallContext callContext, String name) {
    PolarisBaseEntity catalog =
        new PolarisBaseEntity(
            PolarisEntityConstants.getNullId(),
            metaStoreManager.generateNewEntityId(callContext).getId(),
            PolarisEntityType.CATALOG,
            PolarisEntitySubType.NULL_SUBTYPE,
            PolarisEntityConstants.getRootEntityId(),
            name);
    return metaStoreManager.createCatalog(callContext, catalog, List.of()).getCatalog();
  }

  private static PolicyEntity createPolicy(
      PolarisMetaStoreManager metaStoreManager,
      PolarisCallContext callContext,
      PolarisBaseEntity catalog,
      String name,
      PredefinedPolicyTypes policyType) {
    PolarisBaseEntity policy =
        new PolarisBaseEntity.Builder()
            .catalogId(catalog.getId())
            .parentId(catalog.getId())
            .id(metaStoreManager.generateNewEntityId(callContext).getId())
            .typeCode(PolarisEntityType.POLICY.getCode())
            .subTypeCode(PolarisEntitySubType.NULL_SUBTYPE.getCode())
            .name(name)
            .propertiesAsMap(
                Map.of(PolicyEntity.POLICY_TYPE_CODE_KEY, Integer.toString(policyType.getCode())))
            .internalPropertiesAsMap(Map.of())
            .build();
    return PolicyEntity.of(
        metaStoreManager
            .createEntityIfNotExists(callContext, List.of(catalog), policy)
            .getEntity());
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
