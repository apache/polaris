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

import static org.apache.polaris.core.policy.PredefinedPolicyTypes.DATA_COMPACTION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.catalog.Namespace;
import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.PolarisDefaultDiagServiceImpl;
import org.apache.polaris.core.entity.PolarisBaseEntity;
import org.apache.polaris.core.entity.PolarisChangeTrackingVersions;
import org.apache.polaris.core.entity.PolarisEntity;
import org.apache.polaris.core.entity.PolarisEntitySubType;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.entity.PolarisGrantRecord;
import org.apache.polaris.core.entity.PolarisPrivilege;
import org.apache.polaris.core.persistence.dao.entity.BaseResult;
import org.apache.polaris.core.persistence.dao.entity.EntityResult;
import org.apache.polaris.core.persistence.dao.entity.LoadPolicyMappingsResult;
import org.apache.polaris.core.persistence.dao.entity.PolicyAttachmentResult;
import org.apache.polaris.core.persistence.dao.entity.PrivilegeResult;
import org.apache.polaris.core.persistence.dao.entity.ResolvedEntityResult;
import org.apache.polaris.core.policy.PolarisPolicyMappingRecord;
import org.apache.polaris.core.policy.PolicyEntity;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;
import org.mockito.Mockito;
import org.mockito.verification.VerificationMode;

/**
 * Unit tests for {@link AtomicOperationMetaStoreManager}, exercising the manager against a mocked
 * {@link BasePersistence}.
 */
public class AtomicOperationMetaStoreManagerTest {

  private static final long CATALOG_ID = 100L;
  private static final long ENTITY_ID = 200L;
  private static final long PARENT_ID = 50L;
  private static final String ENTITY_NAME = "catalog_admin";

  private BasePersistence metaStore;
  private PolarisCallContext callCtx;
  private AtomicOperationMetaStoreManager manager;

  @BeforeEach
  public void setUp() {
    metaStore = Mockito.mock(BasePersistence.class);
    callCtx = new PolarisCallContext(() -> "testRealm", metaStore);
    manager =
        new AtomicOperationMetaStoreManager(Clock.systemUTC(), new PolarisDefaultDiagServiceImpl());
  }

  private PolarisBaseEntity buildEntity(int entityVersion, int grantRecordsVersion) {
    return new PolarisBaseEntity.Builder()
        .catalogId(CATALOG_ID)
        .id(ENTITY_ID)
        .parentId(PARENT_ID)
        .typeCode(PolarisEntityType.CATALOG_ROLE.getCode())
        .subTypeCode(PolarisEntitySubType.NULL_SUBTYPE.getCode())
        .name(ENTITY_NAME)
        .entityVersion(entityVersion)
        .grantRecordsVersion(grantRecordsVersion)
        .createTimestamp(System.currentTimeMillis())
        .build();
  }

  /**
   * A concurrent writer bumps grant_records_version between lookupEntityVersions (t0=5) and
   * lookupEntity (t1=7). The returned grantRecordsVersion must come from the entity, so the pair
   * (entity, grantRecordsVersion) satisfies {@link ResolvedPolarisEntity}'s invariant.
   */
  @Test
  public void testRefreshPairsEntityWithItsOwnGrantRecordsVersion() {
    PolarisBaseEntity liveEntity = buildEntity(2, 7);

    when(metaStore.lookupEntityVersions(any(), any()))
        .thenReturn(List.of(new PolarisChangeTrackingVersions(2, 5)));
    when(metaStore.lookupEntity(any(), anyLong(), anyLong(), anyInt())).thenReturn(liveEntity);
    when(metaStore.loadAllGrantRecordsOnGrantee(any(), anyLong(), anyLong())).thenReturn(List.of());
    when(metaStore.loadAllGrantRecordsOnSecurable(any(), anyLong(), anyLong()))
        .thenReturn(List.of());

    ResolvedEntityResult result =
        manager.refreshResolvedEntity(
            callCtx, 1, 3, PolarisEntityType.CATALOG_ROLE, CATALOG_ID, ENTITY_ID);

    assertThat(result.isSuccess()).isTrue();
    assertThat(result.getEntity()).isNotNull();
    assertThat(result.getEntity().getGrantRecordsVersion()).isEqualTo(7);
    assertThat(result.getEntity().getEntityVersion()).isEqualTo(2);
    assertThat(result.getGrantRecordsVersion()).isEqualTo(7);
  }

  /** When entityVersion matches, the entity is not reloaded and the returned entity is null. */
  @Test
  public void testRefreshReturnsNullEntityWhenVersionUnchanged() {
    when(metaStore.lookupEntityVersions(any(), any()))
        .thenReturn(List.of(new PolarisChangeTrackingVersions(2, 9)));
    when(metaStore.loadAllGrantRecordsOnGrantee(any(), anyLong(), anyLong())).thenReturn(List.of());
    when(metaStore.loadAllGrantRecordsOnSecurable(any(), anyLong(), anyLong()))
        .thenReturn(List.of());

    ResolvedEntityResult result =
        manager.refreshResolvedEntity(
            callCtx, 2, 3, PolarisEntityType.CATALOG_ROLE, CATALOG_ID, ENTITY_ID);

    assertThat(result.isSuccess()).isTrue();
    assertThat(result.getEntity()).isNull();
    assertThat(result.getGrantRecordsVersion()).isEqualTo(9);
    assertThat(result.getEntityGrantRecords()).isNotNull();
    Mockito.verify(metaStore, Mockito.never()).lookupEntity(any(), anyLong(), anyLong(), anyInt());
  }

  @Test
  public void testRefreshReturnsNotFoundWhenEntityPurged() {
    when(metaStore.lookupEntityVersions(any(), any())).thenReturn(Collections.singletonList(null));

    ResolvedEntityResult result =
        manager.refreshResolvedEntity(
            callCtx, 1, 1, PolarisEntityType.CATALOG_ROLE, CATALOG_ID, ENTITY_ID);

    assertThat(result.getReturnStatus()).isEqualTo(BaseResult.ReturnStatus.ENTITY_NOT_FOUND);
  }

  /** Both versions match: no reloads, fast path. */
  @Test
  public void testRefreshIsNoopWhenNothingChanged() {
    when(metaStore.lookupEntityVersions(any(), any()))
        .thenReturn(List.of(new PolarisChangeTrackingVersions(4, 12)));

    ResolvedEntityResult result =
        manager.refreshResolvedEntity(
            callCtx, 4, 12, PolarisEntityType.CATALOG_ROLE, CATALOG_ID, ENTITY_ID);

    assertThat(result.isSuccess()).isTrue();
    assertThat(result.getEntity()).isNull();
    assertThat(result.getGrantRecordsVersion()).isEqualTo(12);
    assertThat(result.getEntityGrantRecords()).isNull();

    Mockito.verify(metaStore, Mockito.never()).lookupEntity(any(), anyLong(), anyLong(), anyInt());
    Mockito.verify(metaStore, Mockito.never())
        .loadAllGrantRecordsOnGrantee(any(), anyLong(), anyLong());
    Mockito.verify(metaStore, Mockito.never())
        .loadAllGrantRecordsOnSecurable(any(), anyLong(), anyLong());
  }

  /**
   * Caller's grants snapshot agrees with lookupEntityVersions (both 5) but a concurrent bump means
   * the reloaded entity carries gv=6. Grants must be reloaded so the caller receives a
   * (grantRecords, grantRecordsVersion) pair consistent with the reloaded entity.
   */
  @Test
  public void testRefreshReloadsGrantsWhenEntityCarriesNewerGrantRecordsVersion() {
    PolarisBaseEntity liveEntity = buildEntity(2, 6);

    when(metaStore.lookupEntityVersions(any(), any()))
        .thenReturn(List.of(new PolarisChangeTrackingVersions(2, 5)));
    when(metaStore.lookupEntity(any(), anyLong(), anyLong(), anyInt())).thenReturn(liveEntity);
    when(metaStore.loadAllGrantRecordsOnGrantee(any(), anyLong(), anyLong())).thenReturn(List.of());
    when(metaStore.loadAllGrantRecordsOnSecurable(any(), anyLong(), anyLong()))
        .thenReturn(List.of());

    ResolvedEntityResult result =
        manager.refreshResolvedEntity(
            callCtx, 1, 5, PolarisEntityType.CATALOG_ROLE, CATALOG_ID, ENTITY_ID);

    assertThat(result.isSuccess()).isTrue();
    assertThat(result.getEntity()).isNotNull();
    assertThat(result.getEntity().getGrantRecordsVersion()).isEqualTo(6);
    assertThat(result.getGrantRecordsVersion()).isEqualTo(6);
    assertThat(result.getEntityGrantRecords()).isNotNull();
    Mockito.verify(metaStore).loadAllGrantRecordsOnGrantee(any(), anyLong(), anyLong());
    Mockito.verify(metaStore).loadAllGrantRecordsOnSecurable(any(), anyLong(), anyLong());
  }

  @Test
  public void testRenameMapsConcurrentModificationToResultStatus() {
    PolarisBaseEntity current =
        new PolarisBaseEntity.Builder(buildEntity(1, 1)).name("my_role").build();
    PolarisEntity renamed =
        new PolarisEntity(new PolarisBaseEntity.Builder(current).name("my_role_renamed").build());

    when(metaStore.lookupEntity(any(), anyLong(), anyLong(), anyInt())).thenReturn(current);
    when(metaStore.lookupEntityIdAndSubTypeByName(
            any(), anyLong(), anyLong(), anyInt(), anyString()))
        .thenReturn(null);
    doThrow(new RetryOnConcurrencyException("entity concurrently modified"))
        .when(metaStore)
        .writeEntity(any(), any(), anyBoolean(), any());

    EntityResult result = manager.renameEntity(callCtx, null, current, null, renamed);

    assertThat(result.getReturnStatus())
        .isEqualTo(BaseResult.ReturnStatus.TARGET_ENTITY_CONCURRENTLY_MODIFIED);
  }

  /**
   * The grant record change and the grant records version increments of the grantee and the
   * securable are submitted together. When the securable was concurrently modified, both entities
   * are re-read and the whole change is submitted again, incrementing the grant records versions
   * that were re-read.
   *
   * @param concurrentGrantChange whether the concurrent modification is a grant change, which
   *     increments the grant records version of the securable, rather than an update of the
   *     securable, which increments its entity version
   */
  @ParameterizedTest
  @CsvSource({"true, false", "false, false", "true, true", "false, true"})
  public void testGrantRecordChangeIsRetriedOnConcurrentModification(
      boolean grant, boolean concurrentGrantChange) {
    PolarisBaseEntity role = buildRole(1, 3);
    PolarisBaseEntity table = buildTable(5, 3);
    PolarisBaseEntity updatedTable =
        concurrentGrantChange
            ? table.withGrantRecordsVersion(4)
            : new PolarisBaseEntity.Builder(table).entityVersion(6).build();

    when(metaStore.lookupEntity(any(), eq(CATALOG_ID), eq(ROLE_ID), anyInt())).thenReturn(role);
    when(metaStore.lookupEntity(any(), eq(CATALOG_ID), eq(TABLE_ID), anyInt()))
        .thenReturn(table, updatedTable);
    stubGrantRecordChangeFailure(grant, new RetryOnConcurrencyException("concurrent update"));

    PrivilegeResult result = grantOrRevoke(grant, role, table);

    assertThat(result.isSuccess()).isTrue();
    verifyGrantRecordChange(
        grant,
        times(1),
        List.of(role.withGrantRecordsVersion(4), table.withGrantRecordsVersion(4)),
        List.of(role, table));
    verifyGrantRecordChange(
        grant,
        times(1),
        List.of(
            role.withGrantRecordsVersion(4),
            updatedTable.withGrantRecordsVersion(updatedTable.getGrantRecordsVersion() + 1)),
        List.of(role, updatedTable));
    verify(metaStore, never()).writeEntity(any(), any(), anyBoolean(), any());
  }

  /**
   * When the grantee or the securable is still concurrently modified after all attempts, the grant
   * change fails with a result status rather than an exception.
   */
  @ParameterizedTest
  @CsvSource({"false, false", "true, false", "false, true", "true, true"})
  public void testGrantRecordChangeGivesUpAfterRepeatedConcurrentModifications(
      boolean grant, boolean usage) {
    PolarisBaseEntity role = buildRole(1, 3);
    PolarisBaseEntity table = buildTable(5, 3);
    RetryOnConcurrencyException failure = new RetryOnConcurrencyException("concurrent update");

    when(metaStore.lookupEntity(any(), eq(CATALOG_ID), eq(ROLE_ID), anyInt())).thenReturn(role);
    when(metaStore.lookupEntity(any(), eq(CATALOG_ID), eq(TABLE_ID), anyInt())).thenReturn(table);
    if (grant) {
      doThrow(failure).when(metaStore).writeToGrantRecords(any(), any(), anyList(), anyList());
    } else {
      doThrow(failure).when(metaStore).deleteFromGrantRecords(any(), any(), anyList(), anyList());
    }

    PrivilegeResult result = grantOrRevoke(grant, usage, role, table);

    assertThat(result.isSuccess()).isFalse();
    assertThat(result.getReturnStatus())
        .isEqualTo(BaseResult.ReturnStatus.TARGET_ENTITY_CONCURRENTLY_MODIFIED);
    verifyGrantRecordChange(
        grant,
        times(10),
        List.of(role.withGrantRecordsVersion(4), table.withGrantRecordsVersion(4)),
        List.of(role, table));
  }

  /** A grant whose securable is the grantee itself updates that entity only once. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testGrantRecordChangeOnGranteeItselfUpdatesItOnce(boolean grant) {
    PolarisBaseEntity role = buildRole(1, 3);

    when(metaStore.lookupEntity(any(), eq(CATALOG_ID), eq(ROLE_ID), anyInt())).thenReturn(role);

    PrivilegeResult result = grantOrRevoke(grant, role, role);

    assertThat(result.isSuccess()).isTrue();
    verifyGrantRecordChange(
        grant, times(1), List.of(role.withGrantRecordsVersion(4)), List.of(role));
  }

  private static final long ROLE_ID = 300L;
  private static final long TABLE_ID = 400L;

  @SuppressWarnings("SameParameterValue")
  private PolarisBaseEntity buildRole(int entityVersion, int grantRecordsVersion) {
    return new PolarisBaseEntity.Builder(buildEntity(entityVersion, grantRecordsVersion))
        .id(ROLE_ID)
        .build();
  }

  @SuppressWarnings("SameParameterValue")
  private PolarisBaseEntity buildTable(int entityVersion, int grantRecordsVersion) {
    return new PolarisBaseEntity.Builder(buildEntity(entityVersion, grantRecordsVersion))
        .id(TABLE_ID)
        .typeCode(PolarisEntityType.TABLE_LIKE.getCode())
        .subTypeCode(PolarisEntitySubType.ICEBERG_TABLE.getCode())
        .name("my_table")
        .build();
  }

  private PrivilegeResult grantOrRevoke(
      boolean grant, PolarisBaseEntity role, PolarisBaseEntity securable) {
    return grantOrRevoke(grant, false, role, securable);
  }

  /**
   * Grants or revokes a privilege on the securable to the role, or, if {@code usage} is set, the
   * usage of the securable (as a role) to the role.
   */
  private PrivilegeResult grantOrRevoke(
      boolean grant, boolean usage, PolarisBaseEntity role, PolarisBaseEntity securable) {
    if (!grant) {
      when(metaStore.lookupGrantRecord(any(), anyLong(), anyLong(), anyLong(), anyLong(), anyInt()))
          .thenReturn(
              new PolarisGrantRecord(
                  securable.getCatalogId(),
                  securable.getId(),
                  role.getCatalogId(),
                  role.getId(),
                  PolarisPrivilege.TABLE_WRITE_DATA.getCode()));
    }
    if (usage) {
      return grant
          ? manager.grantUsageOnRoleToGrantee(callCtx, null, securable, role)
          : manager.revokeUsageOnRoleFromGrantee(callCtx, null, securable, role);
    }
    return grant
        ? manager.grantPrivilegeOnSecurableToRole(
            callCtx, role, null, securable, PolarisPrivilege.TABLE_WRITE_DATA)
        : manager.revokePrivilegeOnSecurableFromRole(
            callCtx, role, null, securable, PolarisPrivilege.TABLE_WRITE_DATA);
  }

  /** A policy that was dropped after its mapping was read is skipped, not returned as null. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testLoadPoliciesSkipsConcurrentlyDroppedPolicies(boolean byType) {
    PolarisBaseEntity target = buildEntity(1, 1);
    PolicyEntity dropped = buildPolicy(300L, "dropped");
    PolicyEntity live = buildPolicy(301L, "live");
    List<PolarisPolicyMappingRecord> mappings =
        List.of(mappingRecord(target, dropped), mappingRecord(target, live));
    when(metaStore.lookupEntity(any(), eq(CATALOG_ID), eq(ENTITY_ID), anyInt())).thenReturn(target);
    when(metaStore.loadAllPoliciesOnTarget(any(), anyLong(), anyLong())).thenReturn(mappings);
    when(metaStore.loadPoliciesOnTargetByType(any(), anyLong(), anyLong(), anyInt()))
        .thenReturn(mappings);
    when(metaStore.lookupEntities(any(), anyList())).thenReturn(Arrays.asList(null, live));

    LoadPolicyMappingsResult result =
        byType
            ? manager.loadPoliciesOnEntityByType(callCtx, target, DATA_COMPACTION)
            : manager.loadPoliciesOnEntity(callCtx, target);

    assertThat(result.isSuccess()).isTrue();
    assertThat(result.getEntities()).containsExactly(live);
  }

  /** The mapping of a dropped policy does not block another policy of the same type. */
  @Test
  public void testAttachPolicyReplacesMappingOfDroppedPolicy() {
    PolarisBaseEntity target = buildEntity(1, 1);
    PolicyEntity policy = buildPolicy(301L, "live");
    PolarisPolicyMappingRecord stale = mappingRecord(target, buildPolicy(300L, "dropped"));
    doThrow(new PolicyMappingAlreadyExistsException(stale))
        .doNothing()
        .when(metaStore)
        .writeToPolicyMappingRecords(any(), any());
    when(metaStore.lookupEntity(
            any(), eq(CATALOG_ID), eq(301L), eq(PolarisEntityType.POLICY.getCode())))
        .thenReturn(policy);

    PolicyAttachmentResult result =
        manager.attachPolicyToEntity(callCtx, List.of(), target, List.of(), policy, Map.of());

    assertThat(result.isSuccess()).isTrue();
    verifyPolicyLookups(300L, 1);
    verify(metaStore).deleteFromPolicyMappingRecords(callCtx, stale);
    verify(metaStore, times(2)).writeToPolicyMappingRecords(callCtx, mappingRecord(target, policy));
  }

  /** Another policy that is attached while the mapping of a dropped policy is replaced is kept. */
  @Test
  public void testAttachPolicyKeepsConcurrentlyAttachedPolicy() {
    PolarisBaseEntity target = buildEntity(1, 1);
    PolicyEntity concurrent = buildPolicy(302L, "concurrent");
    PolarisPolicyMappingRecord stale = mappingRecord(target, buildPolicy(300L, "dropped"));
    doThrow(new PolicyMappingAlreadyExistsException(stale))
        .doThrow(new PolicyMappingAlreadyExistsException(mappingRecord(target, concurrent)))
        .when(metaStore)
        .writeToPolicyMappingRecords(any(), any());
    when(metaStore.lookupEntity(
            any(), eq(CATALOG_ID), eq(302L), eq(PolarisEntityType.POLICY.getCode())))
        .thenReturn(concurrent);

    PolicyAttachmentResult result =
        manager.attachPolicyToEntity(
            callCtx, List.of(), target, List.of(), buildPolicy(301L, "live"), Map.of());

    assertThat(result.getReturnStatus())
        .isEqualTo(BaseResult.ReturnStatus.POLICY_MAPPING_OF_SAME_TYPE_ALREADY_EXISTS);
    verifyPolicyLookups(300L, 1);
    verifyPolicyLookups(302L, 1);
    verify(metaStore).deleteFromPolicyMappingRecords(any(), any());
    verify(metaStore).deleteFromPolicyMappingRecords(callCtx, stale);
    verify(metaStore, times(2)).writeToPolicyMappingRecords(any(), any());
  }

  /** The mapping of a policy that was dropped while it was being attached is removed again. */
  @Test
  public void testAttachPolicyRemovesMappingOfConcurrentlyDroppedPolicy() {
    PolarisBaseEntity target = buildEntity(1, 1);
    PolicyEntity dropped = buildPolicy(300L, "dropped");

    PolicyAttachmentResult result =
        manager.attachPolicyToEntity(callCtx, List.of(), target, List.of(), dropped, Map.of());

    assertThat(result.getReturnStatus()).isEqualTo(BaseResult.ReturnStatus.ENTITY_NOT_FOUND);
    // The policy must be looked up after the write, otherwise a drop in between is missed.
    PolarisPolicyMappingRecord mapping = mappingRecord(target, dropped);
    InOrder inOrder = inOrder(metaStore);
    inOrder.verify(metaStore).writeToPolicyMappingRecords(callCtx, mapping);
    inOrder
        .verify(metaStore)
        .lookupEntity(callCtx, CATALOG_ID, 300L, PolarisEntityType.POLICY.getCode());
    inOrder.verify(metaStore).deleteFromPolicyMappingRecords(callCtx, mapping);
  }

  /** Attaching a policy gives up when mappings of dropped policies keep getting in the way. */
  @Test
  public void testAttachPolicyGivesUpAfterTooManyAttempts() {
    PolarisBaseEntity target = buildEntity(1, 1);
    PolarisPolicyMappingRecord stale = mappingRecord(target, buildPolicy(300L, "dropped"));
    doThrow(new PolicyMappingAlreadyExistsException(stale))
        .when(metaStore)
        .writeToPolicyMappingRecords(any(), any());

    PolicyAttachmentResult result =
        manager.attachPolicyToEntity(
            callCtx, List.of(), target, List.of(), buildPolicy(301L, "live"), Map.of());

    assertThat(result.getReturnStatus())
        .isEqualTo(BaseResult.ReturnStatus.POLICY_MAPPING_OF_SAME_TYPE_ALREADY_EXISTS);
    verifyPolicyLookups(300L, 5);
    verify(metaStore, times(5)).deleteFromPolicyMappingRecords(callCtx, stale);
    verify(metaStore, times(5)).writeToPolicyMappingRecords(any(), any());
  }

  /** The mapping of a policy that still exists is kept and reported as a conflict. */
  @Test
  public void testAttachPolicyKeepsMappingOfExistingPolicy() {
    PolarisBaseEntity target = buildEntity(1, 1);
    PolicyEntity existing = buildPolicy(300L, "existing");
    PolarisPolicyMappingRecord mapping = mappingRecord(target, existing);
    doThrow(new PolicyMappingAlreadyExistsException(mapping))
        .when(metaStore)
        .writeToPolicyMappingRecords(any(), any());
    when(metaStore.lookupEntity(
            any(), eq(CATALOG_ID), eq(300L), eq(PolarisEntityType.POLICY.getCode())))
        .thenReturn(existing);

    PolicyAttachmentResult result =
        manager.attachPolicyToEntity(
            callCtx, List.of(), target, List.of(), buildPolicy(301L, "other"), Map.of());

    assertThat(result.getReturnStatus())
        .isEqualTo(BaseResult.ReturnStatus.POLICY_MAPPING_OF_SAME_TYPE_ALREADY_EXISTS);
    verifyPolicyLookups(300L, 1);
    verify(metaStore, never()).deleteFromPolicyMappingRecords(any(), any());
  }

  private void verifyPolicyLookups(long policyId, int times) {
    verify(metaStore, times(times))
        .lookupEntity(callCtx, CATALOG_ID, policyId, PolarisEntityType.POLICY.getCode());
  }

  private static PolicyEntity buildPolicy(long id, String name) {
    return new PolicyEntity.Builder(Namespace.of("ns"), name, DATA_COMPACTION)
        .setCatalogId(CATALOG_ID)
        .setParentId(PARENT_ID)
        .setId(id)
        .build();
  }

  private static PolarisPolicyMappingRecord mappingRecord(
      PolarisBaseEntity target, PolicyEntity policy) {
    return new PolarisPolicyMappingRecord(
        target.getCatalogId(),
        target.getId(),
        policy.getCatalogId(),
        policy.getId(),
        policy.getPolicyTypeCode(),
        Map.of());
  }

  private void verifyGrantRecordChange(
      boolean grant,
      VerificationMode mode,
      List<PolarisBaseEntity> entities,
      List<PolarisBaseEntity> originalEntities) {
    if (grant) {
      verify(metaStore, mode).writeToGrantRecords(any(), any(), eq(entities), eq(originalEntities));
    } else {
      verify(metaStore, mode)
          .deleteFromGrantRecords(any(), any(), eq(entities), eq(originalEntities));
    }
  }

  private void stubGrantRecordChangeFailure(boolean grant, RetryOnConcurrencyException failure) {
    if (grant) {
      doThrow(failure)
          .doNothing()
          .when(metaStore)
          .writeToGrantRecords(any(), any(), anyList(), anyList());
    } else {
      doThrow(failure)
          .doNothing()
          .when(metaStore)
          .deleteFromGrantRecords(any(), any(), anyList(), anyList());
    }
  }
}
