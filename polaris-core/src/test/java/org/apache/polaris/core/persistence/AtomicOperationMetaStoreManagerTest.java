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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.PolarisDefaultDiagServiceImpl;
import org.apache.polaris.core.entity.PolarisBaseEntity;
import org.apache.polaris.core.entity.PolarisChangeTrackingVersions;
import org.apache.polaris.core.entity.PolarisEntity;
import org.apache.polaris.core.entity.PolarisEntityConstants;
import org.apache.polaris.core.entity.PolarisEntitySubType;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.entity.PolarisGrantRecord;
import org.apache.polaris.core.entity.PolarisPrincipalSecrets;
import org.apache.polaris.core.entity.PolarisPrivilege;
import org.apache.polaris.core.persistence.dao.entity.BaseResult;
import org.apache.polaris.core.persistence.dao.entity.EntityResult;
import org.apache.polaris.core.persistence.dao.entity.PrincipalSecretsResult;
import org.apache.polaris.core.persistence.dao.entity.PrivilegeResult;
import org.apache.polaris.core.persistence.dao.entity.ResolvedEntityResult;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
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

  /**
   * The new secret is already stored when the principal turns out to be concurrently modified. The
   * marker is then removed from the reloaded principal, which keeps the concurrent update.
   */
  @Test
  public void testRequiredRotationReturnsNewSecretAfterConcurrentEntityUpdate() {
    PolarisBaseEntity principal = buildPrincipal(1, 1, Map.of(), true);
    PolarisBaseEntity updatedPrincipal = buildPrincipal(2, 2, Map.of("team", "analytics"), true);
    PolarisPrincipalSecrets newSecrets = stubPrincipalRotation(principal, updatedPrincipal);
    doThrow(new RetryOnConcurrencyException("concurrent update"))
        .doNothing()
        .when(metaStore)
        .writeEntity(any(), any(), anyBoolean(), any());

    PrincipalSecretsResult result = rotatePrincipalSecrets();

    assertThat(result.isSuccess()).isTrue();
    assertThat(result.getPrincipalSecrets()).isSameAs(newSecrets);
    verifySecretsRotatedOnce();

    ArgumentCaptor<PolarisBaseEntity> written = ArgumentCaptor.forClass(PolarisBaseEntity.class);
    ArgumentCaptor<PolarisBaseEntity> original = ArgumentCaptor.forClass(PolarisBaseEntity.class);
    verify(metaStore, times(2)).writeEntity(any(), written.capture(), eq(true), original.capture());
    assertThat(original.getValue().getEntityVersion()).isEqualTo(2);
    assertThat(original.getValue().getGrantRecordsVersion()).isEqualTo(2);
    assertThat(written.getValue().getPropertiesAsMap()).containsEntry("team", "analytics");
    assertThat(written.getValue().getEntityVersion()).isEqualTo(3);
    assertThat(written.getValue().getGrantRecordsVersion()).isEqualTo(2);
    assertThat(written.getValue().getInternalPropertiesAsMap())
        .containsOnly(Map.entry(PolarisEntityConstants.getClientIdPropertyName(), CLIENT_ID));
  }

  /** The new secret is returned even if the marker cannot be removed after all attempts. */
  @Test
  public void testRequiredRotationReturnsNewSecretWhenMarkerCannotBeCleared() {
    PolarisPrincipalSecrets newSecrets =
        stubPrincipalRotation(buildPrincipal(1, 1, Map.of(), true));
    doThrow(new RetryOnConcurrencyException("concurrent update"))
        .when(metaStore)
        .writeEntity(any(), any(), anyBoolean(), any());

    PrincipalSecretsResult result = rotatePrincipalSecrets();

    assertThat(result.isSuccess()).isTrue();
    assertThat(result.getPrincipalSecrets()).isSameAs(newSecrets);
    verifySecretsRotatedOnce();
    verify(metaStore, times(10)).writeEntity(any(), any(), anyBoolean(), any());
  }

  @Test
  public void testRequiredRotationReturnsNewSecretWhenMarkerAlreadyCleared() {
    PolarisPrincipalSecrets newSecrets =
        stubPrincipalRotation(
            buildPrincipal(1, 1, Map.of(), true), buildPrincipal(2, 1, Map.of(), false));
    doThrow(new RetryOnConcurrencyException("concurrent update"))
        .when(metaStore)
        .writeEntity(any(), any(), anyBoolean(), any());

    PrincipalSecretsResult result = rotatePrincipalSecrets();

    assertThat(result.isSuccess()).isTrue();
    assertThat(result.getPrincipalSecrets()).isSameAs(newSecrets);
    verifySecretsRotatedOnce();
    verify(metaStore, times(1)).writeEntity(any(), any(), anyBoolean(), any());
  }

  @Test
  public void testRequiredRotationDoesNotRecreateConcurrentlyDroppedPrincipal() {
    PolarisPrincipalSecrets newSecrets =
        stubPrincipalRotation(buildPrincipal(1, 1, Map.of(), true), (PolarisBaseEntity) null);
    doThrow(new RetryOnConcurrencyException("concurrent drop"))
        .when(metaStore)
        .writeEntity(any(), any(), anyBoolean(), any());

    PrincipalSecretsResult result = rotatePrincipalSecrets();

    assertThat(result.isSuccess()).isTrue();
    assertThat(result.getPrincipalSecrets()).isSameAs(newSecrets);
    verifySecretsRotatedOnce();
    verify(metaStore, times(1)).writeEntity(any(), any(), anyBoolean(), any());
  }

  private static final long PRINCIPAL_ID = 500L;
  private static final String CLIENT_ID = "client-id";
  private static final String OLD_SECRET_HASH = "old-secret-hash";

  private PolarisBaseEntity buildPrincipal(
      int entityVersion,
      int grantRecordsVersion,
      Map<String, String> properties,
      boolean rotationRequired) {
    String clientIdProperty = PolarisEntityConstants.getClientIdPropertyName();
    return new PolarisBaseEntity.Builder()
        .catalogId(PolarisEntityConstants.getNullId())
        .id(PRINCIPAL_ID)
        .parentId(PolarisEntityConstants.getRootEntityId())
        .typeCode(PolarisEntityType.PRINCIPAL.getCode())
        .subTypeCode(PolarisEntitySubType.NULL_SUBTYPE.getCode())
        .name("bob")
        .entityVersion(entityVersion)
        .grantRecordsVersion(grantRecordsVersion)
        .propertiesAsMap(properties)
        .internalPropertiesAsMap(
            rotationRequired
                ? Map.of(
                    clientIdProperty,
                    CLIENT_ID,
                    PolarisEntityConstants.PRINCIPAL_CREDENTIAL_ROTATION_REQUIRED_STATE,
                    "true")
                : Map.of(clientIdProperty, CLIENT_ID))
        .build();
  }

  /**
   * Replaces the meta store with one that also stores secrets, which looks up the given states of
   * the principal in order, and returns the secrets that a rotation produces.
   */
  private PolarisPrincipalSecrets stubPrincipalRotation(
      PolarisBaseEntity principal, PolarisBaseEntity... reloadedPrincipals) {
    metaStore =
        Mockito.mock(
            BasePersistence.class,
            Mockito.withSettings().extraInterfaces(IntegrationPersistence.class));
    callCtx = new PolarisCallContext(() -> "testRealm", metaStore);
    PolarisPrincipalSecrets newSecrets = new PolarisPrincipalSecrets(PRINCIPAL_ID);
    when(metaStore.lookupEntity(any(), anyLong(), eq(PRINCIPAL_ID), anyInt()))
        .thenReturn(principal, reloadedPrincipals);
    when(((IntegrationPersistence) metaStore)
            .rotatePrincipalSecrets(any(), anyString(), anyLong(), anyBoolean(), anyString()))
        .thenReturn(newSecrets);
    return newSecrets;
  }

  private PrincipalSecretsResult rotatePrincipalSecrets() {
    return manager.rotatePrincipalSecrets(callCtx, CLIENT_ID, PRINCIPAL_ID, OLD_SECRET_HASH);
  }

  private void verifySecretsRotatedOnce() {
    verify((IntegrationPersistence) metaStore, times(1))
        .rotatePrincipalSecrets(
            any(), eq(CLIENT_ID), eq(PRINCIPAL_ID), eq(true), eq(OLD_SECRET_HASH));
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
