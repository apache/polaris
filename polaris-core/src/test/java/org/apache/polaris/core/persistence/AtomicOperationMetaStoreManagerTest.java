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

import static org.apache.polaris.core.persistence.AtomicOperationMetaStoreManager.MAX_GRANT_RECORD_CHANGE_ATTEMPTS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.PolarisDefaultDiagServiceImpl;
import org.apache.polaris.core.entity.PolarisBaseEntity;
import org.apache.polaris.core.entity.PolarisChangeTrackingVersions;
import org.apache.polaris.core.entity.PolarisEntity;
import org.apache.polaris.core.entity.PolarisEntityConstants;
import org.apache.polaris.core.entity.PolarisEntityId;
import org.apache.polaris.core.entity.PolarisEntitySubType;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.entity.PolarisGrantRecord;
import org.apache.polaris.core.entity.PolarisPrivilege;
import org.apache.polaris.core.persistence.dao.entity.BaseResult;
import org.apache.polaris.core.persistence.dao.entity.DropEntityResult;
import org.apache.polaris.core.persistence.dao.entity.EntityResult;
import org.apache.polaris.core.persistence.dao.entity.PrivilegeResult;
import org.apache.polaris.core.persistence.dao.entity.ResolvedEntityResult;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;
import org.mockito.verification.VerificationMode;
import org.slf4j.LoggerFactory;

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

  /** The waits requested between retries; nothing actually sleeps. */
  private final List<Long> retryDelays = new ArrayList<>();

  @BeforeEach
  public void setUp() {
    metaStore = Mockito.mock(BasePersistence.class);
    callCtx = new PolarisCallContext(() -> "testRealm", metaStore);
    manager = newManager(retryDelays::add);
  }

  @AfterEach
  public void clearInterruptStatus() {
    Thread.interrupted();
  }

  private static AtomicOperationMetaStoreManager newManager(RetryBackoff.Sleeper retrySleeper) {
    return new AtomicOperationMetaStoreManager(
        Clock.systemUTC(), new PolarisDefaultDiagServiceImpl(), retrySleeper);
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
        times(MAX_GRANT_RECORD_CHANGE_ATTEMPTS),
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
   * Dropping a table increments the grant records version of the roles it was granted to. When such
   * a role is concurrently modified, for example because another table granted to it is dropped at
   * the same time, the role is re-read and the increment is retried. The table is already deleted
   * at this point, so a failure would leave its files without a cleanup task.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testDropRetriesGrantRecordsVersionUpdateOnConcurrentModification(
      boolean concurrentGrantChange) {
    PolarisBaseEntity role = buildRole(1, 3);
    PolarisBaseEntity updatedRole =
        concurrentGrantChange
            ? role.withGrantRecordsVersion(4)
            : new PolarisBaseEntity.Builder(role).entityVersion(2).build();
    PolarisBaseEntity table = buildTable(5, 3);
    stubDropOfGrantedTable(table, role);
    when(metaStore.lookupEntity(any(), eq(CATALOG_ID), eq(ROLE_ID), anyInt()))
        .thenReturn(updatedRole);
    stubConcurrentModification(metaStore, role);

    DropEntityResult result = manager.dropEntityIfExists(callCtx, null, table, Map.of(), true);

    assertThat(result.isSuccess()).isTrue();
    assertThat(result.getCleanupTaskId()).isEqualTo(TASK_ID);
    verify(metaStore)
        .writeEntity(
            any(),
            eq(updatedRole.withGrantRecordsVersion(updatedRole.getGrantRecordsVersion() + 1)),
            eq(false),
            eq(updatedRole));
    assertThat(retryDelays).hasSize(1);
    verifyCleanupTaskCreated();
  }

  /**
   * A role with several privileges on the table is updated once, so it can't conflict with itself.
   */
  @Test
  public void testDropIncrementsGrantRecordsVersionOncePerRelatedEntity() {
    PolarisBaseEntity role = buildRole(1, 3);
    PolarisBaseEntity table = buildTable(5, 3);
    stubDropOfGrantedTable(table, role);
    when(metaStore.loadAllGrantRecordsOnSecurable(any(), eq(CATALOG_ID), eq(TABLE_ID)))
        .thenReturn(
            List.of(
                tableGrant(ROLE_ID, PolarisPrivilege.TABLE_READ_DATA),
                tableGrant(ROLE_ID, PolarisPrivilege.TABLE_WRITE_DATA)));

    DropEntityResult result = manager.dropEntityIfExists(callCtx, null, table, Map.of(), true);

    assertThat(result.isSuccess()).isTrue();
    verify(metaStore).lookupEntities(any(), eq(List.of(new PolarisEntityId(CATALOG_ID, ROLE_ID))));
    verify(metaStore).writeEntity(any(), eq(role.withGrantRecordsVersion(4)), eq(false), eq(role));
    assertThat(retryDelays).isEmpty();
  }

  /** A role that is dropped while the table is being dropped needs no version increment. */
  @Test
  public void testDropSkipsGrantRecordsVersionUpdateOfConcurrentlyDroppedEntity() {
    PolarisBaseEntity role = buildRole(1, 3);
    PolarisBaseEntity table = buildTable(5, 3);
    stubDropOfGrantedTable(table, role);
    when(metaStore.lookupEntity(any(), eq(CATALOG_ID), eq(ROLE_ID), anyInt())).thenReturn(null);
    stubConcurrentModification(metaStore, role);

    DropEntityResult result = manager.dropEntityIfExists(callCtx, null, table, Map.of(), true);

    assertThat(result.isSuccess()).isTrue();
    verifyWriteAttempts(ROLE_ID, 1);
    verify(metaStore, times(1)).lookupEntity(any(), eq(CATALOG_ID), eq(ROLE_ID), anyInt());
    assertThat(retryDelays).hasSize(1);
    verifyCleanupTaskCreated();
  }

  /**
   * The table cannot be restored when the role is still concurrently modified after all attempts,
   * so the drop completes without the version increment rather than losing the cleanup task. The
   * other roles are still updated.
   */
  @Test
  public void testDropCompletesAfterRepeatedConcurrentModifications() {
    PolarisBaseEntity role = buildRole(1, 3);
    PolarisBaseEntity otherRole =
        new PolarisBaseEntity.Builder(buildRole(1, 7)).id(OTHER_ROLE_ID).build();
    PolarisBaseEntity table = buildTable(5, 3);
    stubDropOfGrantedTable(table, role, otherRole);
    when(metaStore.lookupEntity(any(), eq(CATALOG_ID), eq(ROLE_ID), anyInt())).thenReturn(role);
    stubConcurrentModification(metaStore, role);

    DropEntityResult result = manager.dropEntityIfExists(callCtx, null, table, Map.of(), true);

    assertThat(result.isSuccess()).isTrue();
    verifyWriteAttempts(ROLE_ID, MAX_GRANT_RECORD_CHANGE_ATTEMPTS);
    // neither waits nor reads after the last attempt
    verify(metaStore, times(MAX_GRANT_RECORD_CHANGE_ATTEMPTS - 1))
        .lookupEntity(any(), eq(CATALOG_ID), eq(ROLE_ID), anyInt());
    assertThat(retryDelays).hasSize(MAX_GRANT_RECORD_CHANGE_ATTEMPTS - 1);
    verify(metaStore)
        .writeEntity(any(), eq(otherRole.withGrantRecordsVersion(8)), eq(false), eq(otherRole));
    verifyCleanupTaskCreated();
  }

  /** The message of a concurrent modification can contain the entity name, so it isn't logged. */
  @Test
  public void testDropDoesNotLogNamesOnConcurrentModification() {
    PolarisBaseEntity role = buildRole(1, 3);
    PolarisBaseEntity table = buildTable(5, 3);
    stubDropOfGrantedTable(table, role);
    when(metaStore.lookupEntity(any(), eq(CATALOG_ID), eq(ROLE_ID), anyInt())).thenReturn(role);
    stubConcurrentModification(metaStore, role);

    Logger logger = (Logger) LoggerFactory.getLogger(AtomicOperationMetaStoreManager.class);
    Level originalLevel = logger.getLevel();
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    logger.addAppender(appender);
    logger.setLevel(Level.DEBUG);
    try {
      manager.dropEntityIfExists(callCtx, null, table, Map.of(), true);
    } finally {
      logger.setLevel(originalLevel);
      logger.detachAppender(appender);
    }

    assertThat(appender.list)
        .hasSize(MAX_GRANT_RECORD_CHANGE_ATTEMPTS)
        .allSatisfy(event -> {
          assertThat(event.getThrowableProxy()).isNull();
          assertThat(event.getFormattedMessage())
              .contains("catalogId=" + CATALOG_ID, "id=" + ROLE_ID, "type=CATALOG_ROLE")
              .doesNotContain(role.getName(), table.getName());
        });
    assertThat(appender.list).filteredOn(event -> event.getLevel() == Level.WARN).hasSize(1);
  }

  /**
   * An interrupt while waiting for a retry stops the retries, but not the drop. Persistence calls
   * can fail on an interrupted thread, so the interrupt status is restored only after the cleanup
   * task was created.
   */
  @Test
  public void testInterruptedDropCreatesCleanupTask() {
    PolarisBaseEntity role = buildRole(1, 3);
    PolarisBaseEntity otherRole =
        new PolarisBaseEntity.Builder(buildRole(1, 7)).id(OTHER_ROLE_ID).build();
    PolarisBaseEntity table = buildTable(5, 3);
    stubDropOfGrantedTable(table, role, otherRole);
    List<Boolean> interruptedOnWrite = new ArrayList<>();
    doAnswer(recordInterruptStatus(interruptedOnWrite))
        .when(metaStore)
        .writeEntity(any(), any(), anyBoolean(), any());
    stubConcurrentModification(metaStore, role);
    manager = newManager(INTERRUPTED_SLEEPER);

    DropEntityResult result = manager.dropEntityIfExists(callCtx, null, table, Map.of(), true);

    // also clears the status
    assertThat(Thread.interrupted()).isTrue();
    assertThat(result.isSuccess()).isTrue();
    assertThat(result.getCleanupTaskId()).isEqualTo(TASK_ID);
    verifyWriteAttempts(ROLE_ID, 1);
    verify(metaStore, never()).lookupEntity(any(), eq(CATALOG_ID), eq(ROLE_ID), anyInt());
    verifyWriteAttempts(OTHER_ROLE_ID, 1);
    verifyCleanupTaskCreated();
    // the other role and the cleanup task
    assertThat(interruptedOnWrite).containsExactly(false, false);
  }

  /** The secrets of a principal are deleted even if one of its roles is concurrently modified. */
  @Test
  public void testDropPrincipalDeletesSecretsOnConcurrentModificationOfItsRole() {
    BasePersistence metaStore = mockIntegrationPersistence();
    PolarisCallContext callCtx = new PolarisCallContext(() -> "testRealm", metaStore);
    PolarisBaseEntity role = buildRole(1, 3);
    PolarisBaseEntity updatedRole = role.withGrantRecordsVersion(4);
    PolarisBaseEntity principal = buildPrincipal();
    stubDropOfPrincipalWithRole(metaStore, principal, role);
    when(metaStore.lookupEntity(any(), eq(CATALOG_ID), eq(ROLE_ID), anyInt()))
        .thenReturn(updatedRole);
    stubConcurrentModification(metaStore, role);

    DropEntityResult result = manager.dropEntityIfExists(callCtx, null, principal, Map.of(), false);

    assertThat(result.isSuccess()).isTrue();
    verify(metaStore)
        .writeEntity(any(), eq(updatedRole.withGrantRecordsVersion(5)), eq(false), eq(updatedRole));
    verify((IntegrationPersistence) metaStore)
        .deletePrincipalSecrets(any(), eq(CLIENT_ID), eq(ENTITY_ID));
  }

  /** Like {@link #testInterruptedDropCreatesCleanupTask()}, for the secrets of a principal. */
  @Test
  public void testInterruptedDropDeletesPrincipalSecrets() {
    BasePersistence metaStore = mockIntegrationPersistence();
    PolarisCallContext callCtx = new PolarisCallContext(() -> "testRealm", metaStore);
    PolarisBaseEntity role = buildRole(1, 3);
    PolarisBaseEntity principal = buildPrincipal();
    stubDropOfPrincipalWithRole(metaStore, principal, role);
    stubConcurrentModification(metaStore, role);
    List<Boolean> interruptedOnDelete = new ArrayList<>();
    doAnswer(recordInterruptStatus(interruptedOnDelete))
        .when((IntegrationPersistence) metaStore)
        .deletePrincipalSecrets(any(), eq(CLIENT_ID), eq(ENTITY_ID));
    manager = newManager(INTERRUPTED_SLEEPER);

    DropEntityResult result = manager.dropEntityIfExists(callCtx, null, principal, Map.of(), false);

    // also clears the status
    assertThat(Thread.interrupted()).isTrue();
    assertThat(result.isSuccess()).isTrue();
    assertThat(interruptedOnDelete).containsExactly(false);
  }

  private static final long ROLE_ID = 300L;
  private static final long OTHER_ROLE_ID = 301L;
  private static final long TABLE_ID = 400L;
  private static final long TASK_ID = 500L;
  private static final String CLIENT_ID = "my_client_id";

  private static final RetryBackoff.Sleeper INTERRUPTED_SLEEPER =
      millis -> {
        throw new InterruptedException();
      };

  private static Answer<Void> recordInterruptStatus(List<Boolean> statuses) {
    return invocation -> {
      statuses.add(Thread.currentThread().isInterrupted());
      return null;
    };
  }

  private static PolarisGrantRecord tableGrant(long roleId, PolarisPrivilege privilege) {
    return new PolarisGrantRecord(CATALOG_ID, TABLE_ID, CATALOG_ID, roleId, privilege.getCode());
  }

  /** Stubs a table that is granted to the roles, as seen by a drop. */
  private void stubDropOfGrantedTable(PolarisBaseEntity table, PolarisBaseEntity... roles) {
    when(metaStore.lookupEntity(any(), eq(CATALOG_ID), eq(TABLE_ID), anyInt())).thenReturn(table);
    when(metaStore.loadAllGrantRecordsOnSecurable(any(), eq(CATALOG_ID), eq(TABLE_ID)))
        .thenReturn(
            Arrays.stream(roles)
                .map(role -> tableGrant(role.getId(), PolarisPrivilege.TABLE_WRITE_DATA))
                .toList());
    when(metaStore.lookupEntities(any(), anyList())).thenReturn(List.of(roles));
    when(metaStore.generateNewId(any())).thenReturn(TASK_ID);
  }

  private static BasePersistence mockIntegrationPersistence() {
    return Mockito.mock(
        BasePersistence.class,
        Mockito.withSettings().extraInterfaces(IntegrationPersistence.class));
  }

  private PolarisBaseEntity buildPrincipal() {
    return new PolarisBaseEntity.Builder(buildEntity(1, 1))
        .catalogId(0L)
        .typeCode(PolarisEntityType.PRINCIPAL.getCode())
        .name("my_principal")
        .internalPropertiesAsMap(
            Map.of(PolarisEntityConstants.getClientIdPropertyName(), CLIENT_ID))
        .build();
  }

  /** Stubs a principal that has the role, as seen by a drop. */
  private static void stubDropOfPrincipalWithRole(
      BasePersistence metaStore, PolarisBaseEntity principal, PolarisBaseEntity role) {
    when(metaStore.lookupEntity(any(), eq(0L), eq(ENTITY_ID), anyInt())).thenReturn(principal);
    when(metaStore.loadAllGrantRecordsOnGrantee(any(), eq(0L), eq(ENTITY_ID)))
        .thenReturn(
            List.of(
                new PolarisGrantRecord(
                    CATALOG_ID,
                    ROLE_ID,
                    0L,
                    ENTITY_ID,
                    PolarisPrivilege.PRINCIPAL_ROLE_USAGE.getCode())));
    when(metaStore.lookupEntities(any(), anyList())).thenReturn(List.of(role));
  }

  /** Fails updates of this state of the entity, with a message like those of the backends. */
  private static void stubConcurrentModification(
      BasePersistence metaStore, PolarisBaseEntity entity) {
    doThrow(
            new RetryOnConcurrencyException(
                "Entity '%s' id '%s' concurrently modified", entity.getName(), entity.getId()))
        .when(metaStore)
        .writeEntity(any(), any(), anyBoolean(), eq(entity));
  }

  private void verifyWriteAttempts(long entityId, int attempts) {
    verify(metaStore, times(attempts))
        .writeEntity(
            any(),
            argThat(entity -> entity != null && entity.getId() == entityId),
            anyBoolean(),
            any());
  }

  private void verifyCleanupTaskCreated() {
    verify(metaStore)
        .writeEntity(
            any(),
            argThat(entity -> entity != null && entity.getType() == PolarisEntityType.TASK),
            anyBoolean(),
            isNull());
  }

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
