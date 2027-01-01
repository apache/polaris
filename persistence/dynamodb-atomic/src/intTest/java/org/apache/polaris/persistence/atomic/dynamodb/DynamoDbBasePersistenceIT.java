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
package org.apache.polaris.persistence.atomic.dynamodb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.context.RealmContext;
import org.apache.polaris.core.entity.PolarisBaseEntity;
import org.apache.polaris.core.entity.PolarisChangeTrackingVersions;
import org.apache.polaris.core.entity.PolarisEntityId;
import org.apache.polaris.core.entity.PolarisEntitySubType;
import org.apache.polaris.core.entity.PolarisGrantRecord;
import org.apache.polaris.core.persistence.EntityAlreadyExistsException;
import org.apache.polaris.core.persistence.PrincipalSecretsGenerator;
import org.apache.polaris.core.persistence.RetryOnConcurrencyException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import software.amazon.awssdk.core.interceptor.Context;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItemsRequest;

class DynamoDbBasePersistenceIT extends AbstractDynamoDbTest {

  private static final long CATALOG = 7L;
  private static final long PARENT = 3L;
  private static final int TYPE = 2;

  private String table;
  private DynamoDbBasePersistence persistence;
  private PolarisCallContext callCtx;

  @BeforeEach
  void setUp() {
    table = uniqueTableName();
    DynamoDbSchema.createIfAbsent(client, table);
    persistence = new DynamoDbBasePersistence(client, table, "realm1");
    RealmContext realmContext = () -> "realm1";
    callCtx = new PolarisCallContext(realmContext, persistence);
  }

  @AfterEach
  void tearDown() {
    DynamoDbSchema.deleteIfExists(client, table);
  }

  @Test
  void createdEntityIsReadableByIdNameAndVersions() {
    PolarisBaseEntity sales = entity(persistence.generateNewId(callCtx), PARENT, "sales", 1);
    persistence.writeEntity(callCtx, sales, false, null);

    assertThat(persistence.lookupEntity(callCtx, CATALOG, sales.getId(), TYPE)).isEqualTo(sales);
    assertThat(persistence.lookupEntityByName(callCtx, CATALOG, PARENT, TYPE, "sales"))
        .isEqualTo(sales);
    assertThat(
            persistence.lookupEntities(
                callCtx,
                List.of(
                    new PolarisEntityId(CATALOG, sales.getId()),
                    new PolarisEntityId(CATALOG, 424242L))))
        .containsExactly(sales, null);
    assertThat(
            persistence.lookupEntityVersions(
                callCtx, List.of(new PolarisEntityId(CATALOG, sales.getId()))))
        .containsExactly(new PolarisChangeTrackingVersions(1, 1));
  }

  @Test
  void batchLookupsSpanChunksAndKeepRequestOrder() {
    // More ids than one BatchGetItem accepts, with repeats and absent ids mixed in.
    List<PolarisEntityId> ids = new ArrayList<>();
    List<PolarisBaseEntity> expected = new ArrayList<>();
    for (long id = 1; id <= 150; id++) {
      PolarisBaseEntity e = entity(id, PARENT, "t" + id, 1);
      persistence.writeEntity(callCtx, e, false, null);
      ids.add(new PolarisEntityId(CATALOG, id));
      expected.add(e);
    }
    ids.add(new PolarisEntityId(CATALOG, 5L));
    expected.add(expected.get(4));
    ids.add(new PolarisEntityId(CATALOG, 999L));
    expected.add(null);

    assertThat(persistence.lookupEntities(callCtx, ids)).containsExactlyElementsOf(expected);
    assertThat(persistence.lookupEntityVersions(callCtx, ids)).hasSize(ids.size()).last().isNull();
  }

  @Test
  void lookupsRejectMismatchedCoordinates() {
    PolarisBaseEntity sales = entity(10L, PARENT, "sales", 1);
    persistence.writeEntity(callCtx, sales, false, null);

    assertThat(persistence.lookupEntity(callCtx, CATALOG + 1, 10L, TYPE)).isNull();
    assertThat(persistence.lookupEntity(callCtx, CATALOG, 10L, TYPE + 1)).isNull();
    assertThat(persistence.lookupEntityByName(callCtx, CATALOG, PARENT, TYPE, "orders")).isNull();
    assertThat(persistence.lookupEntities(callCtx, List.of(new PolarisEntityId(CATALOG + 1, 10L))))
        .containsExactly((PolarisBaseEntity) null);
  }

  @Test
  void updateRequiresMatchingVersions() {
    PolarisBaseEntity v1 = entity(10L, PARENT, "sales", 1);
    persistence.writeEntity(callCtx, v1, false, null);
    PolarisBaseEntity v2 = withVersion(v1, 2, 2, Map.of("k", "v"));
    persistence.writeEntity(callCtx, v2, false, v1);

    // v1 is now stale: both a stale entityVersion and a stale grantRecordsVersion are rejected.
    assertThatThrownBy(
            () -> persistence.writeEntity(callCtx, withVersion(v1, 3, 1, Map.of()), false, v1))
        .isInstanceOf(RetryOnConcurrencyException.class);
    PolarisBaseEntity staleGrants = withVersion(v2, 2, 1, Map.of());
    assertThatThrownBy(() ->
            persistence.writeEntity(callCtx, withVersion(v2, 3, 2, Map.of()), false, staleGrants))
        .isInstanceOf(RetryOnConcurrencyException.class);

    assertThat(persistence.lookupEntity(callCtx, CATALOG, 10L, TYPE)).isEqualTo(v2);
  }

  @Test
  void duplicateNameIsRejectedWithoutPartialWrites() {
    PolarisBaseEntity first = entity(10L, PARENT, "sales", 1);
    persistence.writeEntity(callCtx, first, false, null);

    assertThatThrownBy(
            () -> persistence.writeEntity(callCtx, entity(11L, PARENT, "sales", 1), false, null))
        .isInstanceOfSatisfying(
            EntityAlreadyExistsException.class,
            e -> assertThat(e.getExistingEntity().getId()).isEqualTo(10L));
    assertThat(persistence.lookupEntity(callCtx, CATALOG, 11L, TYPE)).isNull();
    assertThat(childRecordExists(PARENT, 11L)).isFalse();
  }

  @Test
  void repeatedCreateReportsTheSameId() {
    PolarisBaseEntity sales = entity(10L, PARENT, "sales", 1);
    persistence.writeEntity(callCtx, sales, false, null);

    // The manager treats an existing entity with the same id as an idempotent retry.
    assertThatThrownBy(() -> persistence.writeEntity(callCtx, sales, false, null))
        .isInstanceOfSatisfying(
            EntityAlreadyExistsException.class,
            e -> assertThat(e.getExistingEntity().getId()).isEqualTo(10L));
  }

  @Test
  void renameMovesTheName() {
    PolarisBaseEntity sales = entity(10L, PARENT, "sales", 1);
    persistence.writeEntity(callCtx, sales, false, null);
    PolarisBaseEntity revenue = renamed(sales, PARENT, "revenue");
    persistence.writeEntity(callCtx, revenue, true, sales);

    assertThat(persistence.lookupEntityByName(callCtx, CATALOG, PARENT, TYPE, "sales")).isNull();
    assertThat(persistence.lookupEntityByName(callCtx, CATALOG, PARENT, TYPE, "revenue"))
        .isEqualTo(revenue);

    // The old name is free again.
    assertThatCode(
            () -> persistence.writeEntity(callCtx, entity(11L, PARENT, "sales", 1), false, null))
        .doesNotThrowAnyException();
  }

  @Test
  void reParentMovesTheName() {
    PolarisBaseEntity sales = entity(10L, PARENT, "sales", 1);
    persistence.writeEntity(callCtx, sales, false, null);
    PolarisBaseEntity moved = renamed(sales, PARENT + 1, "sales");
    persistence.writeEntity(callCtx, moved, true, sales);

    assertThat(persistence.lookupEntityByName(callCtx, CATALOG, PARENT, TYPE, "sales")).isNull();
    assertThat(persistence.lookupEntityByName(callCtx, CATALOG, PARENT + 1, TYPE, "sales"))
        .isEqualTo(moved);
  }

  @Test
  void renameOntoATakenNameIsRejected() {
    PolarisBaseEntity sales = entity(10L, PARENT, "sales", 1);
    PolarisBaseEntity orders = entity(11L, PARENT, "orders", 1);
    persistence.writeEntity(callCtx, sales, false, null);
    persistence.writeEntity(callCtx, orders, false, null);

    assertThatThrownBy(
            () -> persistence.writeEntity(callCtx, renamed(sales, PARENT, "orders"), true, sales))
        .isInstanceOfSatisfying(
            EntityAlreadyExistsException.class,
            e -> assertThat(e.getExistingEntity().getId()).isEqualTo(11L));
    assertThat(persistence.lookupEntityByName(callCtx, CATALOG, PARENT, TYPE, "sales"))
        .isEqualTo(sales);
  }

  @Test
  void reParentOntoATakenNameLeavesTheChildRecordUnderTheOldParent() {
    PolarisBaseEntity sales = entity(10L, PARENT, "sales", 1);
    PolarisBaseEntity takenInNewParent = entity(11L, PARENT + 1, "sales", 1);
    persistence.writeEntity(callCtx, sales, false, null);
    persistence.writeEntity(callCtx, takenInNewParent, false, null);

    // Re-parent sales into PARENT+1, where the name "sales" is already taken: rejected, nothing
    // lands. The child record stays under the old parent and does not appear under the new one.
    assertThatThrownBy(() ->
            persistence.writeEntity(callCtx, renamed(sales, PARENT + 1, "sales"), true, sales))
        .isInstanceOf(EntityAlreadyExistsException.class);
    assertThat(childRecordExists(PARENT, 10L)).isTrue();
    assertThat(childRecordExists(PARENT + 1, 10L)).isFalse();
  }

  @Test
  void nameChangedFlagWithUnchangedNameIsAPlainUpdate() {
    PolarisBaseEntity sales = entity(10L, PARENT, "sales", 1);
    persistence.writeEntity(callCtx, sales, false, null);
    PolarisBaseEntity updated = withVersion(sales, 2, 1, Map.of("k", "v"));

    persistence.writeEntity(callCtx, updated, true, sales);

    assertThat(persistence.lookupEntityByName(callCtx, CATALOG, PARENT, TYPE, "sales"))
        .isEqualTo(updated);
  }

  @Test
  void deleteFreesTheName() {
    PolarisBaseEntity sales = entity(10L, PARENT, "sales", 1);
    persistence.writeEntity(callCtx, sales, false, null);

    persistence.deleteEntity(callCtx, sales);

    assertThat(persistence.lookupEntity(callCtx, CATALOG, 10L, TYPE)).isNull();
    assertThat(persistence.lookupEntityByName(callCtx, CATALOG, PARENT, TYPE, "sales")).isNull();
    assertThatCode(() -> persistence.deleteEntity(callCtx, sales)).doesNotThrowAnyException();
  }

  @Test
  void idClashWithAFreeNameIsNotReportedAsTheSameEntity() {
    PolarisBaseEntity sales = entity(10L, PARENT, "sales", 1);
    persistence.writeEntity(callCtx, sales, false, null);

    // Same id, different name: not an idempotent retry, and nothing new is written.
    assertThatThrownBy(
            () -> persistence.writeEntity(callCtx, entity(10L, PARENT, "orders", 1), false, null))
        .isInstanceOf(RetryOnConcurrencyException.class);
    assertThat(persistence.lookupEntityByName(callCtx, CATALOG, PARENT, TYPE, "orders")).isNull();
    assertThat(persistence.lookupEntity(callCtx, CATALOG, 10L, TYPE)).isEqualTo(sales);
  }

  @Test
  void deleteSucceedsAfterAConcurrentUpdate() {
    PolarisBaseEntity sales = entity(10L, PARENT, "sales", 1);
    persistence.writeEntity(callCtx, sales, false, null);
    persistence.writeEntity(callCtx, withVersion(sales, 2, 2, Map.of("k", "v")), false, sales);

    // The caller's copy is now stale on both versions; the delete still goes through.
    persistence.deleteEntity(callCtx, sales);

    assertThat(persistence.lookupEntity(callCtx, CATALOG, 10L, TYPE)).isNull();
    assertThat(persistence.lookupEntityByName(callCtx, CATALOG, PARENT, TYPE, "sales")).isNull();
    assertThat(childRecordExists(PARENT, 10L)).isFalse();
  }

  @Test
  void deleteWithAStaleNameKeepsTheNewOwnersSentinel() {
    PolarisBaseEntity sales = entity(10L, PARENT, "sales", 1);
    persistence.writeEntity(callCtx, sales, false, null);
    persistence.writeEntity(callCtx, renamed(sales, PARENT, "revenue"), true, sales);
    PolarisBaseEntity newSales = entity(11L, PARENT, "sales", 1);
    persistence.writeEntity(callCtx, newSales, false, null);

    // The caller still holds the pre-rename copy, named "sales".
    persistence.deleteEntity(callCtx, sales);

    assertThat(persistence.lookupEntityByName(callCtx, CATALOG, PARENT, TYPE, "revenue")).isNull();
    assertThat(persistence.lookupEntityByName(callCtx, CATALOG, PARENT, TYPE, "sales"))
        .isEqualTo(newSales);
  }

  /** Top-level entities have parent id 0. */
  @ParameterizedTest
  @ValueSource(longs = {0, PARENT})
  void updateDuringADeleteDoesNotCancelIt(long parentId) {
    PolarisBaseEntity sales = entity(10L, parentId, "sales", 1);
    persistence.writeEntity(callCtx, sales, false, null);
    PolarisBaseEntity updated = withVersion(sales, 2, 2, Map.of("k", "v"));

    List<Long> waits =
        deleteDuring(sales, () -> persistence.writeEntity(callCtx, updated, false, sales));

    assertThat(waits).isEmpty();
    assertThat(persistence.lookupEntity(callCtx, CATALOG, 10L, TYPE)).isNull();
    assertThat(persistence.lookupEntityByName(callCtx, CATALOG, parentId, TYPE, "sales")).isNull();
    assertThat(childRecordExists(parentId, 10L)).isFalse();
  }

  @ParameterizedTest
  @CsvSource({"3, revenue", "4, sales"})
  void renameDuringADeleteFreesTheNewName(long newParentId, String newName) {
    PolarisBaseEntity sales = entity(10L, PARENT, "sales", 1);
    persistence.writeEntity(callCtx, sales, false, null);
    PolarisBaseEntity moved = renamed(sales, newParentId, newName);

    List<Long> waits =
        deleteDuring(sales, () -> persistence.writeEntity(callCtx, moved, true, sales));

    assertThat(waits).hasSize(1);
    assertThat(persistence.lookupEntity(callCtx, CATALOG, 10L, TYPE)).isNull();
    assertThat(childRecordExists(newParentId, 10L)).isFalse();
    PolarisBaseEntity successor = entity(11L, newParentId, newName, 1);
    assertThatCode(() -> persistence.writeEntity(callCtx, successor, false, null))
        .doesNotThrowAnyException();
  }

  @Test
  void renameDuringADeleteKeepsTheNewOwnersSentinel() {
    PolarisBaseEntity sales = entity(10L, PARENT, "sales", 1);
    persistence.writeEntity(callCtx, sales, false, null);
    PolarisBaseEntity newSales = entity(11L, PARENT, "sales", 1);

    deleteDuring(
        sales,
        () -> {
          persistence.writeEntity(callCtx, renamed(sales, PARENT, "revenue"), true, sales);
          persistence.writeEntity(callCtx, newSales, false, null);
        });

    assertThat(persistence.lookupEntity(callCtx, CATALOG, 10L, TYPE)).isNull();
    assertThat(persistence.lookupEntityByName(callCtx, CATALOG, PARENT, TYPE, "sales"))
        .isEqualTo(newSales);
  }

  /**
   * Deletes the entity, running {@code concurrentWrite} between its first read and the delete.
   * Returns the waits between the attempts.
   */
  private List<Long> deleteDuring(PolarisBaseEntity entity, Runnable concurrentWrite) {
    AtomicReference<Runnable> pending = new AtomicReference<>(concurrentWrite);
    ExecutionInterceptor beforeDelete =
        new ExecutionInterceptor() {
          @Override
          public void beforeExecution(
              Context.BeforeExecution context, ExecutionAttributes attributes) {
            if (context.request() instanceof TransactWriteItemsRequest) {
              Runnable write = pending.getAndSet(null);
              if (write != null) {
                write.run();
              }
            }
          }
        };
    List<Long> waits = new ArrayList<>();
    try (DynamoDbClient interceptedClient =
        clientBuilder()
            .overrideConfiguration(o -> o.addExecutionInterceptor(beforeDelete))
            .build()) {
      new DynamoDbBasePersistence(
              interceptedClient,
              table,
              "realm1",
              PrincipalSecretsGenerator.RANDOM_SECRETS,
              waits::add)
          .deleteEntity(callCtx, entity);
    }
    return waits;
  }

  @Test
  void createWritesAChildRecord() {
    PolarisBaseEntity sales = entity(10L, PARENT, "sales", 1);
    persistence.writeEntity(callCtx, sales, false, null);

    assertThat(childRecordExists(PARENT, 10L)).isTrue();
  }

  @Test
  void reParentMovesTheChildRecord() {
    PolarisBaseEntity sales = entity(10L, PARENT, "sales", 1);
    persistence.writeEntity(callCtx, sales, false, null);
    PolarisBaseEntity moved = renamed(sales, PARENT + 1, "sales");
    persistence.writeEntity(callCtx, moved, true, sales);

    assertThat(childRecordExists(PARENT, 10L)).isFalse();
    assertThat(childRecordExists(PARENT + 1, 10L)).isTrue();
  }

  @Test
  void renameWithoutReParentKeepsTheChildRecord() {
    PolarisBaseEntity sales = entity(10L, PARENT, "sales", 1);
    persistence.writeEntity(callCtx, sales, false, null);
    persistence.writeEntity(callCtx, renamed(sales, PARENT, "revenue"), true, sales);

    // The child record is keyed by parent coordinates and id, not name, so it stays put.
    assertThat(childRecordExists(PARENT, 10L)).isTrue();
  }

  @Test
  void deleteRemovesTheChildRecord() {
    PolarisBaseEntity sales = entity(10L, PARENT, "sales", 1);
    persistence.writeEntity(callCtx, sales, false, null);

    persistence.deleteEntity(callCtx, sales);

    assertThat(childRecordExists(PARENT, 10L)).isFalse();
  }

  /** Strongly consistent read of a base-table child record, as a future listing would do. */
  private boolean childRecordExists(long parentId, long id) {
    int subType = PolarisEntitySubType.NULL_SUBTYPE.getCode();
    Map<String, AttributeValue> key =
        Map.of(
            DynamoDbLayout.PK,
                AttributeValue.fromS(
                    DynamoDbLayout.childPk("realm1", CATALOG, parentId, TYPE, subType)),
            DynamoDbLayout.SK, AttributeValue.fromS(DynamoDbLayout.childSk(id)));
    return client.getItem(b -> b.tableName(table).key(key).consistentRead(true)).hasItem();
  }

  @Test
  void writeEntitiesCreatesAllOrNothing() {
    persistence.writeEntities(
        callCtx, List.of(entity(10L, PARENT, "a", 1), entity(20L, PARENT, "b", 1)), null);

    assertThat(persistence.lookupEntity(callCtx, CATALOG, 10L, TYPE)).isNotNull();
    assertThat(persistence.lookupEntity(callCtx, CATALOG, 20L, TYPE)).isNotNull();
    assertThat(persistence.lookupEntityByName(callCtx, CATALOG, PARENT, TYPE, "b")).isNotNull();
    // Each created entity also gets its child record, so listing can find it.
    assertThat(childRecordExists(PARENT, 10L)).isTrue();
    assertThat(childRecordExists(PARENT, 20L)).isTrue();
  }

  @Test
  void writeEntitiesCreateRejectsADuplicateNameWithoutPartialWrites() {
    persistence.writeEntity(callCtx, entity(10L, PARENT, "taken", 1), false, null);

    assertThatThrownBy(() ->
            persistence.writeEntities(
                callCtx,
                List.of(entity(20L, PARENT, "fresh", 1), entity(30L, PARENT, "taken", 1)),
                null))
        .isInstanceOfSatisfying(
            EntityAlreadyExistsException.class,
            e -> assertThat(e.getExistingEntity().getId()).isEqualTo(10L));
    // Nothing from the cancelled batch landed.
    assertThat(persistence.lookupEntity(callCtx, CATALOG, 20L, TYPE)).isNull();
    assertThat(persistence.lookupEntity(callCtx, CATALOG, 30L, TYPE)).isNull();
  }

  @Test
  void writeEntitiesUpdatesAllOrNothing() {
    PolarisBaseEntity a1 = entity(10L, PARENT, "a", 1);
    PolarisBaseEntity b1 = entity(20L, PARENT, "b", 1);
    persistence.writeEntity(callCtx, a1, false, null);
    persistence.writeEntity(callCtx, b1, false, null);

    persistence.writeEntities(
        callCtx,
        List.of(withVersion(a1, 2, 1, Map.of("k", "a2")), withVersion(b1, 2, 1, Map.of("k", "b2"))),
        List.of(a1, b1));

    assertThat(persistence.lookupEntity(callCtx, CATALOG, 10L, TYPE).getEntityVersion())
        .isEqualTo(2);
    assertThat(persistence.lookupEntity(callCtx, CATALOG, 20L, TYPE).getEntityVersion())
        .isEqualTo(2);
  }

  @Test
  void writeEntitiesUpdateRejectsAStaleVersionWithoutPartialWrites() {
    PolarisBaseEntity a1 = entity(10L, PARENT, "a", 1);
    PolarisBaseEntity b1 = entity(20L, PARENT, "b", 1);
    persistence.writeEntity(callCtx, a1, false, null);
    persistence.writeEntity(callCtx, b1, false, null);
    // Bump b out from under the batch, so b's original (v1) is now stale.
    persistence.writeEntity(callCtx, withVersion(b1, 2, 1, Map.of()), false, b1);

    assertThatThrownBy(() ->
            persistence.writeEntities(
                callCtx,
                List.of(
                    withVersion(a1, 2, 1, Map.of("k", "a2")),
                    withVersion(b1, 2, 1, Map.of("k", "b2"))),
                List.of(a1, b1)))
        .isInstanceOf(RetryOnConcurrencyException.class);
    // a was not updated, because the whole transaction was cancelled.
    assertThat(persistence.lookupEntity(callCtx, CATALOG, 10L, TYPE).getEntityVersion())
        .isEqualTo(1);
  }

  @Test
  void writeEntitiesRejectsADuplicateId() {
    assertThatThrownBy(() ->
            persistence.writeEntities(
                callCtx, List.of(entity(10L, PARENT, "a", 1), entity(10L, PARENT, "b", 1)), null))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void writeEntitiesRejectsANameOrParentChangeInABatch() {
    PolarisBaseEntity sales = entity(10L, PARENT, "sales", 1);
    persistence.writeEntity(callCtx, sales, false, null);
    PolarisBaseEntity renamed = new PolarisBaseEntity.Builder(sales).name("revenue").build();

    assertThatThrownBy(() -> persistence.writeEntities(callCtx, List.of(renamed), List.of(sales)))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void writeEntitiesRejectsAnOversizeCreateBatch() {
    List<PolarisBaseEntity> tooMany = new ArrayList<>();
    for (long id = 1; id <= 34; id++) {
      tooMany.add(entity(id, PARENT, "t" + id, 1));
    }
    // 34 entities * 3 actions = 102 > the 100-action transaction limit.
    assertThatThrownBy(() -> persistence.writeEntities(callCtx, tooMany, null))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void writeEntitiesRejectsAnOversizeUpdateBatch() {
    List<PolarisBaseEntity> entities = new ArrayList<>();
    List<PolarisBaseEntity> originals = new ArrayList<>();
    for (long id = 1; id <= 101; id++) {
      PolarisBaseEntity e = entity(id, PARENT, "t" + id, 1);
      entities.add(withVersion(e, 2, 1, Map.of()));
      originals.add(e);
    }
    // 101 updates > the 100-action transaction limit.
    assertThatThrownBy(() -> persistence.writeEntities(callCtx, entities, originals))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void writeEntitiesCreateIsIdempotentOnRetry() {
    List<PolarisBaseEntity> batch =
        List.of(entity(10L, PARENT, "a", 1), entity(20L, PARENT, "b", 1));
    persistence.writeEntities(callCtx, batch, null);

    // The exact same create batch, replayed (a retry after it already landed): every entity
    // already exists under its own id, so this is an idempotent success, not a collision.
    assertThatCode(() -> persistence.writeEntities(callCtx, batch, null))
        .doesNotThrowAnyException();
    assertThat(persistence.lookupEntity(callCtx, CATALOG, 10L, TYPE)).isNotNull();
    assertThat(persistence.lookupEntity(callCtx, CATALOG, 20L, TYPE)).isNotNull();
  }

  @Test
  void writeEntitiesCreateReportsACollisionFromADifferentId() {
    persistence.writeEntity(callCtx, entity(10L, PARENT, "taken", 1), false, null);

    // A fresh entity plus one whose name is taken by a DIFFERENT id: a real collision, not an
    // idempotent retry, so the batch fails and nothing new lands.
    assertThatThrownBy(() ->
            persistence.writeEntities(
                callCtx,
                List.of(entity(20L, PARENT, "fresh", 1), entity(30L, PARENT, "taken", 1)),
                null))
        .isInstanceOfSatisfying(
            EntityAlreadyExistsException.class,
            e -> assertThat(e.getExistingEntity().getId()).isEqualTo(10L));
    assertThat(persistence.lookupEntity(callCtx, CATALOG, 20L, TYPE)).isNull();
    assertThat(persistence.lookupEntity(callCtx, CATALOG, 30L, TYPE)).isNull();
  }

  @Test
  void writeEntitiesCreateWithSomeAlreadyPresentFailsWithoutPartialWrites() {
    // One entity already exists under its own id; the other is new. A prior batch could only have
    // landed all or none, so a partially-present batch is a conflict: fail as a whole and do not
    // write the new one, rather than completing the batch.
    persistence.writeEntity(callCtx, entity(10L, PARENT, "a", 1), false, null);

    assertThatThrownBy(() ->
            persistence.writeEntities(
                callCtx, List.of(entity(10L, PARENT, "a", 1), entity(20L, PARENT, "b", 1)), null))
        .isInstanceOf(EntityAlreadyExistsException.class);
    // The new entity did not land.
    assertThat(persistence.lookupEntity(callCtx, CATALOG, 20L, TYPE)).isNull();
  }

  @Test
  void grantIsReadableFromSecurableAndGranteeSides() {
    PolarisGrantRecord g = grant(10L, 20L, 5);
    persistence.writeToGrantRecords(callCtx, g);

    assertThat(persistence.lookupGrantRecord(callCtx, CATALOG, 10L, CATALOG, 20L, 5)).isEqualTo(g);
    assertThat(persistence.loadAllGrantRecordsOnSecurable(callCtx, CATALOG, 10L))
        .containsExactly(g);
    assertThat(persistence.loadAllGrantRecordsOnGrantee(callCtx, CATALOG, 20L)).containsExactly(g);
  }

  @Test
  void lookupGrantRecordReturnsNullWhenAbsent() {
    assertThat(persistence.lookupGrantRecord(callCtx, CATALOG, 10L, CATALOG, 20L, 5)).isNull();
  }

  @Test
  void writeGrantIsIdempotent() {
    PolarisGrantRecord g = grant(10L, 20L, 5);
    persistence.writeToGrantRecords(callCtx, g);
    persistence.writeToGrantRecords(callCtx, g);

    assertThat(persistence.loadAllGrantRecordsOnSecurable(callCtx, CATALOG, 10L))
        .containsExactly(g);
    assertThat(persistence.loadAllGrantRecordsOnGrantee(callCtx, CATALOG, 20L)).containsExactly(g);
  }

  @Test
  void deleteGrantRemovesBothSides() {
    PolarisGrantRecord g = grant(10L, 20L, 5);
    persistence.writeToGrantRecords(callCtx, g);

    persistence.deleteFromGrantRecords(callCtx, g);

    assertThat(persistence.lookupGrantRecord(callCtx, CATALOG, 10L, CATALOG, 20L, 5)).isNull();
    assertThat(persistence.loadAllGrantRecordsOnSecurable(callCtx, CATALOG, 10L)).isEmpty();
    assertThat(persistence.loadAllGrantRecordsOnGrantee(callCtx, CATALOG, 20L)).isEmpty();
  }

  @Test
  void deleteAllEntityGrantRecordsClearsBothSides() {
    // Role 20 is the grantee of grants on tables 10 and 11.
    PolarisGrantRecord g1 = grant(10L, 20L, 5);
    PolarisGrantRecord g2 = grant(11L, 20L, 6);
    persistence.writeToGrantRecords(callCtx, g1);
    persistence.writeToGrantRecords(callCtx, g2);

    // Drop role 20: it is the grantee of both grants, the securable of none.
    persistence.deleteAllEntityGrantRecords(
        callCtx, entity(20L, PARENT, "role20", 1), List.of(g1, g2), List.of());

    assertThat(persistence.loadAllGrantRecordsOnGrantee(callCtx, CATALOG, 20L)).isEmpty();
    // The grantee-side mirror in each securable's partition is gone too.
    assertThat(persistence.loadAllGrantRecordsOnSecurable(callCtx, CATALOG, 10L)).isEmpty();
    assertThat(persistence.loadAllGrantRecordsOnSecurable(callCtx, CATALOG, 11L)).isEmpty();
  }

  @Test
  void selfGrantWritesAndDeletesWithoutActingOnOneItemTwice() {
    PolarisGrantRecord self = grant(30L, 30L, 5);

    assertThatCode(() -> persistence.writeToGrantRecords(callCtx, self)).doesNotThrowAnyException();
    assertThat(persistence.lookupGrantRecord(callCtx, CATALOG, 30L, CATALOG, 30L, 5))
        .isEqualTo(self);

    assertThatCode(() -> persistence.deleteFromGrantRecords(callCtx, self))
        .doesNotThrowAnyException();
    assertThat(persistence.loadAllGrantRecordsOnSecurable(callCtx, CATALOG, 30L)).isEmpty();
  }

  @Test
  void deleteAllEntityGrantRecordsClearsTheSecurableSide() {
    // Table 10 is the securable of grants held by grantees 20 and 21.
    PolarisGrantRecord g1 = grant(10L, 20L, 5);
    PolarisGrantRecord g2 = grant(10L, 21L, 6);
    persistence.writeToGrantRecords(callCtx, g1);
    persistence.writeToGrantRecords(callCtx, g2);

    // Drop table 10: it is the securable of both grants, the grantee of none.
    persistence.deleteAllEntityGrantRecords(
        callCtx, entity(10L, PARENT, "table10", 1), List.of(), List.of(g1, g2));

    assertThat(persistence.loadAllGrantRecordsOnSecurable(callCtx, CATALOG, 10L)).isEmpty();
    // The grantee-side mirror in each grantee's partition is gone too.
    assertThat(persistence.loadAllGrantRecordsOnGrantee(callCtx, CATALOG, 20L)).isEmpty();
    assertThat(persistence.loadAllGrantRecordsOnGrantee(callCtx, CATALOG, 21L)).isEmpty();
  }

  @Test
  void deleteAllEntityGrantRecordsSpansMoreThanOneBatchChunk() {
    // 20 grants -> 40 keys, past the 25-key BatchWriteItem cap, so the chunking loop runs.
    List<PolarisGrantRecord> grants = new ArrayList<>();
    for (long securableId = 100L; securableId < 120L; securableId++) {
      PolarisGrantRecord g = grant(securableId, 50L, 5);
      grants.add(g);
      persistence.writeToGrantRecords(callCtx, g);
    }

    persistence.deleteAllEntityGrantRecords(
        callCtx, entity(50L, PARENT, "role50", 1), grants, List.of());

    assertThat(persistence.loadAllGrantRecordsOnGrantee(callCtx, CATALOG, 50L)).isEmpty();
    for (long securableId = 100L; securableId < 120L; securableId++) {
      assertThat(persistence.loadAllGrantRecordsOnSecurable(callCtx, CATALOG, securableId))
          .isEmpty();
    }
  }

  @Test
  void deleteAllEntityGrantRecordsDeDupesASelfGrantNamedInBothLists() {
    // A self-grant names entity 30 on both sides, so it appears in both input lists. The key set
    // must de-dupe it; a raw BatchWriteItem would otherwise carry duplicate keys and be rejected.
    PolarisGrantRecord self = grant(30L, 30L, 5);
    persistence.writeToGrantRecords(callCtx, self);

    assertThatCode(() ->
            persistence.deleteAllEntityGrantRecords(
                callCtx, entity(30L, PARENT, "entity30", 1), List.of(self), List.of(self)))
        .doesNotThrowAnyException();

    assertThat(persistence.loadAllGrantRecordsOnSecurable(callCtx, CATALOG, 30L)).isEmpty();
    assertThat(persistence.loadAllGrantRecordsOnGrantee(callCtx, CATALOG, 30L)).isEmpty();
  }

  // realm1#7 shares the realm1# prefix on its entity, child record and grant keys (e.g. entity
  // PK realm1#7#10), so a key-prefix scan for realm1 would also delete those items.
  @ParameterizedTest
  @ValueSource(strings = {"realm2", "realm1#7"})
  void deleteAllRemovesThisRealmAndLeavesOtherRealmsUntouched(String otherRealm) {
    // realm1 (the fixture) and the other realm share the one table.
    DynamoDbBasePersistence other = new DynamoDbBasePersistence(client, table, otherRealm);
    PolarisCallContext otherCtx = new PolarisCallContext(() -> otherRealm, other);

    // realm1: an entity (writes entity + name sentinel + child record) and a grant.
    PolarisBaseEntity sales = entity(10L, PARENT, "sales", 1);
    persistence.writeEntity(callCtx, sales, false, null);
    persistence.writeToGrantRecords(callCtx, grant(10L, 20L, 5));

    // The other realm: its own entity and grant, same ids and name, in the same table.
    PolarisBaseEntity otherSales = entity(10L, PARENT, "sales", 1);
    other.writeEntity(otherCtx, otherSales, false, null);
    other.writeToGrantRecords(otherCtx, grant(10L, 20L, 5));

    persistence.deleteAll(callCtx);

    // realm1: every item kind is gone -- entity, name sentinel, child record, grant.
    assertThat(persistence.lookupEntity(callCtx, CATALOG, 10L, TYPE)).isNull();
    assertThat(persistence.lookupEntityByName(callCtx, CATALOG, PARENT, TYPE, "sales")).isNull();
    assertThat(persistence.hasChildren(callCtx, null, CATALOG, PARENT)).isFalse();
    assertThat(persistence.loadAllGrantRecordsOnSecurable(callCtx, CATALOG, 10L)).isEmpty();
    assertThat(persistence.loadAllGrantRecordsOnGrantee(callCtx, CATALOG, 20L)).isEmpty();

    // The other realm is untouched.
    assertThat(other.lookupEntity(otherCtx, CATALOG, 10L, TYPE)).isEqualTo(otherSales);
    assertThat(other.lookupEntityByName(otherCtx, CATALOG, PARENT, TYPE, "sales"))
        .isEqualTo(otherSales);
    assertThat(other.hasChildren(otherCtx, null, CATALOG, PARENT)).isTrue();
    assertThat(other.loadAllGrantRecordsOnGrantee(otherCtx, CATALOG, 20L)).hasSize(1);
  }

  @Test
  void deleteAllSpansMoreThanOneBatchChunk() {
    // 20 entities -> 60 items (entity + sentinel + child each), past the 25-key BatchWriteItem cap,
    // so the chunking loop runs more than once.
    for (long id = 100L; id < 120L; id++) {
      persistence.writeEntity(callCtx, entity(id, PARENT, "t" + id, 1), false, null);
    }

    persistence.deleteAll(callCtx);

    for (long id = 100L; id < 120L; id++) {
      assertThat(persistence.lookupEntity(callCtx, CATALOG, id, TYPE)).isNull();
    }
    assertThat(persistence.hasChildren(callCtx, null, CATALOG, PARENT)).isFalse();
  }

  @Test
  void deleteAllIsIdempotent() {
    persistence.writeEntity(callCtx, entity(10L, PARENT, "sales", 1), false, null);

    persistence.deleteAll(callCtx);
    assertThatCode(() -> persistence.deleteAll(callCtx)).doesNotThrowAnyException();

    assertThat(persistence.lookupEntity(callCtx, CATALOG, 10L, TYPE)).isNull();
  }

  /**
   * A grant record change and the grant records version increments are applied together; when an
   * entity was concurrently modified, none of them is applied.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void grantRecordChangeIsAtomic(boolean delete) {
    PolarisBaseEntity grantee = entity(20L, PARENT, "role20", 1);
    PolarisBaseEntity securable = entity(10L, PARENT, "table10", 1);
    persistence.writeEntity(callCtx, grantee, false, null);
    persistence.writeEntity(callCtx, securable, false, null);
    PolarisGrantRecord g = grant(10L, 20L, 5);
    if (delete) {
      persistence.writeToGrantRecords(callCtx, g);
    }

    // a concurrent update of the securable makes its compare-and-set fail
    PolarisBaseEntity updatedSecurable = withVersion(securable, 2, 1, Map.of("k", "v"));
    persistence.writeEntity(callCtx, updatedSecurable, false, securable);

    assertThatThrownBy(() -> changeGrantRecord(delete, g, grantee, securable))
        .isInstanceOf(RetryOnConcurrencyException.class);
    assertThat(persistence.lookupGrantRecord(callCtx, CATALOG, 10L, CATALOG, 20L, 5) != null)
        .isEqualTo(delete);
    assertThat(persistence.lookupEntity(callCtx, CATALOG, 20L, TYPE)).isEqualTo(grantee);
    assertThat(persistence.lookupEntity(callCtx, CATALOG, 10L, TYPE)).isEqualTo(updatedSecurable);

    // with the current state of the securable, the change goes through
    changeGrantRecord(delete, g, grantee, updatedSecurable);
    assertThat(persistence.lookupGrantRecord(callCtx, CATALOG, 10L, CATALOG, 20L, 5) != null)
        .isEqualTo(!delete);
    assertThat(persistence.lookupEntity(callCtx, CATALOG, 20L, TYPE).getGrantRecordsVersion())
        .isEqualTo(2);
    assertThat(persistence.lookupEntity(callCtx, CATALOG, 10L, TYPE))
        .isEqualTo(updatedSecurable.withGrantRecordsVersion(2));
  }

  private void changeGrantRecord(
      boolean delete,
      PolarisGrantRecord g,
      PolarisBaseEntity grantee,
      PolarisBaseEntity securable) {
    List<PolarisBaseEntity> originalEntities = List.of(grantee, securable);
    List<PolarisBaseEntity> entities =
        originalEntities.stream()
            .map(e -> e.withGrantRecordsVersion(e.getGrantRecordsVersion() + 1))
            .toList();
    if (delete) {
      persistence.deleteFromGrantRecords(callCtx, g, entities, originalEntities);
    } else {
      persistence.writeToGrantRecords(callCtx, g, entities, originalEntities);
    }
  }

  private static PolarisGrantRecord grant(long securableId, long granteeId, int privilegeCode) {
    return new PolarisGrantRecord(CATALOG, securableId, CATALOG, granteeId, privilegeCode);
  }

  private static PolarisBaseEntity entity(long id, long parentId, String name, int version) {
    return new PolarisBaseEntity.Builder()
        .id(id)
        .catalogId(CATALOG)
        .parentId(parentId)
        .typeCode(TYPE)
        .subTypeCode(PolarisEntitySubType.NULL_SUBTYPE.getCode())
        .name(name)
        .entityVersion(version)
        .grantRecordsVersion(1)
        .propertiesAsMap(Map.of())
        .internalPropertiesAsMap(Map.of())
        .build();
  }

  private static PolarisBaseEntity withVersion(
      PolarisBaseEntity base,
      int entityVersion,
      int grantRecordsVersion,
      Map<String, String> props) {
    return new PolarisBaseEntity.Builder(base)
        .entityVersion(entityVersion)
        .grantRecordsVersion(grantRecordsVersion)
        .propertiesAsMap(props)
        .build();
  }

  private static PolarisBaseEntity renamed(PolarisBaseEntity base, long parentId, String name) {
    return new PolarisBaseEntity.Builder(base)
        .parentId(parentId)
        .name(name)
        .entityVersion(base.getEntityVersion() + 1)
        .build();
  }
}
