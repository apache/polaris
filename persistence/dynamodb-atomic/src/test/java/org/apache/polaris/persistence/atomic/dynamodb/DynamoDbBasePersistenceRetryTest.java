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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.entity.PolarisBaseEntity;
import org.apache.polaris.core.entity.PolarisChangeTrackingVersions;
import org.apache.polaris.core.entity.PolarisEntityId;
import org.apache.polaris.core.entity.PolarisEntitySubType;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.persistence.PrincipalSecretsGenerator;
import org.apache.polaris.core.persistence.RetryOnConcurrencyException;
import org.apache.polaris.persistence.atomic.dynamodb.models.EntityItem;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.CancellationReason;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.ItemResponse;
import software.amazon.awssdk.services.dynamodb.model.TransactGetItemsRequest;
import software.amazon.awssdk.services.dynamodb.model.TransactGetItemsResponse;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItemsRequest;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItemsResponse;
import software.amazon.awssdk.services.dynamodb.model.TransactionCanceledException;

/** Retry behaviour of multi-entity snapshot reads and deletes, without a DynamoDB endpoint. */
class DynamoDbBasePersistenceRetryTest {

  private static final PolarisEntityId ID = new PolarisEntityId(7L, 10L);

  private static final PolarisBaseEntity SALES =
      new PolarisBaseEntity.Builder()
          .catalogId(7L)
          .id(10L)
          .parentId(3L)
          .typeCode(PolarisEntityType.NAMESPACE.getCode())
          .subTypeCode(PolarisEntitySubType.NULL_SUBTYPE.getCode())
          .name("sales")
          .entityVersion(1)
          .grantRecordsVersion(1)
          .build();

  private static final GetItemResponse FOUND =
      GetItemResponse.builder().item(EntityItem.toItem("realm1", SALES)).build();
  private static final GetItemResponse ABSENT = GetItemResponse.builder().build();
  private static final TransactWriteItemsResponse DELETED =
      TransactWriteItemsResponse.builder().build();

  private final List<Long> waits = new ArrayList<>();

  /** Answers reads and transactions, in call order, from a script; other calls are unsupported. */
  private static final class ScriptedClient implements DynamoDbClient {
    private final List<Object> script;
    private int calls;

    ScriptedClient(Object... script) {
      this.script = new ArrayList<>(List.of(script));
    }

    @Override
    public TransactGetItemsResponse transactGetItems(TransactGetItemsRequest request) {
      return (TransactGetItemsResponse) next();
    }

    @Override
    public GetItemResponse getItem(GetItemRequest request) {
      return (GetItemResponse) next();
    }

    @Override
    public TransactWriteItemsResponse transactWriteItems(TransactWriteItemsRequest request) {
      return (TransactWriteItemsResponse) next();
    }

    private Object next() {
      calls++;
      Object next = script.removeFirst();
      if (next instanceof RuntimeException e) {
        throw e;
      }
      return next;
    }

    @Override
    public String serviceName() {
      return SERVICE_NAME;
    }

    @Override
    public void close() {}
  }

  private static TransactionCanceledException cancelled(String code) {
    return TransactionCanceledException.builder()
        .cancellationReasons(CancellationReason.builder().code(code).build())
        .build();
  }

  private static TransactGetItemsResponse versions(int entityVersion, int grantRecordsVersion) {
    return TransactGetItemsResponse.builder()
        .responses(
            ItemResponse.builder()
                .item(
                    Map.of(
                        DynamoDbLayout.A_ID, AttributeValue.fromN("10"),
                        DynamoDbLayout.A_CATALOG_ID, AttributeValue.fromN("7"),
                        DynamoDbLayout.A_ENTITY_VERSION,
                            AttributeValue.fromN(Integer.toString(entityVersion)),
                        DynamoDbLayout.A_GRANT_RECORDS_VERSION,
                            AttributeValue.fromN(Integer.toString(grantRecordsVersion))))
                .build())
        .build();
  }

  private DynamoDbBasePersistence persistence(DynamoDbClient client) {
    return new DynamoDbBasePersistence(
        client, "table", "realm1", PrincipalSecretsGenerator.RANDOM_SECRETS, waits::add);
  }

  private PolarisCallContext callCtx(DynamoDbClient client) {
    return callCtx(persistence(client));
  }

  private static PolarisCallContext callCtx(DynamoDbBasePersistence persistence) {
    return new PolarisCallContext(() -> "realm1", persistence);
  }

  @AfterEach
  void clearInterrupt() {
    Thread.interrupted();
  }

  @Test
  void conflictingSnapshotReadIsRetried() {
    ScriptedClient client = new ScriptedClient(cancelled("TransactionConflict"), versions(3, 2));

    assertThat(persistence(client).lookupEntityVersions(callCtx(client), List.of(ID)))
        .containsExactly(new PolarisChangeTrackingVersions(3, 2));
    assertThat(client.calls).isEqualTo(2);
    assertThat(waits).hasSize(1);
  }

  @Test
  void persistentConflictBecomesRetryOnConcurrency() {
    TransactionCanceledException conflict = cancelled("TransactionConflict");
    ScriptedClient client = new ScriptedClient(conflict, conflict, conflict, conflict, conflict);

    assertThatThrownBy(() -> persistence(client).lookupEntityVersions(callCtx(client), List.of(ID)))
        .isInstanceOf(RetryOnConcurrencyException.class);
    assertThat(client.calls).isEqualTo(5);
    assertThat(waits).hasSize(4);
  }

  @Test
  void otherCancellationsAreNotRetried() {
    TransactionCanceledException validation = cancelled("ValidationError");
    ScriptedClient client = new ScriptedClient(validation);

    assertThatThrownBy(() -> persistence(client).lookupEntityVersions(callCtx(client), List.of(ID)))
        .isSameAs(validation);
    assertThat(client.calls).isEqualTo(1);
  }

  @ParameterizedTest
  @ValueSource(strings = {"ConditionalCheckFailed", "TransactionConflict"})
  void conflictingDeleteIsRetriedWithTheCurrentEntity(String code) {
    ScriptedClient client = new ScriptedClient(FOUND, cancelled(code), FOUND, DELETED);

    persistence(client).deleteEntity(callCtx(client), SALES);

    assertThat(client.calls).isEqualTo(4);
    assertThat(waits).hasSize(1);
  }

  @Test
  void deleteSucceedsWhenTheEntityIsConcurrentlyDeleted() {
    ScriptedClient client = new ScriptedClient(FOUND, cancelled("ConditionalCheckFailed"), ABSENT);

    persistence(client).deleteEntity(callCtx(client), SALES);

    assertThat(client.calls).isEqualTo(3);
  }

  @Test
  void persistentDeleteConflictBecomesRetryOnConcurrency() {
    TransactionCanceledException conflict = cancelled("TransactionConflict");
    ScriptedClient client =
        new ScriptedClient(
            FOUND, conflict, FOUND, conflict, FOUND, conflict, FOUND, conflict, FOUND, conflict);

    assertThatThrownBy(() -> persistence(client).deleteEntity(callCtx(client), SALES))
        .isInstanceOf(RetryOnConcurrencyException.class)
        .hasMessageContaining("5 attempts (catalogId=7, id=10, type=NAMESPACE)")
        .hasMessageNotContaining("sales");
    assertThat(client.calls).isEqualTo(10);
    assertThat(waits)
        .satisfiesExactly(
            wait -> assertThat(wait).isBetween(10L, 20L),
            wait -> assertThat(wait).isBetween(20L, 40L),
            wait -> assertThat(wait).isBetween(40L, 80L),
            wait -> assertThat(wait).isBetween(80L, 160L));
  }

  @Test
  void interruptedWaitStopsTheDelete() {
    ScriptedClient client = new ScriptedClient(FOUND, cancelled("TransactionConflict"));
    DynamoDbBasePersistence persistence =
        new DynamoDbBasePersistence(
            client,
            "table",
            "realm1",
            PrincipalSecretsGenerator.RANDOM_SECRETS,
            millis -> {
              throw new InterruptedException();
            });

    assertThatThrownBy(() -> persistence.deleteEntity(callCtx(persistence), SALES))
        .isInstanceOf(IllegalStateException.class)
        .hasCauseInstanceOf(InterruptedException.class);
    assertThat(Thread.currentThread().isInterrupted()).isTrue();
    assertThat(client.calls).isEqualTo(2);
  }

  @Test
  void otherDeleteCancellationsAreNotRetried() {
    TransactionCanceledException throttled = cancelled("ThrottlingError");
    ScriptedClient client = new ScriptedClient(FOUND, throttled);

    assertThatThrownBy(() -> persistence(client).deleteEntity(callCtx(client), SALES))
        .isSameAs(throttled);
    assertThat(client.calls).isEqualTo(2);
    assertThat(waits).isEmpty();
  }
}
