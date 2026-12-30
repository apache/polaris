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
import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.entity.PolarisPrincipalSecrets;
import org.apache.polaris.core.exceptions.AlreadyExistsException;
import org.apache.polaris.core.persistence.PrincipalSecretsGenerator;
import org.apache.polaris.core.persistence.RetryOnConcurrencyException;
import org.apache.polaris.persistence.atomic.dynamodb.models.PrincipalSecretsItem;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.DeleteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.DeleteItemResponse;
import software.amazon.awssdk.services.dynamodb.model.DynamoDbException;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.PutItemResponse;

/** Principal secrets requests and error mapping, without a DynamoDB endpoint. */
class DynamoDbPrincipalSecretsTest {

  private static final String REALM = "realm1";
  private static final long PRINCIPAL = 42L;
  private static final String CLIENT = "client-a";

  private final List<PutItemRequest> puts = new ArrayList<>();
  private final List<DeleteItemRequest> deletes = new ArrayList<>();

  /**
   * Answers one get from {@code stored}, and records puts and deletes; each may be made to fail.
   */
  private class FakeClient implements DynamoDbClient {
    private final Map<String, AttributeValue> stored;
    private final RuntimeException putFailure;
    private final RuntimeException deleteFailure;

    FakeClient(
        Map<String, AttributeValue> stored,
        RuntimeException putFailure,
        RuntimeException deleteFailure) {
      this.stored = stored;
      this.putFailure = putFailure;
      this.deleteFailure = deleteFailure;
    }

    @Override
    public GetItemResponse getItem(GetItemRequest request) {
      assertThat(request.consistentRead()).isTrue();
      return stored == null
          ? GetItemResponse.builder().build()
          : GetItemResponse.builder().item(stored).build();
    }

    @Override
    public PutItemResponse putItem(PutItemRequest request) {
      puts.add(request);
      if (putFailure != null) {
        throw putFailure;
      }
      return PutItemResponse.builder().build();
    }

    @Override
    public DeleteItemResponse deleteItem(DeleteItemRequest request) {
      deletes.add(request);
      if (deleteFailure != null) {
        throw deleteFailure;
      }
      return DeleteItemResponse.builder().build();
    }

    @Override
    public String serviceName() {
      return SERVICE_NAME;
    }

    @Override
    public void close() {}
  }

  private static ConditionalCheckFailedException conditionFailed() {
    return ConditionalCheckFailedException.builder().message("condition failed").build();
  }

  private static PolarisPrincipalSecrets stored() {
    return new PolarisPrincipalSecrets(PRINCIPAL, CLIENT, "main", "secondary");
  }

  private DynamoDbBasePersistence persistence(
      DynamoDbClient client, PrincipalSecretsGenerator generator) {
    return new DynamoDbBasePersistence(client, "table", REALM, generator);
  }

  private DynamoDbBasePersistence persistence(DynamoDbClient client) {
    return persistence(client, PrincipalSecretsGenerator.RANDOM_SECRETS);
  }

  private static PolarisCallContext callCtx(DynamoDbBasePersistence persistence) {
    return new PolarisCallContext(() -> REALM, persistence);
  }

  @Test
  void loadReadsTheClientIdsItemWithAStrongRead() {
    DynamoDbBasePersistence persistence =
        persistence(new FakeClient(PrincipalSecretsItem.toItem(REALM, stored()), null, null));

    PolarisPrincipalSecrets loaded = persistence.loadPrincipalSecrets(callCtx(persistence), CLIENT);

    assertThat(loaded.getPrincipalId()).isEqualTo(PRINCIPAL);
    assertThat(
            persistence(new FakeClient(null, null, null))
                .loadPrincipalSecrets(callCtx(persistence), "unknown"))
        .isNull();
  }

  @Test
  void generateClaimsTheClientIdWithTheWriteItself() {
    DynamoDbBasePersistence persistence = persistence(new FakeClient(null, null, null));

    PolarisPrincipalSecrets secrets =
        persistence.generateNewPrincipalSecrets(callCtx(persistence), "alice", PRINCIPAL);

    assertThat(secrets.getPrincipalId()).isEqualTo(PRINCIPAL);
    assertThat(secrets.getMainSecret()).isNotBlank();
    assertThat(puts).hasSize(1);
    PutItemRequest put = puts.get(0);
    assertThat(put.conditionExpression()).isEqualTo("attribute_not_exists(#pk)");
    assertThat(put.item().get(DynamoDbLayout.PK).s())
        .isEqualTo(DynamoDbLayout.secretsPk(REALM, secrets.getPrincipalClientId()));
    assertThat(put.item().get(DynamoDbLayout.A_MAIN_SECRET_HASH).s())
        .isEqualTo(secrets.getMainSecretHash());
    assertThat(put.item().values().stream().map(AttributeValue::s))
        .doesNotContain(secrets.getMainSecret());
  }

  @Test
  void generateTriesAnotherClientIdWhenOneIsTaken() {
    List<PolarisPrincipalSecrets> offered =
        List.of(
            new PolarisPrincipalSecrets(PRINCIPAL, "taken", "m1", "s1"),
            new PolarisPrincipalSecrets(PRINCIPAL, "free", "m2", "s2"));
    int[] next = {0};
    FakeClient client =
        new FakeClient(null, null, null) {
          @Override
          public PutItemResponse putItem(PutItemRequest request) {
            if (request.item().get(DynamoDbLayout.A_CLIENT_ID).s().equals("taken")) {
              puts.add(request);
              throw conditionFailed();
            }
            return super.putItem(request);
          }
        };
    DynamoDbBasePersistence persistence = persistence(client, (name, id) -> offered.get(next[0]++));

    PolarisPrincipalSecrets secrets =
        persistence.generateNewPrincipalSecrets(callCtx(persistence), "alice", PRINCIPAL);

    assertThat(secrets.getPrincipalClientId()).isEqualTo("free");
    assertThat(puts).hasSize(2);
  }

  @Test
  void generateGivesUpWhenTheGeneratorKeepsOfferingATakenClientId() {
    // The bootstrap credentials are predefined, so the same client id comes back every time.
    PolarisPrincipalSecrets fixed = new PolarisPrincipalSecrets(PRINCIPAL, "root", "m", "s");
    DynamoDbBasePersistence persistence =
        persistence(new FakeClient(null, conditionFailed(), null), (name, id) -> fixed);

    assertThatThrownBy(
            () -> persistence.generateNewPrincipalSecrets(callCtx(persistence), "root", PRINCIPAL))
        .isInstanceOf(AlreadyExistsException.class)
        .hasMessageContaining("'root'")
        .hasMessageContaining("5 attempts");
    assertThat(puts).hasSize(5);
  }

  @Test
  void generateDoesNotHideOtherFailures() {
    AwsServiceException throttled = DynamoDbException.builder().message("slow").build();
    DynamoDbBasePersistence persistence = persistence(new FakeClient(null, throttled, null));

    assertThatThrownBy(
            () -> persistence.generateNewPrincipalSecrets(callCtx(persistence), "alice", PRINCIPAL))
        .isSameAs(throttled);
    assertThat(puts).hasSize(1);
  }

  @Test
  void storeFailsWhenTheClientIdAlreadyHasSecrets() {
    DynamoDbBasePersistence persistence =
        persistence(new FakeClient(null, conditionFailed(), null));

    assertThatThrownBy(() ->
            persistence.storePrincipalSecrets(callCtx(persistence), PRINCIPAL, CLIENT, "chosen"))
        .isInstanceOf(AlreadyExistsException.class)
        .hasMessageContaining("'" + CLIENT + "'");
  }

  @Test
  void storeWritesTheChosenSecretOnlyWhenTheClientIdIsFree() {
    DynamoDbBasePersistence persistence = persistence(new FakeClient(null, null, null));

    PolarisPrincipalSecrets secrets =
        persistence.storePrincipalSecrets(callCtx(persistence), PRINCIPAL, CLIENT, "chosen");

    assertThat(secrets.getMainSecret()).isEqualTo("chosen");
    assertThat(puts.get(0).conditionExpression()).isEqualTo("attribute_not_exists(#pk)");
  }

  @Test
  void rotateKeepsTheOldMainAsSecondaryAndChecksItInTheWrite() {
    PolarisPrincipalSecrets before = stored();
    DynamoDbBasePersistence persistence =
        persistence(new FakeClient(PrincipalSecretsItem.toItem(REALM, before), null, null));

    PolarisPrincipalSecrets after =
        persistence.rotatePrincipalSecrets(
            callCtx(persistence), CLIENT, PRINCIPAL, false, before.getMainSecretHash());

    assertThat(after.getMainSecretHash()).isNotEqualTo(before.getMainSecretHash());
    assertThat(after.getSecondarySecretHash()).isEqualTo(before.getMainSecretHash());
    assertThat(after.getSecretSalt()).isEqualTo(before.getSecretSalt());
    PutItemRequest put = puts.get(0);
    assertThat(put.conditionExpression()).isEqualTo("#main = :old");
    assertThat(put.expressionAttributeValues().get(":old").s())
        .isEqualTo(before.getMainSecretHash());
    assertThat(put.item().get(DynamoDbLayout.A_MAIN_SECRET_HASH).s())
        .isEqualTo(after.getMainSecretHash());
  }

  @Test
  void rotateCanDiscardThePreviousSecret() {
    PolarisPrincipalSecrets before = stored();
    DynamoDbBasePersistence persistence =
        persistence(new FakeClient(PrincipalSecretsItem.toItem(REALM, before), null, null));

    PolarisPrincipalSecrets after =
        persistence.rotatePrincipalSecrets(
            callCtx(persistence), CLIENT, PRINCIPAL, true, before.getMainSecretHash());

    assertThat(after.getSecondarySecretHash()).isNotEqualTo(before.getMainSecretHash());
    assertThat(after.getMainSecretHash()).isNotEqualTo(before.getMainSecretHash());
    assertThat(after.getCredentialsVersionForSecret("main").isPresent()).isFalse();
  }

  @Test
  void rotateWithAStaleHashIsAConcurrentModification() {
    PolarisPrincipalSecrets before = stored();
    DynamoDbBasePersistence persistence =
        persistence(
            new FakeClient(PrincipalSecretsItem.toItem(REALM, before), conditionFailed(), null));

    assertThatThrownBy(() ->
            persistence.rotatePrincipalSecrets(
                callCtx(persistence), CLIENT, PRINCIPAL, false, before.getMainSecretHash()))
        .isInstanceOf(RetryOnConcurrencyException.class)
        .hasMessageContaining("'" + CLIENT + "'");
  }

  @Test
  void rotateOfUnknownSecretsOrAnotherPrincipalsWritesNothing() {
    DynamoDbBasePersistence none = persistence(new FakeClient(null, null, null));
    assertThat(none.rotatePrincipalSecrets(callCtx(none), CLIENT, PRINCIPAL, false, "h")).isNull();

    DynamoDbBasePersistence other =
        persistence(new FakeClient(PrincipalSecretsItem.toItem(REALM, stored()), null, null));
    assertThat(other.rotatePrincipalSecrets(callCtx(other), CLIENT, PRINCIPAL + 1, false, "h"))
        .isNull();
    assertThat(puts).isEmpty();
  }

  @Test
  void deleteOnlyRemovesTheSecretsOfThatPrincipalAndToleratesAbsentOnes() {
    DynamoDbBasePersistence persistence =
        persistence(new FakeClient(null, null, conditionFailed()));

    assertThatCode(
            () -> persistence.deletePrincipalSecrets(callCtx(persistence), CLIENT, PRINCIPAL))
        .doesNotThrowAnyException();

    DeleteItemRequest delete = deletes.get(0);
    assertThat(delete.key().get(DynamoDbLayout.PK).s())
        .isEqualTo(DynamoDbLayout.secretsPk(REALM, CLIENT));
    assertThat(delete.key().get(DynamoDbLayout.SK).s()).isEqualTo(DynamoDbLayout.SK_SECRETS);
    assertThat(delete.conditionExpression()).isEqualTo("#principalId = :principalId");
    assertThat(delete.expressionAttributeValues().get(":principalId").n()).isEqualTo("42");
  }

  @Test
  void storageIntegrationHooksDoNothing() {
    DynamoDbBasePersistence persistence = persistence(new FakeClient(null, null, null));

    assertThat(persistence.createStorageIntegration(callCtx(persistence), 1L, 2L, null)).isNull();
    assertThatCode(
            () -> persistence.persistStorageIntegrationIfNeeded(callCtx(persistence), null, null))
        .doesNotThrowAnyException();
  }
}
