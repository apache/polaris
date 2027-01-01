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

import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.entity.PolarisPrincipalSecrets;
import org.apache.polaris.core.exceptions.AlreadyExistsException;
import org.apache.polaris.core.persistence.RetryOnConcurrencyException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Principal secrets against a real DynamoDB API: the conditions decide, not our own reads. */
class DynamoDbPrincipalSecretsIT extends AbstractDynamoDbTest {

  private static final long PRINCIPAL = 42L;

  private String table;
  private DynamoDbBasePersistence persistence;
  private PolarisCallContext callCtx;

  @BeforeEach
  void setUp() {
    table = uniqueTableName();
    DynamoDbSchema.createIfAbsent(client, table);
    persistence = new DynamoDbBasePersistence(client, table, "realm1");
    callCtx = new PolarisCallContext(() -> "realm1", persistence);
  }

  @AfterEach
  void tearDown() {
    DynamoDbSchema.deleteIfExists(client, table);
  }

  @Test
  void generatedSecretsAreLoadableByClientId() {
    PolarisPrincipalSecrets generated =
        persistence.generateNewPrincipalSecrets(callCtx, "alice", PRINCIPAL);

    PolarisPrincipalSecrets loaded =
        persistence.loadPrincipalSecrets(callCtx, generated.getPrincipalClientId());

    assertThat(loaded.getPrincipalId()).isEqualTo(PRINCIPAL);
    assertThat(loaded.getMainSecretHash()).isEqualTo(generated.getMainSecretHash());
    assertThat(loaded.getSecondarySecretHash()).isEqualTo(generated.getSecondarySecretHash());
    assertThat(loaded.getCredentialsVersionForSecret(generated.getMainSecret()).isPresent())
        .isTrue();
    assertThat(loaded.getCredentialsVersionForSecret("not the secret").isPresent()).isFalse();
    assertThat(persistence.loadPrincipalSecrets(callCtx, "unknown")).isNull();
  }

  @Test
  void storeRefusesAClientIdThatAlreadyHasSecretsAndKeepsTheFirst() {
    persistence.storePrincipalSecrets(callCtx, PRINCIPAL, "client-a", "first");

    assertThatThrownBy(() -> persistence.storePrincipalSecrets(callCtx, 7L, "client-a", "second"))
        .isInstanceOf(AlreadyExistsException.class);

    PolarisPrincipalSecrets loaded = persistence.loadPrincipalSecrets(callCtx, "client-a");
    assertThat(loaded.getPrincipalId()).isEqualTo(PRINCIPAL);
    assertThat(loaded.getCredentialsVersionForSecret("first").isPresent()).isTrue();
    assertThat(loaded.getCredentialsVersionForSecret("second").isPresent()).isFalse();
  }

  @Test
  void rotateKeepsTheOldMainAsSecondaryAndRefusesAStaleHash() {
    PolarisPrincipalSecrets first =
        persistence.storePrincipalSecrets(callCtx, PRINCIPAL, "client-a", "first");
    String firstMainHash = first.getMainSecretHash();

    PolarisPrincipalSecrets rotated =
        persistence.rotatePrincipalSecrets(callCtx, "client-a", PRINCIPAL, false, firstMainHash);

    PolarisPrincipalSecrets loaded = persistence.loadPrincipalSecrets(callCtx, "client-a");
    assertThat(loaded.getMainSecretHash()).isEqualTo(rotated.getMainSecretHash());
    assertThat(loaded.getSecondarySecretHash()).isEqualTo(firstMainHash);
    assertThat(loaded.getCredentialsVersionForSecret("first").isPresent()).isTrue();
    assertThat(loaded.getCredentialsVersionForSecret(rotated.getMainSecret()).isPresent()).isTrue();

    // A second writer still holding the first hash loses, and nothing changes.
    assertThatThrownBy(() ->
            persistence.rotatePrincipalSecrets(
                callCtx, "client-a", PRINCIPAL, false, firstMainHash))
        .isInstanceOf(RetryOnConcurrencyException.class);
    assertThat(persistence.loadPrincipalSecrets(callCtx, "client-a").getMainSecretHash())
        .isEqualTo(rotated.getMainSecretHash());
  }

  @Test
  void rotateCanDiscardThePreviousSecret() {
    PolarisPrincipalSecrets first =
        persistence.storePrincipalSecrets(callCtx, PRINCIPAL, "client-a", "first");

    PolarisPrincipalSecrets rotated =
        persistence.rotatePrincipalSecrets(
            callCtx, "client-a", PRINCIPAL, true, first.getMainSecretHash());

    PolarisPrincipalSecrets loaded = persistence.loadPrincipalSecrets(callCtx, "client-a");
    assertThat(loaded.getCredentialsVersionForSecret("first").isPresent()).isFalse();
    assertThat(loaded.getCredentialsVersionForSecret(rotated.getMainSecret()).isPresent()).isTrue();
  }

  @Test
  void rotateOfUnknownSecretsOrAnotherPrincipalIsNotFound() {
    PolarisPrincipalSecrets first =
        persistence.storePrincipalSecrets(callCtx, PRINCIPAL, "client-a", "first");

    assertThat(persistence.rotatePrincipalSecrets(callCtx, "unknown", PRINCIPAL, false, "hash"))
        .isNull();
    assertThat(
            persistence.rotatePrincipalSecrets(
                callCtx, "client-a", PRINCIPAL + 1, false, first.getMainSecretHash()))
        .isNull();
    assertThat(persistence.loadPrincipalSecrets(callCtx, "client-a").getMainSecretHash())
        .isEqualTo(first.getMainSecretHash());
  }

  @Test
  void deleteRemovesOnlyThatPrincipalsSecretsAndRepeatsAreFine() {
    persistence.storePrincipalSecrets(callCtx, PRINCIPAL, "client-a", "first");

    persistence.deletePrincipalSecrets(callCtx, "client-a", PRINCIPAL + 1);
    assertThat(persistence.loadPrincipalSecrets(callCtx, "client-a")).isNotNull();

    persistence.deletePrincipalSecrets(callCtx, "client-a", PRINCIPAL);
    assertThat(persistence.loadPrincipalSecrets(callCtx, "client-a")).isNull();

    persistence.deletePrincipalSecrets(callCtx, "client-a", PRINCIPAL);
    persistence.deletePrincipalSecrets(callCtx, "never-existed", PRINCIPAL);
  }

  // Without the realm id length in the key, realm "realm1" with client "7#x" and realm "realm1#7"
  // with client "x" would both be realm1#7#x. The two realms share the table here, which is not a
  // supported layout, but the keys must stay apart so it can be added later.
  @Test
  void clientIdsOfNeighboringRealmsDoNotCollide() {
    DynamoDbBasePersistence other = new DynamoDbBasePersistence(client, table, "realm1#7");
    PolarisCallContext otherCtx = new PolarisCallContext(() -> "realm1#7", other);

    persistence.storePrincipalSecrets(callCtx, 1L, "7#x", "in-realm1");
    other.storePrincipalSecrets(otherCtx, 2L, "x", "in-realm1-7");

    assertThat(persistence.loadPrincipalSecrets(callCtx, "7#x").getPrincipalId()).isEqualTo(1L);
    assertThat(other.loadPrincipalSecrets(otherCtx, "x").getPrincipalId()).isEqualTo(2L);
  }

  @Test
  void deleteAllRemovesThisRealmsSecretsAndLeavesTheNeighborsAlone() {
    DynamoDbBasePersistence other = new DynamoDbBasePersistence(client, table, "realm1#7");
    PolarisCallContext otherCtx = new PolarisCallContext(() -> "realm1#7", other);
    persistence.storePrincipalSecrets(callCtx, 1L, "client", "in-realm1");
    other.storePrincipalSecrets(otherCtx, 2L, "client", "in-realm1-7");

    persistence.deleteAll(callCtx);

    assertThat(persistence.loadPrincipalSecrets(callCtx, "client")).isNull();
    assertThat(other.loadPrincipalSecrets(otherCtx, "client")).isNotNull();
  }
}
