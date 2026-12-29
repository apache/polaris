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

import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class DynamoDbTableNamesTest {

  @Test
  void defaultGivesEachRealmItsOwnTable() {
    assertThat(DynamoDbTableNames.forRealm(Optional.empty(), "POLARIS"))
        .isEqualTo("polaris_POLARIS");
    assertThat(DynamoDbTableNames.forRealm(Optional.empty(), "my-realm_1.a"))
        .isEqualTo("polaris_my-realm_1.a");
  }

  @Test
  void configuredNameIsFollowedByTheRealmId() {
    assertThat(DynamoDbTableNames.forRealm(Optional.of("catalog-v1"), "prod"))
        .isEqualTo("catalog-v1_prod");
  }

  @ParameterizedTest
  @ValueSource(strings = {"realm1#7", "my realm", "a/b", "ü", ""})
  void rejectsARealmIdOutsideTheAllowedCharacters(String realmId) {
    assertThatThrownBy(() -> DynamoDbTableNames.forRealm(Optional.empty(), realmId))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Realm id '" + realmId + "'");
  }

  @Test
  void rejectsARealmIdLongerThan128Characters() {
    assertThat(DynamoDbTableNames.forRealm(Optional.of("p"), "a".repeat(128))).hasSize(130);
    assertThatThrownBy(() -> DynamoDbTableNames.forRealm(Optional.of("p"), "a".repeat(129)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Realm id");
  }

  @Test
  void rejectsANullRealmId() {
    assertThatThrownBy(() -> DynamoDbTableNames.forRealm(Optional.empty(), null))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void resolvedNameMustFitTheTableNameRules() {
    // Invalid characters in the configured name, a name too short, and a name too long.
    assertThatThrownBy(() -> DynamoDbTableNames.forRealm(Optional.of("my table"), "realm1"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Invalid DynamoDB table name 'my table_realm1'");
    assertThatThrownBy(() -> DynamoDbTableNames.forRealm(Optional.of(""), "a"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Invalid DynamoDB table name '_a'");
    assertThatThrownBy(
            () -> DynamoDbTableNames.forRealm(Optional.of("a".repeat(200)), "b".repeat(60)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Invalid DynamoDB table name");
  }
}
