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
  void configuredTemplateReplacesThePlaceholder() {
    assertThat(DynamoDbTableNames.forRealm(Optional.of("catalog-{realm}-v1"), "prod"))
        .isEqualTo("catalog-prod-v1");
  }

  @Test
  void nameWithoutPlaceholderIsSharedByEveryRealm() {
    assertThat(DynamoDbTableNames.forRealm(Optional.of("polaris"), "realm1")).isEqualTo("polaris");
    assertThat(DynamoDbTableNames.forRealm(Optional.of("polaris"), "realm2")).isEqualTo("polaris");
  }

  @Test
  void sharedTableAcceptsAnyRealmId() {
    // The realm id is only a key prefix in a shared table, so it never has to fit a table name.
    assertThat(DynamoDbTableNames.resolve("polaris", "realm1#7")).isEqualTo("polaris");
  }

  @ParameterizedTest
  @ValueSource(strings = {"realm1#7", "my realm", "a/b", "ü", ""})
  void perRealmTableRejectsARealmIdOutsideTheAllowedCharacters(String realmId) {
    assertThatThrownBy(
            () -> DynamoDbTableNames.resolve(DynamoDbTableNames.DEFAULT_TABLE_NAME, realmId))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Realm id '" + realmId + "'");
  }

  @Test
  void perRealmTableRejectsARealmIdLongerThan128Characters() {
    assertThat(DynamoDbTableNames.resolve("{realm}", "a".repeat(128))).hasSize(128);
    assertThatThrownBy(() -> DynamoDbTableNames.resolve("{realm}", "a".repeat(129)))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void perRealmTableRejectsANullRealmId() {
    assertThatThrownBy(
            () -> DynamoDbTableNames.resolve(DynamoDbTableNames.DEFAULT_TABLE_NAME, null))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void resolvedNameMustFitTheTableNameRules() {
    // Too short once resolved, and invalid characters in the template itself.
    assertThatThrownBy(() -> DynamoDbTableNames.resolve("{realm}", "ab"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Invalid DynamoDB table name 'ab'");
    assertThatThrownBy(() -> DynamoDbTableNames.resolve("my table", "realm1"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Invalid DynamoDB table name 'my table'");
  }
}
