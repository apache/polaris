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
package org.apache.polaris.persistence.atomic.dynamodb.models;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import org.apache.polaris.core.entity.PolarisPrincipalSecrets;
import org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;

class PrincipalSecretsItemTest {

  private static final PolarisPrincipalSecrets SECRETS =
      new PolarisPrincipalSecrets(42L, "client-a", "main", "secondary");

  @Test
  void toItemKeysByClientIdAndCarriesTheHashesNotTheSecrets() {
    Map<String, AttributeValue> item = PrincipalSecretsItem.toItem("realm1", SECRETS);

    assertThat(item.get(DynamoDbLayout.PK).s()).isEqualTo("6#realm1#client-a");
    assertThat(item.get(DynamoDbLayout.SK).s()).isEqualTo(DynamoDbLayout.SK_SECRETS);
    assertThat(item.get(DynamoDbLayout.A_CLIENT_ID).s()).isEqualTo("client-a");
    assertThat(item.get(DynamoDbLayout.A_PRINCIPAL_ID).n()).isEqualTo("42");
    assertThat(item.get(DynamoDbLayout.A_REALM_ID).s()).isEqualTo("realm1");
    assertThat(item.values().stream().map(AttributeValue::s)).doesNotContain("main", "secondary");
  }

  @Test
  void toSecretsReadsBackTheIdsHashesAndSalt() {
    PolarisPrincipalSecrets read =
        PrincipalSecretsItem.toSecrets(PrincipalSecretsItem.toItem("realm1", SECRETS));

    assertThat(read.getPrincipalId()).isEqualTo(42L);
    assertThat(read.getPrincipalClientId()).isEqualTo("client-a");
    assertThat(read.getMainSecretHash()).isEqualTo(SECRETS.getMainSecretHash());
    assertThat(read.getSecondarySecretHash()).isEqualTo(SECRETS.getSecondarySecretHash());
    assertThat(read.getSecretSalt()).isEqualTo(SECRETS.getSecretSalt());
    assertThat(read.getMainSecret()).isNull();
    assertThat(read.getCredentialsVersionForSecret("main").isPresent()).isTrue();
    assertThat(read.getCredentialsVersionForSecret("secondary").isPresent()).isTrue();
    assertThat(read.getCredentialsVersionForSecret("other").isPresent()).isFalse();
  }
}
