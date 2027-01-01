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

import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.A_CLIENT_ID;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.A_MAIN_SECRET_HASH;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.A_PRINCIPAL_ID;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.A_SECONDARY_SECRET_HASH;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.A_SECRET_SALT;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.PK;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.SK;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.SK_SECRETS;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.putRealmId;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.secretsPk;
import static org.apache.polaris.persistence.atomic.dynamodb.models.EntityItem.num;
import static org.apache.polaris.persistence.atomic.dynamodb.models.EntityItem.numberAttr;
import static org.apache.polaris.persistence.atomic.dynamodb.models.EntityItem.str;
import static org.apache.polaris.persistence.atomic.dynamodb.models.EntityItem.stringAttr;

import java.util.HashMap;
import java.util.Map;
import org.apache.polaris.core.entity.PolarisPrincipalSecrets;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;

/**
 * A principal's stored credentials, keyed by client id because that is all a login has. Only the
 * secret hashes and the salt are stored, never the secrets themselves, the same as the other
 * backends.
 */
public final class PrincipalSecretsItem {

  private PrincipalSecretsItem() {}

  public static Map<String, AttributeValue> toItem(
      String realmId, PolarisPrincipalSecrets secrets) {
    Map<String, AttributeValue> item = new HashMap<>();
    item.put(PK, stringAttr(secretsPk(realmId, secrets.getPrincipalClientId())));
    item.put(SK, stringAttr(SK_SECRETS));
    item.put(A_CLIENT_ID, stringAttr(secrets.getPrincipalClientId()));
    item.put(A_PRINCIPAL_ID, numberAttr(secrets.getPrincipalId()));
    item.put(A_MAIN_SECRET_HASH, stringAttr(secrets.getMainSecretHash()));
    item.put(A_SECONDARY_SECRET_HASH, stringAttr(secrets.getSecondarySecretHash()));
    item.put(A_SECRET_SALT, stringAttr(secrets.getSecretSalt()));
    putRealmId(item, realmId);
    return Map.copyOf(item);
  }

  /** The stored secrets, with hashes only: the secrets themselves are never read back. */
  public static PolarisPrincipalSecrets toSecrets(Map<String, AttributeValue> item) {
    return new PolarisPrincipalSecrets(
        num(item, A_PRINCIPAL_ID),
        str(item, A_CLIENT_ID),
        null,
        null,
        str(item, A_SECRET_SALT),
        str(item, A_MAIN_SECRET_HASH),
        str(item, A_SECONDARY_SECRET_HASH));
  }
}
