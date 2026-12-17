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

import java.util.Optional;
import java.util.regex.Pattern;

/**
 * Resolves the DynamoDB table that holds a realm's items. A table name containing {@value
 * #REALM_PLACEHOLDER} gives each realm its own table; a name without it is shared by every realm.
 */
public final class DynamoDbTableNames {

  public static final String REALM_PLACEHOLDER = "{realm}";

  /** Used when no table name is configured: one table per realm. */
  public static final String DEFAULT_TABLE_NAME = "polaris_" + REALM_PLACEHOLDER;

  // DynamoDB table names:
  // https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/HowItWorks.NamingRulesDataTypes.html
  private static final Pattern TABLE_NAME = Pattern.compile("[A-Za-z0-9_.-]{3,255}");
  private static final Pattern REALM_ID = Pattern.compile("[A-Za-z0-9_.-]{1,128}");

  private DynamoDbTableNames() {}

  /**
   * Returns the table for {@code realmId}. With a per-realm name the realm id must fit the table
   * name rules; in a shared table it is only a key prefix, so any realm id is accepted.
   *
   * @throws IllegalArgumentException if the realm id or the resulting name is not a valid table
   *     name
   */
  public static String forRealm(Optional<String> configuredTableName, String realmId) {
    return resolve(configuredTableName.orElse(DEFAULT_TABLE_NAME), realmId);
  }

  static String resolve(String template, String realmId) {
    String tableName = template;
    if (template.contains(REALM_PLACEHOLDER)) {
      if (realmId == null || !REALM_ID.matcher(realmId).matches()) {
        throw new IllegalArgumentException(
            String.format(
                "Realm id '%s' cannot be part of the DynamoDB table name '%s': it must be 1 to 128 "
                    + "letters, digits, '_', '-' or '.'",
                realmId, template));
      }
      tableName = template.replace(REALM_PLACEHOLDER, realmId);
    }
    if (!TABLE_NAME.matcher(tableName).matches()) {
      throw new IllegalArgumentException(
          String.format(
              "Invalid DynamoDB table name '%s': it must be 3 to 255 letters, digits, '_', '-' or "
                  + "'.'",
              tableName));
    }
    return tableName;
  }
}
