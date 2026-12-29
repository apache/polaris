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
 * Resolves the DynamoDB table that holds a realm's items. Each realm has its own table, named
 * {@code <table-name-prefix>_<realm id>}. One table for several realms is not supported yet; every
 * key still starts with the realm id, so it can be added later without changing the stored items.
 */
public final class DynamoDbTableNames {

  /** Used when no table name is configured, giving tables such as {@code polaris_POLARIS}. */
  public static final String DEFAULT_TABLE_NAME_PREFIX = "polaris";

  // DynamoDB table names:
  // https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/HowItWorks.NamingRulesDataTypes.html
  private static final Pattern TABLE_NAME = Pattern.compile("[A-Za-z0-9_.-]{3,255}");
  private static final Pattern REALM_ID = Pattern.compile("[A-Za-z0-9_.-]{1,128}");

  private DynamoDbTableNames() {}

  /**
   * Returns the table for {@code realmId}. The realm id is part of the table name, so it must fit
   * the table name rules.
   *
   * @throws IllegalArgumentException if the realm id or the resulting name is not a valid table
   *     name
   */
  public static String forRealm(Optional<String> configuredTableNamePrefix, String realmId) {
    if (realmId == null || !REALM_ID.matcher(realmId).matches()) {
      throw new IllegalArgumentException(
          String.format(
              "Realm id '%s' cannot be part of a DynamoDB table name: it must be 1 to 128 "
                  + "letters, digits, '_', '-' or '.'",
              realmId));
    }
    String tableName = configuredTableNamePrefix.orElse(DEFAULT_TABLE_NAME_PREFIX) + "_" + realmId;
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
