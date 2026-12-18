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
package org.apache.polaris.extensions.federation.hive;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.Closeable;
import java.io.IOException;
import java.util.Map;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.hive.HiveCatalog;
import org.apache.polaris.core.connection.ImplicitAuthenticationParametersDpo;
import org.apache.polaris.core.connection.hive.HiveConnectionConfigInfoDpo;
import org.apache.polaris.core.credentials.PolarisCredentialManager;
import org.apache.polaris.core.credentials.connection.ConnectionCredentials;
import org.junit.jupiter.api.Test;

class HiveFederatedCatalogFactoryTest {
  private final HiveFederatedCatalogFactory factory = new HiveFederatedCatalogFactory();

  @Test
  void catalogWithoutAllowedDatabasesExposesTheWholeMetastore() throws IOException {
    Catalog catalog = createCatalog(Map.of());
    try {
      assertThat(catalog).isExactlyInstanceOf(HiveCatalog.class);
    } finally {
      ((Closeable) catalog).close();
    }
  }

  @Test
  void catalogWithAllowedDatabasesIsRestrictedToThem() throws IOException {
    Catalog catalog = createCatalog(Map.of("allowed-databases", "team_a_db"));
    try {
      assertThat(catalog).isInstanceOf(DatabaseAllowlistCatalog.class);
      assertThat(catalog.name()).isEqualTo("file:///tmp/warehouse");
    } finally {
      ((Closeable) catalog).close();
    }
  }

  @Test
  void allowedDatabasesIsNotPassedToHiveCatalog() {
    HiveConnectionConfigInfoDpo connection = connection(Map.of("allowed-databases", "team_a_db"));
    assertThat(connection.asIcebergCatalogProperties(credentialManager()))
        .doesNotContainKey("allowed-databases");
  }

  private Catalog createCatalog(Map<String, String> connectionProperties) {
    return factory.createCatalog(connection(connectionProperties), credentialManager(), Map.of());
  }

  private static HiveConnectionConfigInfoDpo connection(Map<String, String> connectionProperties) {
    return new HiveConnectionConfigInfoDpo(
        "thrift://hms:9083",
        new ImplicitAuthenticationParametersDpo(),
        "file:///tmp/warehouse",
        null,
        connectionProperties);
  }

  private static PolarisCredentialManager credentialManager() {
    PolarisCredentialManager credentialManager = mock(PolarisCredentialManager.class);
    when(credentialManager.getConnectionCredentials(any())).thenReturn(ConnectionCredentials.EMPTY);
    return credentialManager;
  }
}
