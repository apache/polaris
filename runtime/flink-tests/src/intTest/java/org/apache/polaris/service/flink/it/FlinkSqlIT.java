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
package org.apache.polaris.service.flink.it;

import static org.apache.polaris.service.it.env.PolarisClient.polarisClient;
import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.polaris.core.admin.model.Catalog;
import org.apache.polaris.core.admin.model.CatalogGrant;
import org.apache.polaris.core.admin.model.CatalogPrivilege;
import org.apache.polaris.core.admin.model.CatalogProperties;
import org.apache.polaris.core.admin.model.FileStorageConfigInfo;
import org.apache.polaris.core.admin.model.GrantResource;
import org.apache.polaris.core.admin.model.PolarisCatalog;
import org.apache.polaris.core.admin.model.StorageConfigInfo;
import org.apache.polaris.service.it.env.CatalogApi;
import org.apache.polaris.service.it.env.ClientCredentials;
import org.apache.polaris.service.it.env.IntegrationTestsHelper;
import org.apache.polaris.service.it.env.ManagementApi;
import org.apache.polaris.service.it.env.PolarisApiEndpoints;
import org.apache.polaris.service.it.env.PolarisClient;
import org.apache.polaris.service.it.ext.PolarisIntegrationTestExtension;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;

/** Runs Flink SQL against Polaris through the Iceberg REST catalog of the Iceberg Flink module. */
@ExtendWith(PolarisIntegrationTestExtension.class)
public class FlinkSqlIT {

  private PolarisClient client;
  private ManagementApi managementApi;
  private CatalogApi catalogApi;
  private String catalogName;
  private TableEnvironment flink;

  @BeforeEach
  public void before(
      PolarisApiEndpoints endpoints, ClientCredentials credentials, @TempDir Path tempDir) {
    client = polarisClient(endpoints);
    String token = client.obtainToken(credentials);
    managementApi = client.managementApi(token);
    catalogApi = client.catalogApi(token);

    catalogName = client.newEntityName("flink_catalog");
    URI baseLocation = IntegrationTestsHelper.getTemporaryDirectory(tempDir);
    CatalogProperties properties = new CatalogProperties(baseLocation.toString());
    // Flink drops Iceberg tables with purge.
    properties.put("polaris.config.drop-with-purge.enabled", "true");
    Catalog catalog =
        PolarisCatalog.builder()
            .setType(Catalog.TypeEnum.INTERNAL)
            .setName(catalogName)
            .setProperties(properties)
            .setStorageConfigInfo(
                FileStorageConfigInfo.builder()
                    .setStorageType(StorageConfigInfo.StorageTypeEnum.FILE)
                    .setAllowedLocations(List.of(baseLocation.toString()))
                    .build())
            .build();
    managementApi.createCatalog(catalog);
    // Dropping a table with purge also requires TABLE_WRITE_DATA.
    managementApi.addGrant(
        catalogName,
        "catalog_admin",
        new CatalogGrant(CatalogPrivilege.TABLE_WRITE_DATA, GrantResource.TypeEnum.CATALOG));

    Map<String, String> options = new HashMap<>(endpoints.extraHeaders("header."));
    options.put("type", "iceberg");
    options.put("catalog-type", "rest");
    options.put("uri", endpoints.catalogApiEndpoint().toString());
    options.put("warehouse", catalogName);
    options.put("token", token);

    flink = TableEnvironment.create(EnvironmentSettings.inBatchMode());
    flink.executeSql(
        options.entrySet().stream()
            .map(e -> String.format("'%s' = '%s'", e.getKey(), e.getValue()))
            .collect(Collectors.joining(", ", "CREATE CATALOG polaris WITH (", ")")));
    flink.useCatalog("polaris");
  }

  @AfterEach
  public void after() throws Exception {
    catalogApi.purge(catalogName);
    managementApi.deleteCatalog(catalogName);
    client.close();
  }

  @Test
  public void testCreateInsertSelectDrop() throws Exception {
    flink.executeSql("CREATE DATABASE ns1");
    flink.executeSql("CREATE TABLE ns1.t1 (id BIGINT, name STRING)");
    assertThat(catalogApi.listTables(catalogName, Namespace.of("ns1")))
        .containsExactly(TableIdentifier.of("ns1", "t1"));

    flink.executeSql("INSERT INTO ns1.t1 VALUES (1, 'a'), (2, 'b')").await();

    List<Row> rows = new ArrayList<>();
    try (CloseableIterator<Row> result = flink.executeSql("SELECT * FROM ns1.t1").collect()) {
      result.forEachRemaining(rows::add);
    }
    assertThat(rows).containsExactlyInAnyOrder(Row.of(1L, "a"), Row.of(2L, "b"));

    flink.executeSql("DROP TABLE ns1.t1");
    flink.executeSql("DROP DATABASE ns1");
    assertThat(catalogApi.listNamespaces(catalogName, Namespace.empty())).isEmpty();
  }
}
