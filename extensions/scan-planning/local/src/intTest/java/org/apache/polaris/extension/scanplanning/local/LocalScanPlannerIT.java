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
package org.apache.polaris.extension.scanplanning.local;

import static org.apache.iceberg.CatalogProperties.TABLE_DEFAULT_PREFIX;
import static org.apache.polaris.service.it.env.PolarisClient.polarisClient;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.ws.rs.client.Entity;
import jakarta.ws.rs.core.Response;
import java.io.IOException;
import java.net.URI;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.types.Types;
import org.apache.polaris.core.admin.model.AwsStorageConfigInfo;
import org.apache.polaris.core.admin.model.Catalog;
import org.apache.polaris.core.admin.model.CatalogProperties;
import org.apache.polaris.core.admin.model.PolarisCatalog;
import org.apache.polaris.core.admin.model.PrincipalWithCredentials;
import org.apache.polaris.core.admin.model.StorageConfigInfo;
import org.apache.polaris.service.it.env.ClientCredentials;
import org.apache.polaris.service.it.env.ManagementApi;
import org.apache.polaris.service.it.env.PolarisApiEndpoints;
import org.apache.polaris.service.it.env.PolarisClient;
import org.apache.polaris.service.it.ext.PolarisIntegrationTestExtension;
import org.apache.polaris.test.rustfs.Rustfs;
import org.apache.polaris.test.rustfs.RustfsAccess;
import org.apache.polaris.test.rustfs.RustfsExtension;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Tests planning table scans with the full Polaris server and manifests in S3 storage. */
@ExtendWith(RustfsExtension.class)
@ExtendWith(PolarisIntegrationTestExtension.class)
public class LocalScanPlannerIT {

  // The server is configured with the same credentials in build.gradle.kts.
  private static final String ACCESS_KEY = "test-ak-123";
  private static final String SECRET_KEY = "test-sk-123";

  private static final Schema SCHEMA =
      new Schema(Types.NestedField.optional(1, "id", Types.IntegerType.get()));

  @Rustfs(accessKey = ACCESS_KEY, secretKey = SECRET_KEY)
  static RustfsAccess rustfs;

  private static PolarisApiEndpoints endpoints;
  private static PolarisClient client;
  private static String adminToken;

  @BeforeAll
  static void setup(PolarisApiEndpoints apiEndpoints, ClientCredentials credentials) {
    endpoints = apiEndpoints;
    client = polarisClient(endpoints);
    adminToken = client.obtainToken(credentials);
  }

  @AfterAll
  static void close() throws Exception {
    client.close();
  }

  @AfterEach
  void cleanUp() {
    client.cleanUp(adminToken);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void plansScan(boolean stsEnabled) throws IOException {
    ManagementApi managementApi = client.managementApi(adminToken);
    String principalRole = client.newEntityName("role");
    PrincipalWithCredentials principal =
        managementApi.createPrincipalWithRole(client.newEntityName("user"), principalRole);
    String token = client.obtainToken(principal);
    String catalogName = client.newEntityName("scan-planning");
    managementApi.createCatalog(principalRole, catalog(catalogName, stsEnabled));

    try (RESTCatalog catalog = new RESTCatalog()) {
      catalog.initialize(
          "polaris",
          Map.of(
              "uri", endpoints.catalogApiEndpoint().toString(),
              "token", token,
              "warehouse", catalogName,
              "s3.access-key-id", ACCESS_KEY,
              "s3.secret-access-key", SECRET_KEY));
      catalog.createNamespace(Namespace.of("ns"));
      Table table = catalog.createTable(TableIdentifier.of("ns", "tbl"), SCHEMA);
      String dataFile = table.location() + "/data/f1.parquet";
      table
          .newAppend()
          .appendFile(
              DataFiles.builder(PartitionSpec.unpartitioned())
                  .withPath(dataFile)
                  .withFormat(FileFormat.PARQUET)
                  .withFileSizeInBytes(10)
                  .withRecordCount(1)
                  .build())
          .commit();

      try (Response response =
          client
              .catalogApi(token)
              .request("v1/{cat}/namespaces/ns/tables/tbl/plan", Map.of("cat", catalogName))
              .post(Entity.json("{}"))) {
        assertThat(response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
        JsonNode plan = response.readEntity(JsonNode.class);
        assertThat(plan.path("status").asText()).isEqualTo("completed");
        assertThat(plan.path("file-scan-tasks"))
            .singleElement()
            .extracting(task -> task.path("data-file").path("file-path").asText())
            .isEqualTo(dataFile);
      }
    }
  }

  private static Catalog catalog(String name, boolean stsEnabled) {
    URI location = rustfs.s3BucketUri("/" + name);
    CatalogProperties.Builder properties = CatalogProperties.builder(location.toString());
    if (!stsEnabled) {
      properties.addProperty(TABLE_DEFAULT_PREFIX + "s3.access-key-id", ACCESS_KEY);
      properties.addProperty(TABLE_DEFAULT_PREFIX + "s3.secret-access-key", SECRET_KEY);
    }
    return PolarisCatalog.builder()
        .setType(Catalog.TypeEnum.INTERNAL)
        .setName(name)
        .setProperties(properties.build())
        .setStorageConfigInfo(
            AwsStorageConfigInfo.builder()
                .setStorageType(StorageConfigInfo.StorageTypeEnum.S3)
                .setAllowedLocations(List.of(location.toString()))
                .setEndpoint(rustfs.s3endpoint())
                .setStsEndpoint(rustfs.s3endpoint())
                .setPathStyleAccess(true)
                .setStsUnavailable(!stsEnabled)
                .build())
        .build();
  }
}
