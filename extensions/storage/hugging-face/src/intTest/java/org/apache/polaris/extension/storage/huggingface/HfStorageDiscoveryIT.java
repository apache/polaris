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
package org.apache.polaris.extension.storage.huggingface;

import static org.apache.polaris.service.it.env.PolarisClient.polarisClient;
import static org.assertj.core.api.Assertions.assertThat;

import jakarta.ws.rs.client.Entity;
import jakarta.ws.rs.core.Response;
import org.apache.polaris.core.admin.model.Catalog;
import org.apache.polaris.core.admin.model.CatalogProperties;
import org.apache.polaris.core.admin.model.CreateCatalogRequest;
import org.apache.polaris.core.admin.model.HfStorageConfigInfo;
import org.apache.polaris.core.admin.model.PolarisCatalog;
import org.apache.polaris.core.admin.model.StorageConfigInfo;
import org.apache.polaris.service.it.env.ClientCredentials;
import org.apache.polaris.service.it.env.ManagementApi;
import org.apache.polaris.service.it.env.PolarisApiEndpoints;
import org.apache.polaris.service.it.env.PolarisClient;
import org.apache.polaris.service.it.ext.PolarisIntegrationTestExtension;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * Checks that the packaged Polaris server accepts a Hugging Face storage configuration: the
 * management API model, the core storage type, the {@code StorageTypeFileIO} entry and the
 * configuration mapping of the extension all load in the assembled server.
 *
 * <p>The server is the {@code :polaris-server} runner jar, which the {@code
 * polaris-server-test-runner} plugin starts with {@code SUPPORTED_CATALOG_STORAGE_TYPES=["HF"]} and
 * a dummy token (see {@code build.gradle.kts}). The suite makes no call to the Hub: it creates,
 * reads and refuses catalogs, which never touch storage, so it runs in upstream CI. Reading and
 * writing table data needs a real bucket and belongs to {@code HfStorageLiveIT}.
 */
@ExtendWith(PolarisIntegrationTestExtension.class)
public class HfStorageDiscoveryIT {

  private static final String NAMESPACE = "test-user";
  private static final String BUCKET = "test-bucket";
  private static final String BASE_LOCATION = "hf://buckets/" + NAMESPACE + "/" + BUCKET + "/wh/";

  private static PolarisClient client;
  private static ManagementApi managementApi;

  @BeforeAll
  public static void setup(PolarisApiEndpoints endpoints, ClientCredentials credentials) {
    client = polarisClient(endpoints);
    managementApi = client.managementApi(client.obtainToken(credentials));
  }

  @AfterAll
  public static void close() throws Exception {
    client.close();
  }

  @Test
  public void huggingFaceCatalogIsCreatedAndRead() {
    String name = client.newEntityName("hf_bucket");

    try (Response response =
        managementApi
            .request("v1/catalogs")
            .post(
                Entity.json(
                    createCatalogRequest(name, storage(java.util.List.of(BASE_LOCATION)))))) {
      String body = response.readEntity(String.class);
      assertThat(response.getStatus())
          .as("create response body: %s", body)
          .isEqualTo(Response.Status.CREATED.getStatusCode());
    }

    Catalog stored = managementApi.getCatalog(name);
    assertThat(stored.getStorageConfigInfo()).isInstanceOf(HfStorageConfigInfo.class);
    HfStorageConfigInfo storage = (HfStorageConfigInfo) stored.getStorageConfigInfo();
    assertThat(storage.getStorageType()).isEqualTo(StorageConfigInfo.StorageTypeEnum.HF);
    assertThat(storage.getAllowedLocations()).containsExactly(BASE_LOCATION);
  }

  @Test
  public void aNamedStorageNameRoundTrips() {
    String name = client.newEntityName("hf_named");

    try (Response response =
        managementApi
            .request("v1/catalogs")
            .post(
                Entity.json(
                    createCatalogRequest(
                        name,
                        HfStorageConfigInfo.builder()
                            .setStorageType(StorageConfigInfo.StorageTypeEnum.HF)
                            .setStorageName("prod")
                            .setAllowedLocations(java.util.List.of(BASE_LOCATION))
                            .build())))) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.CREATED.getStatusCode());
    }

    assertThat(managementApi.getCatalog(name).getStorageConfigInfo().getStorageName())
        .isEqualTo("prod");
  }

  @Test
  public void aLocationThatIsNotABucketIsRefused() {
    String name = client.newEntityName("hf_namespace_only");

    try (Response response =
        managementApi
            .request("v1/catalogs")
            .post(
                Entity.json(
                    createCatalogRequest(
                        name, storage(java.util.List.of("hf://buckets/" + NAMESPACE)))))) {
      String body = response.readEntity(String.class);
      assertThat(response.getStatus())
          .as("create response body: %s", body)
          .isEqualTo(Response.Status.BAD_REQUEST.getStatusCode());
    }
  }

  @Test
  public void aRepositoryLocationIsRefused() {
    String name = client.newEntityName("hf_dataset");

    try (Response response =
        managementApi
            .request("v1/catalogs")
            .post(
                Entity.json(
                    createCatalogRequest(
                        name,
                        storage(
                            java.util.List.of("hf://datasets/" + NAMESPACE + "/my-dataset")))))) {
      String body = response.readEntity(String.class);
      assertThat(response.getStatus())
          .as("create response body: %s", body)
          .isEqualTo(Response.Status.BAD_REQUEST.getStatusCode());
    }
  }

  private static HfStorageConfigInfo storage(java.util.List<String> locations) {
    return HfStorageConfigInfo.builder()
        .setStorageType(StorageConfigInfo.StorageTypeEnum.HF)
        .setAllowedLocations(locations)
        .build();
  }

  private static CreateCatalogRequest createCatalogRequest(
      String name, HfStorageConfigInfo storage) {
    Catalog catalog =
        PolarisCatalog.builder()
            .setType(Catalog.TypeEnum.INTERNAL)
            .setName(name)
            .setProperties(new CatalogProperties(BASE_LOCATION))
            .setStorageConfigInfo(storage)
            .build();
    return new CreateCatalogRequest(catalog);
  }
}
