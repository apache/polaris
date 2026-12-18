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
package org.apache.polaris.service.it.test;

import static org.apache.polaris.service.it.env.PolarisClient.polarisClient;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import jakarta.ws.rs.core.Response;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.types.Types;
import org.apache.polaris.core.admin.model.Catalog;
import org.apache.polaris.core.admin.model.CatalogGrant;
import org.apache.polaris.core.admin.model.CatalogPrivilege;
import org.apache.polaris.core.admin.model.CatalogProperties;
import org.apache.polaris.core.admin.model.ExternalCatalog;
import org.apache.polaris.core.admin.model.FileStorageConfigInfo;
import org.apache.polaris.core.admin.model.GrantResource;
import org.apache.polaris.core.admin.model.PolarisCatalog;
import org.apache.polaris.core.admin.model.PrincipalWithCredentials;
import org.apache.polaris.core.admin.model.StorageConfigInfo;
import org.apache.polaris.service.it.env.ClientCredentials;
import org.apache.polaris.service.it.env.DirectoryApi;
import org.apache.polaris.service.it.env.IcebergHelper;
import org.apache.polaris.service.it.env.IntegrationTestsHelper;
import org.apache.polaris.service.it.env.ManagementApi;
import org.apache.polaris.service.it.env.PolarisApiEndpoints;
import org.apache.polaris.service.it.env.PolarisClient;
import org.apache.polaris.service.it.ext.PolarisIntegrationTestExtension;
import org.apache.polaris.service.types.Directory;
import org.apache.polaris.service.types.DirectoryFilter;
import org.apache.polaris.service.types.DirectoryScannerConfig;
import org.apache.polaris.service.types.ListDirectoriesResponse;
import org.apache.polaris.service.types.UpdateDirectoryRequest;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * End-to-end test of the directories REST API on a file based catalog: the whole create, load,
 * update and drop flow goes through the REST layer, including authorization and location
 * validation.
 */
@ExtendWith(PolarisIntegrationTestExtension.class)
public class PolarisDirectoryServiceIntegrationTest {

  private static final String CATALOG_ROLE = "directory_catalog_role";
  private static final Namespace NS = Namespace.of("ns");
  private static final TableIdentifier IMAGES = TableIdentifier.of(NS, "images");
  private static final TableIdentifier IMAGES_INVENTORY =
      TableIdentifier.of(NS, "images__inventory");
  private static final Schema SCHEMA =
      new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
  private static final DirectoryScannerConfig JPEG_SCANNER_CONFIG =
      DirectoryScannerConfig.builder()
          .setFilter(
              DirectoryFilter.builder()
                  .setInclude(List.of(".*\\.jpg"))
                  .setExclude(List.of(".*thumbs/.*"))
                  .build())
          .build();

  private static PolarisApiEndpoints endpoints;
  private static PolarisClient client;
  private static ManagementApi managementApi;
  private static String adminToken;
  private static URI rootUri;

  private RESTCatalog restCatalog;
  private DirectoryApi directoryApi;
  private String principalRoleName;
  private PrincipalWithCredentials principal;
  private String catalogName;
  private URI catalogBaseLocation;

  @BeforeAll
  public static void setup(
      PolarisApiEndpoints apiEndpoints, ClientCredentials credentials, @TempDir Path tempDir) {
    endpoints = apiEndpoints;
    client = polarisClient(endpoints);
    adminToken = client.obtainToken(credentials);
    managementApi = client.managementApi(adminToken);
    rootUri = IntegrationTestsHelper.getTemporaryDirectory(tempDir);
  }

  @AfterAll
  public static void close() throws Exception {
    client.close();
  }

  @BeforeEach
  public void before() {
    principalRoleName = "directory-admin-" + UUID.randomUUID();
    principal =
        managementApi.createPrincipalWithRole(
            "directory-user-" + UUID.randomUUID(), principalRoleName);

    catalogName = client.newEntityName("directory");
    catalogBaseLocation = rootUri.resolve(catalogName + "/");
    createCatalog(
        PolarisCatalog.builder()
            .setType(Catalog.TypeEnum.INTERNAL)
            .setName(catalogName)
            .setProperties(
                CatalogProperties.builder(catalogBaseLocation.toString())
                    // directories are rooted outside the namespace location
                    .putAll(
                        Map.of(
                            "polaris.config.allow.unstructured.table.location",
                            "true",
                            "polaris.config.list-pagination-max-page-size",
                            "2"))
                    .build())
            .setStorageConfigInfo(fileStorage(catalogBaseLocation))
            .build());

    String principalToken = client.obtainToken(principal);
    restCatalog = IcebergHelper.restCatalog(endpoints, catalogName, Map.of(), principalToken);
    directoryApi = client.directoryApi(principalToken);
    restCatalog.createNamespace(NS);
  }

  private static FileStorageConfigInfo fileStorage(URI location) {
    return new FileStorageConfigInfo(
        StorageConfigInfo.StorageTypeEnum.FILE, List.of(location.toString()), null);
  }

  /** Creates the catalog, on which the test principal can manage the content. */
  private void createCatalog(Catalog catalog) {
    managementApi.createCatalog(principalRoleName, catalog);
    managementApi.createCatalogRole(catalog.getName(), CATALOG_ROLE);
    managementApi.addGrant(
        catalog.getName(),
        CATALOG_ROLE,
        new CatalogGrant(CatalogPrivilege.CATALOG_MANAGE_CONTENT, GrantResource.TypeEnum.CATALOG));
    managementApi.grantCatalogRoleToPrincipalRole(
        principalRoleName,
        catalog.getName(),
        managementApi.getCatalogRole(catalog.getName(), CATALOG_ROLE));
  }

  @AfterEach
  public void cleanUp() throws IOException {
    try {
      if (restCatalog != null) {
        restCatalog.close();
      }
      // The client clean-up drops the namespaces, which fails if they contain directories
      client.directoryApi(adminToken).purge(catalogName, NS);
    } finally {
      client.cleanUp(adminToken);
    }
  }

  private String location(String path) {
    return catalogBaseLocation.resolve(path).toString();
  }

  @Test
  public void testCreateLoadAndDrop() {
    String baseLocation = location("images/");

    Directory created =
        directoryApi.createDirectory(
            catalogName, IMAGES, baseLocation, JPEG_SCANNER_CONFIG, Map.of("owner", "media"));
    assertThat(created.getInventoryTable()).isEqualTo(IMAGES_INVENTORY);

    assertThat(directoryApi.listDirectories(catalogName, NS)).containsExactly(IMAGES);
    Directory loaded = directoryApi.getDirectory(catalogName, IMAGES);
    assertThat(loaded.getName()).isEqualTo(IMAGES.name());
    assertThat(loaded.getBaseLocation()).isEqualTo(baseLocation);
    assertThat(loaded.getScannerConfig()).isEqualTo(JPEG_SCANNER_CONFIG);
    assertThat(loaded.getProperties()).isEqualTo(Map.of("owner", "media"));
    assertThat(loaded.getInventoryTable()).isEqualTo(IMAGES_INVENTORY);
    // The inventory table is an Iceberg table, empty until a scanning service populates it
    assertThat(restCatalog.loadTable(IMAGES_INVENTORY).currentSnapshot()).isNull();
    // The directory is not listed as an Iceberg table, but its inventory table is
    assertThat(restCatalog.listTables(NS)).containsExactly(IMAGES_INVENTORY);

    directoryApi.dropDirectory(catalogName, IMAGES);
    assertThat(directoryApi.listDirectories(catalogName, NS)).isEmpty();
    assertThat(restCatalog.tableExists(IMAGES_INVENTORY)).isFalse();
  }

  @Test
  public void testLoadWithoutInventoryTable() {
    directoryApi.createDirectory(catalogName, IMAGES, location("images/"), null, Map.of());
    restCatalog.dropTable(IMAGES_INVENTORY, false);

    assertThat(directoryApi.getDirectory(catalogName, IMAGES).getInventoryTable()).isNull();
    // The directory can still be dropped
    directoryApi.dropDirectory(catalogName, IMAGES);
    assertThat(directoryApi.listDirectories(catalogName, NS)).isEmpty();
  }

  @Test
  public void testUpdate() {
    String baseLocation = location("images/");
    directoryApi.createDirectory(
        catalogName, IMAGES, baseLocation, JPEG_SCANNER_CONFIG, Map.of("owner", "media"));

    // An omitted field is left unchanged
    Directory updated =
        directoryApi.updateDirectory(
            catalogName,
            IMAGES,
            UpdateDirectoryRequest.builder().setProperties(Map.of("owner", "web")).build());
    assertThat(updated.getScannerConfig()).isEqualTo(JPEG_SCANNER_CONFIG);
    assertThat(updated.getProperties()).isEqualTo(Map.of("owner", "web"));

    // A provided field replaces the current value
    DirectoryScannerConfig pngScannerConfig =
        DirectoryScannerConfig.builder()
            .setFilter(DirectoryFilter.builder().setInclude(List.of(".*\\.png")).build())
            .build();
    updated =
        directoryApi.updateDirectory(
            catalogName,
            IMAGES,
            UpdateDirectoryRequest.builder().setScannerConfig(pngScannerConfig).build());
    assertThat(updated.getScannerConfig()).isEqualTo(pngScannerConfig);
    assertThat(updated.getProperties()).isEqualTo(Map.of("owner", "web"));

    // An empty field clears the current value
    updated =
        directoryApi.updateDirectory(
            catalogName,
            IMAGES,
            UpdateDirectoryRequest.builder()
                .setScannerConfig(DirectoryScannerConfig.builder().build())
                .setProperties(Map.of())
                .build());
    assertThat(updated.getScannerConfig()).isNull();
    assertThat(updated.getProperties()).isEmpty();

    Directory loaded = directoryApi.getDirectory(catalogName, IMAGES);
    assertThat(loaded).isEqualTo(updated);
    assertThat(loaded.getBaseLocation()).isEqualTo(baseLocation);
    assertThat(loaded.getInventoryTable()).isEqualTo(IMAGES_INVENTORY);
  }

  @ParameterizedTest
  @ValueSource(strings = {"*.jpg", "[a-z"})
  public void testInvalidFilterIsRejected(String pattern) {
    DirectoryScannerConfig invalid =
        DirectoryScannerConfig.builder()
            .setFilter(DirectoryFilter.builder().setExclude(List.of(pattern)).build())
            .build();

    try (Response response =
        directoryApi.tryCreateDirectory(
            catalogName, IMAGES, location("images/"), invalid, Map.of())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.BAD_REQUEST.getStatusCode());
    }
    assertThat(directoryApi.listDirectories(catalogName, NS)).isEmpty();
    assertThat(restCatalog.tableExists(IMAGES_INVENTORY)).isFalse();

    directoryApi.createDirectory(
        catalogName, IMAGES, location("images/"), JPEG_SCANNER_CONFIG, Map.of());
    try (Response response =
        directoryApi.tryUpdateDirectory(
            catalogName,
            IMAGES,
            UpdateDirectoryRequest.builder().setScannerConfig(invalid).build())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.BAD_REQUEST.getStatusCode());
    }
    assertThat(directoryApi.getDirectory(catalogName, IMAGES).getScannerConfig())
        .isEqualTo(JPEG_SCANNER_CONFIG);
  }

  @Test
  public void testCreateWhenNameIsUsedByTable() {
    restCatalog.createTable(IMAGES, SCHEMA);

    try (Response response =
        directoryApi.tryCreateDirectory(catalogName, IMAGES, location("images/"))) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.CONFLICT.getStatusCode());
    }
    assertThat(directoryApi.listDirectories(catalogName, NS)).isEmpty();
    assertThat(restCatalog.tableExists(IMAGES_INVENTORY)).isFalse();
  }

  @Test
  public void testCreateWhenInventoryTableExists() {
    restCatalog.createTable(IMAGES_INVENTORY, SCHEMA);

    try (Response response =
        directoryApi.tryCreateDirectory(catalogName, IMAGES, location("images/"))) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.CONFLICT.getStatusCode());
    }
    assertThat(directoryApi.listDirectories(catalogName, NS)).isEmpty();
    // The existing table is left untouched
    assertThat(restCatalog.loadTable(IMAGES_INVENTORY).schema().asStruct())
        .isEqualTo(SCHEMA.asStruct());
  }

  @Test
  public void testCreateOutsideAllowedLocationsIsForbidden() {
    URI outside = rootUri.resolve("not-allowed-" + UUID.randomUUID() + "/");

    try (Response response =
        directoryApi.tryCreateDirectory(catalogName, IMAGES, outside.toString())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.FORBIDDEN.getStatusCode());
    }
    assertThat(directoryApi.listDirectories(catalogName, NS)).isEmpty();
    assertThat(restCatalog.tableExists(IMAGES_INVENTORY)).isFalse();
  }

  @Test
  public void testCreateOverlappingSiblingTableIsForbidden() {
    String tableLocation =
        restCatalog.buildTable(TableIdentifier.of(NS, "sibling"), SCHEMA).create().location();

    try (Response response = directoryApi.tryCreateDirectory(catalogName, IMAGES, tableLocation)) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.FORBIDDEN.getStatusCode());
    }
    assertThat(directoryApi.listDirectories(catalogName, NS)).isEmpty();
  }

  @ParameterizedTest
  @ValueSource(strings = {"media/images/", "media/images/thumbs/", "media/"})
  public void testCreateOverlappingDirectoryIsForbidden(String path) {
    directoryApi.createDirectory(catalogName, IMAGES, location("media/images/"), null, Map.of());

    TableIdentifier other = TableIdentifier.of(NS, "other");
    try (Response response = directoryApi.tryCreateDirectory(catalogName, other, location(path))) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.FORBIDDEN.getStatusCode());
    }
    assertThat(directoryApi.listDirectories(catalogName, NS)).containsExactly(IMAGES);
  }

  @Test
  public void testCreateDirectoriesWithSharedPrefix() {
    // The base location is handled as a folder, so "images" and "images-old" do not overlap
    directoryApi.createDirectory(catalogName, IMAGES, location("images"), null, Map.of());
    TableIdentifier old = TableIdentifier.of(NS, "old");
    directoryApi.createDirectory(catalogName, old, location("images-old"), null, Map.of());

    assertThat(directoryApi.listDirectories(catalogName, NS))
        .containsExactlyInAnyOrder(IMAGES, old);
  }

  @Test
  public void testCreateTableInsideDirectoryIsForbidden() {
    directoryApi.createDirectory(catalogName, IMAGES, location("images/"), null, Map.of());

    assertThatThrownBy(() ->
            restCatalog
                .buildTable(TableIdentifier.of(NS, "inside"), SCHEMA)
                .withLocation(location("images/inside"))
                .create())
        .isInstanceOf(ForbiddenException.class);
  }

  @Test
  public void testInventoryTableUnderBaseLocation() {
    // The base location contains the namespace location, and so the inventory table location
    String baseLocation = catalogBaseLocation.toString();
    Directory created =
        directoryApi.createDirectory(catalogName, IMAGES, baseLocation, null, Map.of());

    assertThat(created.getInventoryTable()).isEqualTo(IMAGES_INVENTORY);
    assertThat(restCatalog.loadTable(IMAGES_INVENTORY).location()).startsWith(baseLocation);
    // Other tables cannot be created under the base location
    assertThatThrownBy(() -> restCatalog.createTable(TableIdentifier.of(NS, "other"), SCHEMA))
        .isInstanceOf(ForbiddenException.class);

    directoryApi.dropDirectory(catalogName, IMAGES);
    assertThat(restCatalog.tableExists(IMAGES_INVENTORY)).isFalse();
  }

  @Test
  public void testListIsPaginated() {
    List<TableIdentifier> directories =
        List.of(
            TableIdentifier.of(NS, "d1"),
            TableIdentifier.of(NS, "d2"),
            TableIdentifier.of(NS, "d3"));
    for (TableIdentifier directory : directories) {
      directoryApi.createDirectory(
          catalogName, directory, location(directory.name() + "/"), null, Map.of());
    }

    // The catalog has a maximum page size of 2: a request without page token nor page size is
    // paginated too.
    ListDirectoriesResponse firstPage = directoryApi.listDirectories(catalogName, NS, Map.of());
    assertThat(firstPage.getIdentifiers()).hasSize(2);
    assertThat(firstPage.getNextPageToken()).isNotNull();
    ListDirectoriesResponse secondPage =
        directoryApi.listDirectories(
            catalogName, NS, Map.of("pageToken", firstPage.getNextPageToken()));
    assertThat(secondPage.getIdentifiers()).hasSize(1);
    assertThat(secondPage.getNextPageToken()).isNull();

    assertThat(firstPage.getIdentifiers()).doesNotContainAnyElementsOf(secondPage.getIdentifiers());
  }

  @Test
  public void testExternalCatalogIsRejected() throws IOException {
    String externalCatalogName = client.newEntityName("external-directory");
    URI externalLocation = rootUri.resolve(externalCatalogName + "/");
    createCatalog(
        ExternalCatalog.builder()
            .setType(Catalog.TypeEnum.EXTERNAL)
            .setName(externalCatalogName)
            .setProperties(CatalogProperties.builder(externalLocation.toString()).build())
            .setStorageConfigInfo(fileStorage(externalLocation))
            .build());
    try (RESTCatalog externalCatalog =
        IcebergHelper.restCatalog(
            endpoints, externalCatalogName, Map.of(), client.obtainToken(principal))) {
      externalCatalog.createNamespace(NS);
    }

    try (Response response =
        directoryApi.tryCreateDirectory(
            externalCatalogName, IMAGES, externalLocation.resolve("images/").toString())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.BAD_REQUEST.getStatusCode());
    }
  }

  @Test
  public void testReadOnlyPrincipalCannotUpdateOrDrop() {
    String baseLocation = location("images/");
    directoryApi.createDirectory(catalogName, IMAGES, baseLocation, null, Map.of());

    String readerRole = "directory-reader-" + UUID.randomUUID();
    PrincipalWithCredentials reader =
        managementApi.createPrincipalWithRole(
            "directory-reader-user-" + UUID.randomUUID(), readerRole);
    String readerCatalogRole = "directory_reader_catalog_role";
    managementApi.createCatalogRole(catalogName, readerCatalogRole);
    managementApi.addGrant(
        catalogName,
        readerCatalogRole,
        new CatalogGrant(CatalogPrivilege.TABLE_READ_PROPERTIES, GrantResource.TypeEnum.CATALOG));
    managementApi.grantCatalogRoleToPrincipalRole(
        readerRole, catalogName, managementApi.getCatalogRole(catalogName, readerCatalogRole));
    DirectoryApi readerApi = client.directoryApi(client.obtainToken(reader));

    assertThat(readerApi.getDirectory(catalogName, IMAGES).getBaseLocation())
        .isEqualTo(baseLocation);
    try (Response response =
        readerApi.tryUpdateDirectory(
            catalogName,
            IMAGES,
            UpdateDirectoryRequest.builder().setProperties(Map.of("a", "b")).build())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.FORBIDDEN.getStatusCode());
    }
    try (Response response = readerApi.tryDropDirectory(catalogName, IMAGES)) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.FORBIDDEN.getStatusCode());
    }
    assertThat(directoryApi.getDirectory(catalogName, IMAGES).getProperties()).isEmpty();
    assertThat(directoryApi.listDirectories(catalogName, NS)).containsExactly(IMAGES);
  }
}
