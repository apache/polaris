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

package org.apache.polaris.service.catalog.iceberg;

import static org.apache.iceberg.CatalogProperties.FILE_IO_IMPL;
import static org.apache.polaris.core.config.FeatureConfiguration.ALLOW_TABLE_LOCATION_OVERLAP;
import static org.apache.polaris.core.config.FeatureConfiguration.ALLOW_UNSTRUCTURED_TABLE_LOCATION;
import static org.apache.polaris.core.config.FeatureConfiguration.OPTIMIZED_SIBLING_CHECK;
import static org.apache.polaris.core.entity.table.IcebergTableLikeEntity.USER_SPECIFIED_WRITE_METADATA_LOCATION_KEY;
import static org.apache.polaris.service.admin.PolarisAuthzTestBase.SCHEMA;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import jakarta.ws.rs.core.Response;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.GenericStatisticsFile;
import org.apache.iceberg.ImmutableGenericPartitionStatisticsFile;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionStatisticsFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.rest.requests.CreateNamespaceRequest;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.CreateViewRequest;
import org.apache.iceberg.rest.requests.ImmutableCreateViewRequest;
import org.apache.iceberg.rest.requests.ImmutableRegisterTableRequest;
import org.apache.iceberg.rest.requests.RenameTableRequest;
import org.apache.iceberg.rest.requests.UpdateNamespacePropertiesRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.GetNamespaceResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.view.ImmutableSQLViewRepresentation;
import org.apache.iceberg.view.ImmutableViewVersion;
import org.apache.polaris.core.admin.model.Catalog;
import org.apache.polaris.core.admin.model.CatalogProperties;
import org.apache.polaris.core.admin.model.CreateCatalogRequest;
import org.apache.polaris.core.admin.model.FileStorageConfigInfo;
import org.apache.polaris.core.admin.model.StorageConfigInfo;
import org.apache.polaris.core.admin.model.UpdateCatalogRequest;
import org.apache.polaris.core.entity.CatalogEntity;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.persistence.PolarisMetaStoreManager;
import org.apache.polaris.core.rest.NamespaceUtils;
import org.apache.polaris.service.TestServices;
import org.apache.polaris.service.catalog.AccessDelegationMode;
import org.jetbrains.annotations.NotNull;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

public class IcebergAllowedLocationTest {
  private static final String namespace = "ns";
  private static final String catalog = "test-catalog";

  private static final String VIEW_QUERY = "select * from ns.tbl";
  public static final ImmutableViewVersion VIEW_VERSION =
      ImmutableViewVersion.builder()
          .versionId(1)
          .timestampMillis(System.currentTimeMillis())
          .schemaId(1)
          .defaultNamespace(Namespace.of(namespace))
          .addRepresentations(
              ImmutableSQLViewRepresentation.builder().sql(VIEW_QUERY).dialect("spark").build())
          .build();

  // UUID v7
  private static final UUID IDEMPOTENCY_KEY = new UUID(116617318654508422L, -7820829973016961092L);

  private String getTableName() {
    return "table_" + UUID.randomUUID();
  }

  @Test
  void testCreateTableOutSideOfCatalogAllowedLocations(@TempDir Path tmpDir) {
    var services = getTestServices();

    var catalogLocation = tmpDir.resolve(catalog).toAbsolutePath().toUri().toString();
    var namespaceLocation = tmpDir.resolve(namespace).toAbsolutePath().toUri().toString();
    assertNotEquals(catalogLocation, namespaceLocation);

    createCatalog(services, Map.of(), catalogLocation, null);

    // create a namespace outside of catalog allowed locations
    createNamespace(services, namespaceLocation);

    // create a table under the namespace
    var createTableRequest =
        CreateTableRequest.builder().withName(getTableName()).withSchema(SCHEMA).build();

    assertThrows(
        ForbiddenException.class,
        () ->
            services
                .restApi()
                .createTable(
                    catalog,
                    namespace,
                    createTableRequest,
                    null,
                    IDEMPOTENCY_KEY,
                    services.realmContext(),
                    services.securityContext()));
  }

  @Test
  void testCreateTableInsideOfCatalogAllowedLocations(@TempDir Path tmpDir) {
    var services = getTestServices();

    var catalogLocation = tmpDir.resolve(catalog).toAbsolutePath().toUri().toString();
    var namespaceLocation = tmpDir.resolve(namespace).toAbsolutePath().toUri().toString();
    assertNotEquals(catalogLocation, namespaceLocation);

    // add the namespace location to the allowed locations of the catalog
    createCatalog(services, Map.of(), catalogLocation, List.of(tmpDir.toUri().toString()));

    createNamespace(services, namespaceLocation);

    // create a table under the namespace
    var createTableRequest =
        CreateTableRequest.builder().withName(getTableName()).withSchema(SCHEMA).build();

    var response =
        services
            .restApi()
            .createTable(
                catalog,
                namespace,
                createTableRequest,
                null,
                IDEMPOTENCY_KEY,
                services.realmContext(),
                services.securityContext());

    assertEquals(response.getStatus(), Response.Status.OK.getStatusCode());
  }

  @Test
  void testCreateTableStagedOutsideOfCatalogAllowedLocations(@TempDir Path tmpDir) {
    var services = getTestServices();

    var catalogLocation = tmpDir.resolve(catalog).toAbsolutePath().toUri().toString();
    var namespaceLocation = tmpDir.resolve(namespace).toAbsolutePath().toUri().toString();
    assertNotEquals(catalogLocation, namespaceLocation);

    createCatalog(services, Map.of(), catalogLocation, null);

    // create a namespace outside of catalog allowed locations
    createNamespace(services, namespaceLocation);

    var createTableRequest =
        CreateTableRequest.builder()
            .withName(getTableName())
            .withSchema(SCHEMA)
            .stageCreate()
            .build();

    assertThrows(
        ForbiddenException.class,
        () ->
            services
                .restApi()
                .createTable(
                    catalog,
                    namespace,
                    createTableRequest,
                    List.of("vended-credentials"),
                    IDEMPOTENCY_KEY,
                    services.realmContext(),
                    services.securityContext()));
  }

  @Test
  void testCreateTableStagedInsideCatalogAllowedLocations(@TempDir Path tmpDir) {
    var services = getTestServices();

    var catalogLocation = tmpDir.resolve(catalog).toAbsolutePath().toUri().toString();
    var namespaceLocation = tmpDir.resolve(namespace).toAbsolutePath().toUri().toString();
    assertNotEquals(catalogLocation, namespaceLocation);

    createCatalog(services, Map.of(), catalogLocation, List.of(tmpDir.toUri().toString()));
    createNamespace(services, namespaceLocation);

    var createTableRequest =
        CreateTableRequest.builder()
            .withName(getTableName())
            .withSchema(SCHEMA)
            .stageCreate()
            .build();

    try (Response response =
        services
            .restApi()
            .createTable(
                catalog,
                namespace,
                createTableRequest,
                List.of("vended-credentials"),
                IDEMPOTENCY_KEY,
                services.realmContext(),
                services.securityContext())) {
      assertEquals(response.getStatus(), Response.Status.OK.getStatusCode());
    }
  }

  @Test
  void testCreateTableStagedWithExplicitLocationOutsideAllowedLocations(@TempDir Path tmpDir) {
    var services = getTestServices();

    var catalogLocation = tmpDir.resolve(catalog).toAbsolutePath().toUri().toString();
    var namespaceLocation = catalogLocation + "/" + namespace;
    var externalLocation = tmpDir.resolve("external-location").toAbsolutePath().toUri().toString();

    createCatalog(services, Map.of(), catalogLocation, List.of(catalogLocation));
    createNamespace(services, namespaceLocation);

    var createTableRequest =
        CreateTableRequest.builder()
            .withLocation(externalLocation)
            .withName(getTableName())
            .withSchema(SCHEMA)
            .stageCreate()
            .build();

    assertThrows(
        ForbiddenException.class,
        () ->
            services
                .restApi()
                .createTable(
                    catalog,
                    namespace,
                    createTableRequest,
                    null,
                    IDEMPOTENCY_KEY,
                    services.realmContext(),
                    services.securityContext()));
  }

  @Test
  void testCreateTableStagedWithExplicitLocationInsideAllowedLocations(@TempDir Path tmpDir) {
    var services = getTestServices();

    var catalogLocation = tmpDir.resolve(catalog).toAbsolutePath().toUri().toString();
    var namespaceLocation = catalogLocation + "/" + namespace;
    var customLocation = namespaceLocation + "/custom-location";

    createCatalog(services, Map.of(), catalogLocation, List.of(catalogLocation));
    createNamespace(services, namespaceLocation);

    var createTableRequest =
        CreateTableRequest.builder()
            .withLocation(customLocation)
            .withName(getTableName())
            .withSchema(SCHEMA)
            .stageCreate()
            .build();

    try (Response response =
        services
            .restApi()
            .createTable(
                catalog,
                namespace,
                createTableRequest,
                List.of("vended-credentials"),
                IDEMPOTENCY_KEY,
                services.realmContext(),
                services.securityContext())) {
      assertEquals(response.getStatus(), Response.Status.OK.getStatusCode());
    }
  }

  private static TestServices getTestServices() {
    Map<String, Object> strictServicesWithOptimizedOverlapCheck =
        Map.of(
            "ALLOW_TABLE_LOCATION_OVERLAP",
            "true",
            "ALLOW_INSECURE_STORAGE_TYPES",
            "true",
            "SUPPORTED_CATALOG_STORAGE_TYPES",
            List.of("FILE"),
            OPTIMIZED_SIBLING_CHECK.key(),
            "true",
            "ALLOW_NAMESPACE_CUSTOM_LOCATION",
            "true");
    TestServices services =
        TestServices.builder().config(strictServicesWithOptimizedOverlapCheck).build();
    return services;
  }

  @Test
  void testViewWithAllowedLocations(@TempDir Path tmpDir) {
    var viewId = TableIdentifier.of(namespace, "view");
    var services = getTestServices();
    var catalogLocation = tmpDir.resolve(catalog).toAbsolutePath().toUri().toString();
    createCatalog(services, Map.of(), catalogLocation, List.of(catalogLocation));
    var namespaceLocation = catalogLocation + "/" + namespace;
    createNamespace(services, namespaceLocation);

    // create a view with allowed locations
    String customAllowedLocation1 = Paths.get(namespaceLocation, "custom-location1").toString();
    String customAllowedLocation2 = Paths.get(customAllowedLocation1, "metadata2").toString();

    CreateViewRequest createViewRequest =
        getCreateViewRequest(customAllowedLocation2, viewId.name(), customAllowedLocation1);
    var response =
        services
            .restApi()
            .createView(
                catalog,
                namespace,
                createViewRequest,
                services.realmContext(),
                services.securityContext());

    assertEquals(response.getStatus(), Response.Status.OK.getStatusCode());

    // update the view with allowed locations
    String customAllowedLocation3 = Paths.get(customAllowedLocation1, "metadata3").toString();

    Map<String, String> updatedProperties = new HashMap<>();
    updatedProperties.put(USER_SPECIFIED_WRITE_METADATA_LOCATION_KEY, customAllowedLocation3);

    UpdateTableRequest updateRequest =
        UpdateTableRequest.create(
            viewId, List.of(), List.of(new MetadataUpdate.SetProperties(updatedProperties)));

    var updateResponse =
        services
            .catalogAdapter()
            .newHandler(services.securityContext(), catalog)
            .replaceView(viewId, updateRequest);
    assertEquals(
        updateResponse.metadata().properties().get(USER_SPECIFIED_WRITE_METADATA_LOCATION_KEY),
        customAllowedLocation3);
  }

  @Test
  void testUnchangedViewWithoutStorageConfigRejectsDisabledFileStorage(@TempDir Path tmpDir) {
    Map<String, Object> config =
        new HashMap<>(
            Map.of(
                "ALLOW_INSECURE_STORAGE_TYPES",
                "true",
                "ALLOW_SPECIFYING_FILE_IO_IMPL",
                "true",
                "SUPPORTED_CATALOG_STORAGE_TYPES",
                List.of("FILE")));
    var services = TestServices.builder().config(config).build();
    // Seed an older catalog without storage configuration; the current REST API requires one.
    var callContext = services.newCallContext();
    CatalogEntity catalogEntity =
        new CatalogEntity.Builder()
            .setName(catalog)
            .addProperty(FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO")
            .setCatalogType(Catalog.TypeEnum.INTERNAL.name())
            .setCreateTimestamp(services.clock().millis())
            .setDefaultBaseLocation(tmpDir.toAbsolutePath().toUri().toString())
            .setId(services.metaStoreManager().generateNewEntityId(callContext).getId())
            .build();
    assertThat(
            services
                .metaStoreManager()
                .createCatalog(callContext, catalogEntity, List.of())
                .isSuccess())
        .isTrue();
    newHandler(services)
        .createNamespace(
            CreateNamespaceRequest.builder().withNamespace(Namespace.of(namespace)).build());
    newHandler(services)
        .createView(
            Namespace.of(namespace),
            ImmutableCreateViewRequest.builder()
                .name("v")
                .schema(SCHEMA)
                .viewVersion(VIEW_VERSION)
                .build());
    TableIdentifier viewId = TableIdentifier.of(namespace, "v");
    UpdateTableRequest update =
        UpdateTableRequest.create(
            viewId,
            List.of(),
            List.of(new MetadataUpdate.SetProperties(Map.of("comment", "updated"))));
    newHandler(services).replaceView(viewId, update);
    config.put("SUPPORTED_CATALOG_STORAGE_TYPES", List.of("S3"));
    UpdateTableRequest secondUpdate =
        UpdateTableRequest.create(
            viewId,
            List.of(),
            List.of(new MetadataUpdate.SetProperties(Map.of("comment", "updated again"))));
    assertThatThrownBy(() -> newHandler(services).replaceView(viewId, secondUpdate))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("File locations are not allowed");
  }

  @Test
  void testViewOutsideAllowedLocations(@TempDir Path tmpDir) {
    var viewId = TableIdentifier.of(namespace, "view");
    var services = getTestServices();

    var catalogBaseLocation = tmpDir.resolve(catalog).toAbsolutePath().toUri().toString();
    var namespaceLocation = catalogBaseLocation + "/" + namespace;

    createCatalog(services, Map.of(), catalogBaseLocation, List.of(catalogBaseLocation));
    createNamespace(services, namespaceLocation);

    var locationNotAllowed =
        tmpDir.resolve("location-not-allowed").toAbsolutePath().toUri().toString();
    var locationAllowed = Paths.get(namespaceLocation, "custom-location").toString();

    // Test 1: Create a view with allowed location, and update it with a location not allowed
    var properties = new HashMap<String, String>();

    CreateViewRequest createViewRequest =
        ImmutableCreateViewRequest.builder()
            .name(viewId.name())
            .schema(SCHEMA)
            .viewVersion(VIEW_VERSION)
            .location(locationAllowed)
            .properties(properties)
            .build();

    var response =
        services
            .restApi()
            .createView(
                catalog,
                namespace,
                createViewRequest,
                services.realmContext(),
                services.securityContext());
    assertEquals(response.getStatus(), Response.Status.OK.getStatusCode());

    Map<String, String> updatedProperties = new HashMap<>();
    updatedProperties.put(USER_SPECIFIED_WRITE_METADATA_LOCATION_KEY, locationNotAllowed);

    var updateRequest =
        UpdateTableRequest.create(
            viewId,
            List.of(), // requirements
            List.of(new MetadataUpdate.SetProperties(updatedProperties)));

    assertThatThrownBy(() ->
        services
            .catalogAdapter()
            .newHandler(services.securityContext(), catalog)
            .replaceView(viewId, updateRequest));

    // Test 2: Try to create a view with location not allowed
    var createViewRequestNotAllowed =
        getCreateViewRequest(locationNotAllowed, "view2", locationNotAllowed);

    assertThatThrownBy(() ->
            services
                .restApi()
                .createView(
                    catalog,
                    namespace,
                    createViewRequestNotAllowed,
                    services.realmContext(),
                    services.securityContext()))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("Invalid locations");

    // Test 3: Try to create a view with metadata location not allowed
    var createViewRequestMetadataNotAllowed =
        getCreateViewRequest(locationNotAllowed, "view3", locationAllowed);

    assertThatThrownBy(() ->
            services
                .restApi()
                .createView(
                    catalog,
                    namespace,
                    createViewRequestMetadataNotAllowed,
                    services.realmContext(),
                    services.securityContext()))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("Invalid locations");
  }

  private static @NotNull CreateViewRequest getCreateViewRequest(
      String writeMetadataPath, String viewName, String location) {
    var properties = new HashMap<String, String>();
    properties.put(USER_SPECIFIED_WRITE_METADATA_LOCATION_KEY, writeMetadataPath);
    return ImmutableCreateViewRequest.builder()
        .name(viewName)
        .schema(SCHEMA)
        .viewVersion(VIEW_VERSION)
        .location(location)
        .properties(properties)
        .build();
  }

  @Test
  void testSetWriteDataPathToSubdirectoryUnderTableLocation(@TempDir Path tmpDir) {
    var services = getTestServices();
    var tableName = getTableName();
    var tableId = TableIdentifier.of(namespace, tableName);

    var catalogLocation = tmpDir.resolve(catalog).toAbsolutePath().toUri().toString();
    var namespaceLocation = catalogLocation + "/" + namespace;

    createCatalog(services, Map.of(), catalogLocation, List.of(catalogLocation));
    createNamespace(services, namespaceLocation);

    var createTableRequest =
        CreateTableRequest.builder().withName(tableName).withSchema(SCHEMA).build();

    var createResponse =
        services
            .restApi()
            .createTable(
                catalog,
                namespace,
                createTableRequest,
                null,
                IDEMPOTENCY_KEY,
                services.realmContext(),
                services.securityContext());
    assertThat(createResponse.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
    var tableLocation = namespaceLocation + "/" + tableName;

    // Update the table to set write.data.path to a subdirectory under the table's location
    String writeDataPath = tableLocation + "/alternative_data";
    Map<String, String> updatedProperties = new HashMap<>();
    updatedProperties.put("write.data.path", writeDataPath);

    var updateRequest =
        UpdateTableRequest.create(
            tableId, List.of(), List.of(new MetadataUpdate.SetProperties(updatedProperties)));

    var updateResponse =
        services
            .catalogAdapter()
            .newHandler(services.securityContext(), catalog)
            .updateTable(tableId, updateRequest);

    assertThat(updateResponse.tableMetadata().properties())
        .containsEntry("write.data.path", writeDataPath);
  }

  @Test
  void testUpdateTableRejectsManifestListOutsideAllowedLocations(@TempDir Path tmpDir) {
    var tableName = getTableName();
    var tableId = TableIdentifier.of(namespace, tableName);

    var services = createTableUnderAllowedCatalogLocation(tmpDir, tableName);

    var outsideLocation = tmpDir.resolve("outside").toAbsolutePath().toUri().toString();
    var snapshot =
        new TestSnapshot(1L, 1L, null, System.currentTimeMillis(), outsideLocation + "snap.avro");

    var updateRequest =
        UpdateTableRequest.create(
            tableId, List.of(), List.of(new MetadataUpdate.AddSnapshot(snapshot)));

    assertThatThrownBy(() ->
            services
                .catalogAdapter()
                .newHandler(services.securityContext(), catalog)
                .updateTable(tableId, updateRequest))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("Invalid locations");
  }

  @Test
  void testUpdateTableRejectsStatisticsFileOutsideAllowedLocations(@TempDir Path tmpDir) {
    var tableName = getTableName();
    var tableId = TableIdentifier.of(namespace, tableName);

    var services = createTableUnderAllowedCatalogLocation(tmpDir, tableName);

    var outsideLocation = tmpDir.resolve("outside").toAbsolutePath().toUri().toString();
    StatisticsFile statisticsFile =
        new GenericStatisticsFile(1L, outsideLocation + "stats.puffin", 1L, 1L, List.of());

    var updateRequest =
        UpdateTableRequest.create(
            tableId, List.of(), List.of(new MetadataUpdate.SetStatistics(statisticsFile)));

    assertThatThrownBy(() ->
            services
                .catalogAdapter()
                .newHandler(services.securityContext(), catalog)
                .updateTable(tableId, updateRequest))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("Invalid locations");
  }

  @Test
  void testUpdateTableRejectsPartitionStatisticsFileOutsideAllowedLocations(@TempDir Path tmpDir) {
    var tableName = getTableName();
    var tableId = TableIdentifier.of(namespace, tableName);

    var services = createTableUnderAllowedCatalogLocation(tmpDir, tableName);

    var outsideLocation = tmpDir.resolve("outside").toAbsolutePath().toUri().toString();
    PartitionStatisticsFile partitionStatisticsFile =
        ImmutableGenericPartitionStatisticsFile.builder()
            .snapshotId(1L)
            .path(outsideLocation + "partition-stats.puffin")
            .fileSizeInBytes(1L)
            .build();

    var updateRequest =
        UpdateTableRequest.create(
            tableId,
            List.of(),
            List.of(new MetadataUpdate.SetPartitionStatistics(partitionStatisticsFile)));

    assertThatThrownBy(() ->
            services
                .catalogAdapter()
                .newHandler(services.securityContext(), catalog)
                .updateTable(tableId, updateRequest))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("Invalid locations");
  }

  @Test
  void testUpdateTableAcceptsManySnapshotsSharingMetadataDirectory(@TempDir Path tmpDir) {
    var tableName = getTableName();
    var tableId = TableIdentifier.of(namespace, tableName);
    var services = getTestServices();
    var catalogLocation = tmpDir.resolve(catalog).toAbsolutePath().toUri().toString();
    createCatalog(services, Map.of(), catalogLocation, List.of(catalogLocation));
    createNamespace(services, catalogLocation + "/" + namespace);
    var tableLocation = createTableLocation(services, namespace, tableName);

    List<MetadataUpdate> updates = snapshotUpdates(tableLocation + "/metadata/", 50);

    var response =
        newHandler(services)
            .updateTable(tableId, UpdateTableRequest.create(tableId, List.of(), updates));

    assertThat(response.tableMetadata().snapshots()).hasSize(50);
  }

  @Test
  void testUpdateTableRejectsManifestListOutsideAllowedLocationsAmongValidSnapshots(
      @TempDir Path tmpDir) {
    var tableName = getTableName();
    var tableId = TableIdentifier.of(namespace, tableName);
    var services = getTestServices();
    var catalogLocation = tmpDir.resolve(catalog).toAbsolutePath().toUri().toString();
    createCatalog(services, Map.of(), catalogLocation, List.of(catalogLocation));
    createNamespace(services, catalogLocation + "/" + namespace);
    var tableLocation = createTableLocation(services, namespace, tableName);

    List<MetadataUpdate> updates =
        new ArrayList<>(snapshotUpdates(tableLocation + "/metadata/", 10));
    // the directory does not exist, so toUri() returns it without a trailing slash
    var outsideDirectory = tmpDir.resolve("outside").toAbsolutePath().toUri() + "/";
    updates.add(
        new MetadataUpdate.AddSnapshot(
            new TestSnapshot(
                11L, 11L, 10L, System.currentTimeMillis(), outsideDirectory + "snap.avro")));
    var updateRequest = UpdateTableRequest.create(tableId, List.of(), updates);

    // directories are validated, not the individual manifest lists
    assertThatThrownBy(() -> newHandler(services).updateTable(tableId, updateRequest))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("Invalid locations")
        .hasMessageContaining(outsideDirectory)
        .hasMessageNotContaining(".avro");
  }

  @Test
  void testRegularCommitValidatesOnlyNewMetadataReferences(@TempDir Path tmpDir) {
    var tableName = getTableName();
    var tableId = TableIdentifier.of(namespace, tableName);
    var services = getTestServices();
    var catalogLocation = tmpDir.resolve(catalog).toAbsolutePath().toUri().toString();
    createCatalog(services, Map.of(), catalogLocation, List.of(catalogLocation));
    createNamespace(services, catalogLocation + "/" + namespace);
    var tableLocation = createTableLocation(services, namespace, tableName);

    newHandler(services)
        .updateTable(
            tableId,
            UpdateTableRequest.create(
                tableId, List.of(), snapshotUpdates(tableLocation + "/old-manifests/", 5)));

    // the directory does not exist, so toUri() returns it without a trailing slash
    var outsideDirectory = tmpDir.resolve("outside").toAbsolutePath().toUri() + "/";
    var updateRequest =
        UpdateTableRequest.create(
            tableId,
            List.of(),
            List.of(
                new MetadataUpdate.AddSnapshot(
                    new TestSnapshot(
                        6L, 6L, 5L, System.currentTimeMillis(), outsideDirectory + "snap.avro"))));

    // only the new manifest list is validated, not those of the existing snapshots
    assertThatThrownBy(() -> newHandler(services).updateTable(tableId, updateRequest))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining(outsideDirectory)
        .hasMessageNotContaining("old-manifests");
  }

  @ParameterizedTest
  @ValueSource(
      strings = {TableProperties.WRITE_DATA_LOCATION, TableProperties.WRITE_METADATA_LOCATION})
  void testWritePathChangeDoesNotRevalidateExistingMetadataReferences(
      String writePathProperty, @TempDir Path tmpDir) {
    var tableName = getTableName();
    var tableId = TableIdentifier.of(namespace, tableName);
    var services = getTestServices();
    var catalogLocation = tmpDir.resolve(catalog).toAbsolutePath().toUri().toString();
    createCatalog(services, Map.of(), catalogLocation, List.of(catalogLocation));
    createNamespace(services, catalogLocation + "/" + namespace);
    var tableLocation = createTableLocation(services, namespace, tableName);

    newHandler(services)
        .updateTable(
            tableId,
            UpdateTableRequest.create(
                tableId, List.of(), snapshotUpdates(tableLocation + "/old-manifests/", 5)));

    // outside the table location, so it is not folded into it when the locations are collected
    var newWritePath = tableLocation + "-elsewhere";
    var outsideDirectory = tmpDir.resolve("outside").toAbsolutePath().toUri() + "/";
    var updateRequest =
        UpdateTableRequest.create(
            tableId,
            List.of(),
            List.of(
                new MetadataUpdate.SetProperties(Map.of(writePathProperty, newWritePath)),
                new MetadataUpdate.AddSnapshot(
                    new TestSnapshot(
                        6L, 6L, 5L, System.currentTimeMillis(), outsideDirectory + "snap.avro"))));

    // the new write path and the new manifest list are validated; the manifest lists of the
    // existing snapshots are not
    assertThatThrownBy(() -> newHandler(services).updateTable(tableId, updateRequest))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining(newWritePath)
        .hasMessageContaining(outsideDirectory)
        .hasMessageNotContaining("old-manifests");
  }

  @Test
  void testReplacedStatisticsFileIsValidated(@TempDir Path tmpDir) {
    var tableName = getTableName();
    var tableId = TableIdentifier.of(namespace, tableName);
    var services = getTestServices();
    var catalogLocation = tmpDir.resolve(catalog).toAbsolutePath().toUri().toString();
    createCatalog(services, Map.of(), catalogLocation, List.of(catalogLocation));
    createNamespace(services, catalogLocation + "/" + namespace);
    var tableLocation = createTableLocation(services, namespace, tableName);

    List<MetadataUpdate> updates =
        new ArrayList<>(snapshotUpdates(tableLocation + "/metadata/", 1));
    updates.add(
        new MetadataUpdate.SetStatistics(
            new GenericStatisticsFile(
                1L, tableLocation + "/metadata/stats.puffin", 1L, 1L, List.of())));
    newHandler(services)
        .updateTable(tableId, UpdateTableRequest.create(tableId, List.of(), updates));

    // replace the statistics file of the existing snapshot with one outside the allowed locations
    var outsideDirectory = tmpDir.resolve("outside").toAbsolutePath().toUri() + "/";
    var updateRequest =
        UpdateTableRequest.create(
            tableId,
            List.of(),
            List.of(
                new MetadataUpdate.SetStatistics(
                    new GenericStatisticsFile(
                        1L, outsideDirectory + "stats.puffin", 1L, 1L, List.of()))));

    assertThatThrownBy(() -> newHandler(services).updateTable(tableId, updateRequest))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("Invalid locations")
        .hasMessageContaining(outsideDirectory);
  }

  @Test
  void testTableLocationChangeRevalidatesExistingMetadataReferences(@TempDir Path tmpDir) {
    var tableName = getTableName();
    var tableId = TableIdentifier.of(namespace, tableName);
    var services = getTestServices();
    var catalogLocation = tmpDir.resolve(catalog).toAbsolutePath().toUri().toString();
    var otherLocation = tmpDir.resolve("other").toAbsolutePath().toUri().toString();
    createCatalog(
        services,
        Map.of(ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "true"),
        catalogLocation,
        List.of(catalogLocation, otherLocation));
    createNamespace(services, catalogLocation + "/" + namespace);
    var tableLocation = createTableLocation(services, namespace, tableName);

    newHandler(services)
        .updateTable(
            tableId,
            UpdateTableRequest.create(
                tableId, List.of(), snapshotUpdates(otherLocation + "/old-manifests/", 5)));

    // The existing manifest lists are now outside the allowed locations. Updating the storage
    // configuration replaces the catalog properties, so allow unstructured locations again.
    updateCatalogAllowedLocations(services, List.of(catalogLocation));
    updateCatalogProperties(
        services, Map.of(ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "true"));

    // A regular commit does not validate them again.
    newHandler(services)
        .updateTable(
            tableId,
            UpdateTableRequest.create(
                tableId,
                List.of(),
                List.of(
                    new MetadataUpdate.AddSnapshot(
                        new TestSnapshot(
                            6L,
                            6L,
                            5L,
                            System.currentTimeMillis(),
                            tableLocation + "/metadata/snap-6.avro")))));

    // A commit that changes the table location validates all of them.
    var updateRequest =
        UpdateTableRequest.create(
            tableId,
            List.of(),
            List.of(
                new MetadataUpdate.SetLocation(
                    catalogLocation + "/" + namespace + "/moved-" + tableName)));
    assertThatThrownBy(() -> newHandler(services).updateTable(tableId, updateRequest))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("Invalid locations")
        .hasMessageContaining("old-manifests");
  }

  /**
   * Returns {@code count} snapshot additions, each with its own manifest list in {@code
   * manifestListDirectory}.
   */
  private static List<MetadataUpdate> snapshotUpdates(String manifestListDirectory, int count) {
    List<MetadataUpdate> updates = new ArrayList<>();
    for (long id = 1; id <= count; id++) {
      updates.add(
          new MetadataUpdate.AddSnapshot(
              new TestSnapshot(
                  id,
                  id,
                  id == 1 ? null : id - 1,
                  System.currentTimeMillis(),
                  manifestListDirectory + "snap-" + id + ".avro")));
    }
    return updates;
  }

  private TestServices createTableUnderAllowedCatalogLocation(Path tmpDir, String tableName) {
    var services = getTestServices();
    var catalogLocation = tmpDir.resolve(catalog).toAbsolutePath().toUri().toString();
    var namespaceLocation = catalogLocation + "/" + namespace;

    createCatalog(services, Map.of(), catalogLocation, List.of(catalogLocation));
    createNamespace(services, namespaceLocation);

    var createTableRequest =
        CreateTableRequest.builder().withName(tableName).withSchema(SCHEMA).build();

    var createResponse =
        services
            .restApi()
            .createTable(
                catalog,
                namespace,
                createTableRequest,
                null,
                IDEMPOTENCY_KEY,
                services.realmContext(),
                services.securityContext());
    assertThat(createResponse.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
    return services;
  }

  @Test
  void testRegisterTableRejectsDirectMetadataReferencesOutsideAllowedLocations(@TempDir Path tmpDir)
      throws IOException {
    var services = getTestServices();
    var tableName = getTableName();

    var catalogLocation = tmpDir.resolve(catalog).toAbsolutePath().toUri().toString();
    var namespaceLocation = catalogLocation + "/" + namespace;

    createCatalog(services, Map.of(), catalogLocation, List.of(catalogLocation));
    createNamespace(services, namespaceLocation);

    var tableDir = tmpDir.resolve(catalog).resolve(namespace).resolve(tableName);
    var metadataPath = tableDir.resolve("metadata").resolve("00000.metadata.json");
    Files.createDirectories(metadataPath.getParent());

    var tableLocation = tableDir.toAbsolutePath().toUri().toString();
    var outsideLocation = tmpDir.resolve("outside").toAbsolutePath().toUri().toString();
    var snapshot =
        new TestSnapshot(1L, 1L, null, System.currentTimeMillis(), outsideLocation + "snap.avro");
    var metadata =
        TableMetadata.buildFrom(
                TableMetadata.newTableMetadata(
                    SCHEMA,
                    PartitionSpec.unpartitioned(),
                    SortOrder.unsorted(),
                    tableLocation,
                    Map.of()))
            .addSnapshot(snapshot)
            .build();

    Files.writeString(metadataPath, TableMetadataParser.toJson(metadata), StandardCharsets.UTF_8);

    var registerRequest =
        ImmutableRegisterTableRequest.builder()
            .name(tableName)
            .metadataLocation(metadataPath.toAbsolutePath().toUri().toString())
            .build();

    assertThatThrownBy(() ->
            services
                .catalogAdapter()
                .newHandler(services.securityContext(), catalog)
                .registerTable(
                    Namespace.of(namespace),
                    registerRequest,
                    EnumSet.noneOf(AccessDelegationMode.class),
                    Optional.empty()))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("Invalid locations");
  }

  @Test
  void testCreateNamespaceWhenBaseLocationIsNestedInsideAllowedLocation(@TempDir Path tmpDir) {
    TestServices services =
        TestServices.builder()
            .config(
                Map.of(
                    "ALLOW_INSECURE_STORAGE_TYPES",
                    "true",
                    "SUPPORTED_CATALOG_STORAGE_TYPES",
                    List.of("FILE")))
            .build();

    String allowedLocation = tmpDir.toAbsolutePath().toUri().toString();
    String catalogLocation = tmpDir.resolve("warehouse").toAbsolutePath().toUri().toString();
    createCatalog(services, Map.of(), catalogLocation, List.of(allowedLocation));

    CreateNamespaceRequest derivedLocationRequest =
        CreateNamespaceRequest.builder().withNamespace(Namespace.of(namespace)).build();
    try (Response response =
        services
            .restApi()
            .createNamespace(
                catalog,
                derivedLocationRequest,
                IDEMPOTENCY_KEY,
                services.realmContext(),
                services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
    }

    // A caller-specified location must still be rejected.
    Map<String, String> customLocation = new HashMap<>();
    customLocation.put("location", allowedLocation + "elsewhere");
    CreateNamespaceRequest customLocationRequest =
        CreateNamespaceRequest.builder()
            .withNamespace(Namespace.of("ns2"))
            .setProperties(customLocation)
            .build();
    assertThatThrownBy(() ->
            services
                .restApi()
                .createNamespace(
                    catalog,
                    customLocationRequest,
                    IDEMPOTENCY_KEY,
                    services.realmContext(),
                    services.securityContext()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("has a custom location");
  }

  /**
   * The four namespace-location cases, with ALLOW_NAMESPACE_CUSTOM_LOCATION off for the first three
   * and on for the last.
   */
  @Test
  void testNamespaceCustomLocationRules(@TempDir Path tmpDir) {
    Map<String, Object> baseConfig =
        Map.of(
            "ALLOW_INSECURE_STORAGE_TYPES",
            "true",
            "SUPPORTED_CATALOG_STORAGE_TYPES",
            List.of("FILE"));
    String catalogLocation = tmpDir.toAbsolutePath().toUri().toString();

    TestServices strict = TestServices.builder().config(baseConfig).build();
    createCatalog(strict, Map.of(), catalogLocation, List.of(catalogLocation));
    String defaultBase = String.format("%s/%s", catalogLocation, catalog);

    // 1. No location requested: the default is derived and used.
    assertThat(createNamespaceStatus(strict, "ns1", null))
        .isEqualTo(Response.Status.OK.getStatusCode());

    // 2. The default location, stated explicitly: allowed, it is explicit but not custom.
    assertThat(createNamespaceStatus(strict, "ns2", defaultBase + "/ns2"))
        .isEqualTo(Response.Status.OK.getStatusCode());

    // 3. A location other than the default: rejected as custom.
    assertThatThrownBy(() -> createNamespaceStatus(strict, "ns3", catalogLocation + "elsewhere"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("has a custom location");

    // 4. With custom locations enabled, the same request is allowed.
    Map<String, Object> permissive = new HashMap<>(baseConfig);
    permissive.put("ALLOW_NAMESPACE_CUSTOM_LOCATION", "true");
    TestServices lenient = TestServices.builder().config(permissive).build();
    createCatalog(lenient, Map.of(), catalogLocation, List.of(catalogLocation));
    assertThat(createNamespaceStatus(lenient, "ns4", catalogLocation + "elsewhere"))
        .isEqualTo(Response.Status.OK.getStatusCode());
  }

  private int createNamespaceStatus(TestServices services, String name, String location) {
    CreateNamespaceRequest.Builder request =
        CreateNamespaceRequest.builder().withNamespace(Namespace.of(name));
    if (location != null) {
      Map<String, String> properties = new HashMap<>();
      properties.put("location", location);
      request.setProperties(properties);
    }
    try (Response response =
        services
            .restApi()
            .createNamespace(
                catalog,
                request.build(),
                IDEMPOTENCY_KEY,
                services.realmContext(),
                services.securityContext())) {
      return response.getStatus();
    }
  }

  /**
   * With custom namespace locations disabled, restating a namespace's existing default location was
   * rejected because the update validated the pre-update entity against the namespace itself as its
   * own parent.
   */
  @Test
  void testNamespacePropertyUpdateAcceptsTheDefaultLocation(@TempDir Path tmpDir) {
    TestServices services =
        TestServices.builder()
            .config(
                Map.of(
                    "ALLOW_INSECURE_STORAGE_TYPES",
                    "true",
                    "SUPPORTED_CATALOG_STORAGE_TYPES",
                    List.of("FILE")))
            .build();

    Path warehouse = tmpDir.resolve("warehouse");
    String catalogLocation = warehouse.toAbsolutePath().toUri().toString();
    createCatalog(services, Map.of(), catalogLocation, List.of(catalogLocation));

    // createCatalog derives default-base-location as <catalogLocation>/<catalog>, so the
    // namespace's default location is one level below that.
    String defaultLocation =
        warehouse.resolve(catalog).resolve(namespace).toAbsolutePath().toUri().toString();
    createNamespace(services, defaultLocation);

    // Restating the location the namespace already has is not a custom location.
    updateNamespaceProperties(services, Map.of("location", defaultLocation));

    // A different location is still rejected.
    String otherLocation = warehouse.resolve("elsewhere").toAbsolutePath().toUri().toString();
    assertThatThrownBy(() -> updateNamespaceProperties(services, Map.of("location", otherLocation)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("has a custom location");
  }

  private void createCatalog(
      TestServices services,
      Map<String, String> catalogConfig,
      String catalogLocation,
      List<String> allowedLocations) {
    CatalogProperties.Builder propertiesBuilder =
        CatalogProperties.builder()
            .setDefaultBaseLocation(String.format("%s/%s", catalogLocation, catalog))
            .putAll(catalogConfig);

    StorageConfigInfo config =
        FileStorageConfigInfo.builder()
            .setStorageType(StorageConfigInfo.StorageTypeEnum.FILE)
            .setAllowedLocations(allowedLocations)
            .build();

    Catalog catalogObject =
        new Catalog(
            Catalog.TypeEnum.INTERNAL,
            catalog,
            propertiesBuilder.build(),
            1725487592064L,
            1725487592064L,
            1,
            config);
    try (Response response =
        services
            .catalogsApi()
            .createCatalog(
                new CreateCatalogRequest(catalogObject),
                services.realmContext(),
                services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.CREATED.getStatusCode());
    }
  }

  private void createNamespace(TestServices services, String location) {
    Map<String, String> properties = new HashMap<>();
    properties.put("location", location);
    CreateNamespaceRequest createNamespaceRequest =
        CreateNamespaceRequest.builder()
            .withNamespace(Namespace.of(namespace))
            .setProperties(properties)
            .build();
    try (Response response =
        services
            .restApi()
            .createNamespace(
                catalog,
                createNamespaceRequest,
                IDEMPOTENCY_KEY,
                services.realmContext(),
                services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
    }
  }

  /**
   * A namespace whose parent is a nested namespace with no stored location is still validated
   * against the default location derived from that parent, both when the location of an existing
   * namespace is set and when a namespace is created with one.
   */
  @Test
  void testNestedNamespaceValidatedAgainstParentWithoutStoredLocation(@TempDir Path tmpDir) {
    TestServices services =
        TestServices.builder()
            .config(
                Map.of(
                    "ALLOW_INSECURE_STORAGE_TYPES",
                    "true",
                    "SUPPORTED_CATALOG_STORAGE_TYPES",
                    List.of("FILE")))
            .build();
    String catalogLocation = tmpDir.toAbsolutePath().toUri().toString();
    createCatalog(services, Map.of(), catalogLocation, List.of(catalogLocation));

    String sep = NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR;
    String child = namespace + sep + "child";
    String grandchild = child + sep + "grandchild";
    createNestedNamespace(services, namespace, null);
    createNestedNamespace(services, child, null);
    createNestedNamespace(services, grandchild, null);

    // The parent keeps no stored location once it is removed, so the grandchild's default location
    // has to be derived from the parent's name.
    removeNestedNamespaceProperties(services, child, "location");

    String grandchildLocation = loadNestedNamespaceProperties(services, grandchild).get("location");
    updateNestedNamespaceProperties(services, grandchild, Map.of("location", grandchildLocation));

    // The derived default is still what a requested location is compared against.
    assertThatThrownBy(() ->
            updateNestedNamespaceProperties(
                services, grandchild, Map.of("location", catalogLocation + "elsewhere")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("has a custom location");

    // Creating a namespace with an explicit location under the same parent is validated the same
    // way.
    String sibling = child + sep + "sibling";
    createNestedNamespace(services, sibling, grandchildLocation.replace("grandchild", "sibling"));

    assertThatThrownBy(() ->
            createNestedNamespace(services, child + sep + "other", catalogLocation + "elsewhere"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("has a custom location");
  }

  /**
   * Removing the stored location does not leave the namespace without one, it falls back to the
   * default location derived from the namespace name. The removal is rejected when that would move
   * the namespace and allowed when it already sits at that default. The check does not read
   * ALLOW_NAMESPACE_CUSTOM_LOCATION, which is enabled below only to store a custom location.
   */
  @Test
  void testNamespaceLocationRemoval(@TempDir Path tmpDir) {
    String catalogLocation = tmpDir.toAbsolutePath().toUri().toString();

    TestServices lenient = testServices(true);
    createCatalog(lenient, Map.of(), catalogLocation, List.of(catalogLocation));
    createNestedNamespace(lenient, namespace, null);
    String defaultLocation = loadNestedNamespaceProperties(lenient, namespace).get("location");
    updateNestedNamespaceProperties(
        lenient, namespace, Map.of("location", catalogLocation + "elsewhere"));
    String customLocation = loadNestedNamespaceProperties(lenient, namespace).get("location");

    assertThatThrownBy(() -> removeNestedNamespaceProperties(lenient, namespace, "location"))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("would move the namespace");
    assertThat(loadNestedNamespaceProperties(lenient, namespace))
        .containsEntry("location", customLocation);

    // Moving the namespace back has to be stated through a property update, which is where it is
    // validated, and the removal that was rejected is then allowed.
    updateNestedNamespaceProperties(lenient, namespace, Map.of("location", defaultLocation));
    removeNestedNamespaceProperties(lenient, namespace, "location");
    assertThat(loadNestedNamespaceProperties(lenient, namespace)).doesNotContainKey("location");

    // The same location spelled with a single-slash file scheme is not a move either.
    updateNestedNamespaceProperties(
        lenient, namespace, Map.of("location", defaultLocation.replace("file:///", "file:/")));
    removeNestedNamespaceProperties(lenient, namespace, "location");
    assertThat(loadNestedNamespaceProperties(lenient, namespace)).doesNotContainKey("location");

    TestServices strict = testServices(false);
    createCatalog(strict, Map.of(), catalogLocation, List.of(catalogLocation));
    createNestedNamespace(strict, namespace, null);
    String tableLocationBefore = createTableLocation(strict, namespace, "tbl1");

    removeNestedNamespaceProperties(strict, namespace, "location");

    assertThat(loadNestedNamespaceProperties(strict, namespace)).doesNotContainKey("location");
    assertThat(createTableLocation(strict, namespace, "tbl2"))
        .isEqualTo(tableLocationBefore.replace("tbl1", "tbl2"));

    // The property is gone now, so removing it again resolves the same location either way.
    removeNestedNamespaceProperties(strict, namespace, "location");
  }

  /**
   * A namespace below another namespace derives its default location from its parent rather than
   * from the catalog. Removing its stored location is rejected when that would move the namespace
   * and allowed when it already sits at that derived location.
   */
  @Test
  void testNestedNamespaceLocationRemoval(@TempDir Path tmpDir) {
    String catalogLocation = tmpDir.toAbsolutePath().toUri().toString();
    String child = namespace + NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR + "child";

    TestServices strict = testServices(false);
    createCatalog(strict, Map.of(), catalogLocation, List.of(catalogLocation));
    createNestedNamespace(strict, namespace, null);
    createNestedNamespace(strict, child, null);
    String tableLocationBefore = createTableLocation(strict, child, "tbl1");

    removeNestedNamespaceProperties(strict, child, "location");

    assertThat(loadNestedNamespaceProperties(strict, child)).doesNotContainKey("location");
    assertThat(createTableLocation(strict, child, "tbl2"))
        .isEqualTo(tableLocationBefore.replace("tbl1", "tbl2"));

    TestServices lenient = testServices(true);
    createCatalog(lenient, Map.of(), catalogLocation, List.of(catalogLocation));
    createNestedNamespace(lenient, namespace, null);
    createNestedNamespace(lenient, child, catalogLocation + "elsewhere");
    String customLocation = loadNestedNamespaceProperties(lenient, child).get("location");

    assertThatThrownBy(() -> removeNestedNamespaceProperties(lenient, child, "location"))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("would move the namespace");
    assertThat(loadNestedNamespaceProperties(lenient, child))
        .containsEntry("location", customLocation);
  }

  private TestServices testServices(boolean allowCustomNamespaceLocation) {
    Map<String, Object> config = new HashMap<>();
    config.put("ALLOW_INSECURE_STORAGE_TYPES", "true");
    config.put("SUPPORTED_CATALOG_STORAGE_TYPES", List.of("FILE"));
    if (allowCustomNamespaceLocation) {
      config.put("ALLOW_NAMESPACE_CUSTOM_LOCATION", "true");
    }
    return TestServices.builder().config(config).build();
  }

  private String createTableLocation(TestServices services, String nsPath, String tableName) {
    CreateTableRequest request =
        CreateTableRequest.builder().withName(tableName).withSchema(SCHEMA).build();
    try (Response response =
        services
            .restApi()
            .createTable(
                catalog,
                nsPath,
                request,
                null,
                IDEMPOTENCY_KEY,
                services.realmContext(),
                services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
      return response.readEntity(LoadTableResponse.class).tableMetadata().location();
    }
  }

  private void createNestedNamespace(TestServices services, String nsPath, String location) {
    CreateNamespaceRequest.Builder builder =
        CreateNamespaceRequest.builder()
            .withNamespace(
                NamespaceUtils.splitNamespace(nsPath, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR));
    if (location != null) {
      Map<String, String> namespaceProperties = new HashMap<>();
      namespaceProperties.put("location", location);
      builder.setProperties(namespaceProperties);
    }
    CreateNamespaceRequest request = builder.build();
    try (Response response =
        services
            .restApi()
            .createNamespace(
                catalog,
                request,
                IDEMPOTENCY_KEY,
                services.realmContext(),
                services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
    }
  }

  private Map<String, String> loadNestedNamespaceProperties(TestServices services, String nsPath) {
    try (Response response =
        services
            .restApi()
            .loadNamespaceMetadata(
                catalog, nsPath, services.realmContext(), services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
      return response.readEntity(GetNamespaceResponse.class).properties();
    }
  }

  private void removeNestedNamespaceProperties(
      TestServices services, String nsPath, String... removals) {
    UpdateNamespacePropertiesRequest.Builder request = UpdateNamespacePropertiesRequest.builder();
    for (String removal : removals) {
      request.remove(removal);
    }
    sendNamespaceUpdate(services, nsPath, request.build());
  }

  private void updateNestedNamespaceProperties(
      TestServices services, String nsPath, Map<String, String> updates) {
    UpdateNamespacePropertiesRequest.Builder request = UpdateNamespacePropertiesRequest.builder();
    updates.forEach(request::update);
    sendNamespaceUpdate(services, nsPath, request.build());
  }

  private void sendNamespaceUpdate(
      TestServices services, String nsPath, UpdateNamespacePropertiesRequest request) {
    try (Response response =
        services
            .restApi()
            .updateProperties(
                catalog,
                nsPath,
                request,
                IDEMPOTENCY_KEY,
                services.realmContext(),
                services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
    }
  }

  private void updateNamespaceProperties(TestServices services, Map<String, String> updates) {
    UpdateNamespacePropertiesRequest.Builder request = UpdateNamespacePropertiesRequest.builder();
    updates.forEach(request::update);
    try (Response response =
        services
            .restApi()
            .updateProperties(
                catalog,
                namespace,
                request.build(),
                IDEMPOTENCY_KEY,
                services.realmContext(),
                services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
    }
  }

  @Test
  void testNamespacePropertyUpdateValidatesLocationOnlyWhenItChanges(@TempDir Path tmpDir) {
    AtomicBoolean counting = new AtomicBoolean(false);
    AtomicInteger listEntitiesCalls = new AtomicInteger();

    TestServices services =
        getListCountingTestServices(
            Map.of(
                "ALLOW_INSECURE_STORAGE_TYPES",
                "true",
                "SUPPORTED_CATALOG_STORAGE_TYPES",
                List.of("FILE"),
                "ALLOW_NAMESPACE_CUSTOM_LOCATION",
                "true",
                OPTIMIZED_SIBLING_CHECK.key(),
                "false"),
            counting,
            listEntitiesCalls,
            EnumSet.allOf(PolarisEntityType.class));

    String catalogLocation = tmpDir.toAbsolutePath().toUri().toString();
    createCatalog(services, Map.of(), catalogLocation, List.of(catalogLocation));
    String namespaceLocation = String.format("%s/%s/%s", catalogLocation, catalog, namespace);
    createNamespace(services, namespaceLocation);

    counting.set(true);

    updateNamespaceProperties(services, Map.of("owner", "bob"));
    assertThat(listEntitiesCalls.get()).isZero();

    listEntitiesCalls.set(0);
    updateNamespaceProperties(services, Map.of("location", namespaceLocation + "_moved"));
    assertThat(listEntitiesCalls.get()).isPositive();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void testOptimizedSiblingCheckListsSiblingsOnlyForUnstructuredLocations(
      boolean unstructured, @TempDir Path tmpDir) {
    AtomicBoolean counting = new AtomicBoolean(false);
    AtomicInteger siblingTableListCalls = new AtomicInteger();
    TestServices services =
        getListCountingTestServices(
            Map.of(
                "ALLOW_INSECURE_STORAGE_TYPES",
                "true",
                "SUPPORTED_CATALOG_STORAGE_TYPES",
                List.of("FILE"),
                OPTIMIZED_SIBLING_CHECK.key(),
                "true"),
            counting,
            siblingTableListCalls,
            EnumSet.of(PolarisEntityType.TABLE_LIKE));
    String catalogLocation = tmpDir.toAbsolutePath().toUri().toString();
    createCatalog(
        services,
        Map.of(ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), String.valueOf(unstructured)),
        catalogLocation,
        List.of(catalogLocation));
    createRenameNamespaces(services);

    // The Generic Table scan lists child namespaces in both cases. Only the fallback lists
    // sibling table names to check their write paths.
    counting.set(true);
    createTable(services, "src", "t", null);
    if (unstructured) {
      assertThat(siblingTableListCalls.get()).isPositive();
    } else {
      assertThat(siblingTableListCalls.get()).isZero();
    }
  }

  @Test
  void testOptimizedSiblingCheckDoesNotSeeExistingViewMetadataPath(@TempDir Path tmpDir) {
    var services = getRenameTestServices(true);
    String catalogLocation = tmpDir.resolve("warehouse").toAbsolutePath().toUri().toString();
    createCatalog(
        services,
        Map.of(ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "true"),
        catalogLocation,
        List.of(catalogLocation));
    newHandler(services)
        .createNamespace(
            CreateNamespaceRequest.builder().withNamespace(Namespace.of(namespace)).build());
    String metadataPath = catalogLocation + "/" + catalog + "/" + namespace + "/shared";
    newHandler(services)
        .createView(
            Namespace.of(namespace),
            ImmutableCreateViewRequest.builder()
                .name("view")
                .schema(SCHEMA)
                .viewVersion(VIEW_VERSION)
                .properties(Map.of(USER_SPECIFIED_WRITE_METADATA_LOCATION_KEY, metadataPath))
                .build());

    updateCatalogProperties(
        services, Map.of(ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "false"));

    // The optimized index contains base locations, not write paths. With structured locations
    // enabled, Polaris does not list siblings and therefore does not see this existing path.
    createTable(services, namespace, "sibling", metadataPath);
    newHandler(services).tableExists(TableIdentifier.of(namespace, "sibling"));
  }

  /** Returns test services counting listEntities calls for the selected entity types. */
  private static TestServices getListCountingTestServices(
      Map<String, Object> config,
      AtomicBoolean counting,
      AtomicInteger listEntitiesCalls,
      EnumSet<PolarisEntityType> countedEntityTypes) {
    return TestServices.builder()
        .config(config)
        .metaStoreManagerDecorator(msm -> {
          PolarisMetaStoreManager spy = Mockito.spy(msm);
          Mockito.doAnswer(
                  invocation -> {
                    if (counting.get()) {
                      listEntitiesCalls.incrementAndGet();
                    }
                    return invocation.callRealMethod();
                  })
              .when(spy)
              .listEntities(
                  Mockito.any(),
                  Mockito.any(),
                  Mockito.argThat(countedEntityTypes::contains),
                  Mockito.any(),
                  Mockito.any());
          return spy;
        })
        .build();
  }

  private void updateCatalogAllowedLocations(
      TestServices services, List<String> newAllowedLocations) {
    // Fetch current catalog to get entity version for update.
    Catalog fetched;
    try (Response getResp =
        services
            .catalogsApi()
            .getCatalog(catalog, services.realmContext(), services.securityContext())) {
      assertThat(getResp.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
      fetched = getResp.readEntity(Catalog.class);
    }

    StorageConfigInfo newConfig =
        FileStorageConfigInfo.builder()
            .setStorageType(StorageConfigInfo.StorageTypeEnum.FILE)
            .setAllowedLocations(newAllowedLocations)
            .build();

    UpdateCatalogRequest updateRequest =
        UpdateCatalogRequest.builder()
            .setCurrentEntityVersion(fetched.getEntityVersion())
            .setStorageConfigInfo(newConfig)
            .setProperties(Map.of("default-base-location", newAllowedLocations.get(0)))
            .build();

    try (Response updateResp =
        services
            .catalogsApi()
            .updateCatalog(
                catalog, updateRequest, services.realmContext(), services.securityContext())) {
      assertThat(updateResp.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
    }
  }

  @Test
  void testNativeCredentialVendingRejectsStaleLocationsAfterAllowedLocationsShrink(
      @TempDir Path tmpDir) {
    var services = getTestServices();

    var baseDir = tmpDir.resolve(catalog).toAbsolutePath().toUri().toString();
    var allowedWhenCreated = baseDir + "/original-data";
    var disallowedAfterShrink = baseDir + "/other-data";

    // Catalog initially allows the original location
    createCatalog(services, Map.of(), allowedWhenCreated, List.of(allowedWhenCreated));
    createNamespace(services, allowedWhenCreated + "/" + namespace);

    String tableName = getTableName();
    TableIdentifier tableId = TableIdentifier.of(Namespace.of(namespace), tableName);

    var createReq =
        CreateTableRequest.builder()
            .withName(tableName)
            .withSchema(SCHEMA)
            .withLocation(allowedWhenCreated + "/" + namespace + "/" + tableName)
            .build();

    // Create succeeds under current allowed
    try (Response createResp =
        services
            .restApi()
            .createTable(
                catalog,
                namespace,
                createReq,
                List.of("vended-credentials"),
                IDEMPOTENCY_KEY,
                services.realmContext(),
                services.securityContext())) {
      assertThat(createResp.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
    }

    // Now shrink: update catalog to only allow a completely different location
    updateCatalogAllowedLocations(services, List.of(disallowedAfterShrink));

    // Credential vending for the existing table (which has stale location in its entity)
    // must now be rejected.
    IcebergCatalogHandler handler =
        services.catalogAdapter().newHandler(services.securityContext(), catalog);

    assertThatThrownBy(() -> handler.loadCredentials(tableId, Optional.empty()))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("outside the catalog's current allowed locations");
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testRenameTableRejectsNamespaceNotContainingItsLocation(
      boolean optimizedSiblingCheck, @TempDir Path tmpDir) {
    var services = getRenameTestServices(optimizedSiblingCheck);
    var catalogLocation = tmpDir.resolve("warehouse").toAbsolutePath().toUri().toString();
    createCatalog(services, Map.of(), catalogLocation, List.of(catalogLocation));
    createRenameNamespaces(services);
    createTable(services, "src", "t", null);

    TableIdentifier source = TableIdentifier.of("src", "t");
    assertThatThrownBy(() -> renameTable(services, source, TableIdentifier.of("dst", "t")))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("Invalid locations");
    newHandler(services).tableExists(source);

    // Renaming within the namespace keeps the table inside the namespace location.
    TableIdentifier renamed = TableIdentifier.of("src", "t2");
    renameTable(services, source, renamed);
    newHandler(services).tableExists(renamed);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testRenameTableToOtherNamespaceWithUnstructuredLocations(
      boolean optimizedSiblingCheck, @TempDir Path tmpDir) {
    var services = getRenameTestServices(optimizedSiblingCheck);
    var catalogLocation = tmpDir.resolve("warehouse").toAbsolutePath().toUri().toString();
    createCatalog(
        services,
        Map.of(ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "true"),
        catalogLocation,
        List.of(catalogLocation));
    createRenameNamespaces(services);
    createTable(services, "src", "t", null);

    TableIdentifier renamed = TableIdentifier.of("dst", "t");
    renameTable(services, TableIdentifier.of("src", "t"), renamed);
    newHandler(services).tableExists(renamed);
  }

  @ParameterizedTest
  @CsvSource({
    "true,t,true",
    "false,t,true",
    "true,child,true",
    "false,child,true",
    "true,t,false",
    "false,t,false",
    "true,child,false",
    "false,child,false"
  })
  void testRenameTableIntoAncestorNamespaceRequiresLocationOverlap(
      boolean allowOverlap,
      String destinationName,
      boolean optimizedSiblingCheck,
      @TempDir Path tmpDir) {
    var services = getRenameTestServices(optimizedSiblingCheck);
    var catalogLocation = tmpDir.resolve("warehouse").toAbsolutePath().toUri().toString();
    createCatalog(
        services,
        allowOverlap ? Map.of(ALLOW_TABLE_LOCATION_OVERLAP.catalogConfig(), "true") : Map.of(),
        catalogLocation,
        List.of(catalogLocation));
    Namespace parent = Namespace.of("parent");
    Namespace child = Namespace.of("parent", "child");
    Namespace sibling = Namespace.of("sibling");
    for (Namespace ns : List.of(parent, child, sibling)) {
      newHandler(services)
          .createNamespace(CreateNamespaceRequest.builder().withNamespace(ns).build());
    }
    newHandler(services)
        .createTableDirect(
            child,
            CreateTableRequest.builder().withName("t").withSchema(SCHEMA).build(),
            EnumSet.noneOf(AccessDelegationMode.class),
            Optional.empty());
    TableIdentifier source = TableIdentifier.of(child, "t");

    // The table's location is not under the sibling namespace, whether overlaps are allowed or not.
    assertThatThrownBy(() -> renameTable(services, source, TableIdentifier.of(sibling, "t")))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("Invalid locations");

    // The parent namespace contains the table's location, but so does the child namespace, which
    // becomes the table's sibling. This holds even if the destination name equals the child
    // namespace's name: tables and namespaces are distinct entities.
    TableIdentifier renamed = TableIdentifier.of(parent, destinationName);
    if (allowOverlap) {
      renameTable(services, source, renamed);
      newHandler(services).tableExists(renamed);
    } else {
      assertThatThrownBy(() -> renameTable(services, source, renamed))
          .isInstanceOf(ForbiddenException.class)
          .hasMessageContaining("conflicts with existing table or namespace");
      newHandler(services).tableExists(source);
    }
  }

  @Test
  void testRenameTableRejectsLocationOverlappingNewSiblings(@TempDir Path tmpDir) {
    // Create two tables in different namespaces, but with overlapping locations, then attempt to
    // rename one into the other's namespace.
    // This test scenario is not possible with the optimized sibling check: table locations are
    // checked globally per catalog, so the creation of the second table would have been rejected,
    // even with ALLOW_UNSTRUCTURED_TABLE_LOCATION enabled.
    var services = getRenameTestServices(false);
    var catalogLocation = tmpDir.resolve("warehouse").toAbsolutePath().toUri().toString();
    createCatalog(
        services,
        Map.of(ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "true"),
        catalogLocation,
        List.of(catalogLocation));
    createRenameNamespaces(services);
    String sharedLocation = catalogLocation + "/shared";
    createTable(services, "dst", "a", sharedLocation);
    createTable(services, "src", "b", sharedLocation + "/b");

    assertThatThrownBy(() ->
            renameTable(services, TableIdentifier.of("src", "b"), TableIdentifier.of("dst", "b")))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("conflicts with existing table or namespace");
  }

  @Test
  void testRenameViewRejectsNamespaceNotContainingItsLocation(@TempDir Path tmpDir) {
    var services = getRenameTestServices(false);
    var catalogLocation = tmpDir.resolve("warehouse").toAbsolutePath().toUri().toString();
    createCatalog(services, Map.of(), catalogLocation, List.of(catalogLocation));
    createRenameNamespaces(services);
    createView(services, "src", "v");

    TableIdentifier source = TableIdentifier.of("src", "v");
    assertThatThrownBy(() -> renameView(services, source, TableIdentifier.of("dst", "v")))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("Invalid locations");
    newHandler(services).viewExists(source);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testRenameViewToOtherNamespaceWithUnstructuredLocations(
      boolean optimizedSiblingCheck, @TempDir Path tmpDir) {
    var services = getRenameTestServices(optimizedSiblingCheck);
    var catalogLocation = tmpDir.resolve("warehouse").toAbsolutePath().toUri().toString();
    createCatalog(
        services,
        Map.of(ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "true"),
        catalogLocation,
        List.of(catalogLocation));
    createRenameNamespaces(services);
    createView(services, "src", "v");

    TableIdentifier renamed = TableIdentifier.of("dst", "v");
    renameView(services, TableIdentifier.of("src", "v"), renamed);
    newHandler(services).viewExists(renamed);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testRepeatedRenamesWithUnstructuredLocations(
      boolean optimizedSiblingCheck, @TempDir Path tmpDir) {
    var services = getRenameTestServices(optimizedSiblingCheck);
    var catalogLocation = tmpDir.resolve("warehouse").toAbsolutePath().toUri().toString();
    createCatalog(
        services,
        Map.of(ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "true"),
        catalogLocation,
        List.of(catalogLocation));
    createRenameNamespaces(services);
    assertThat(createNamespaceStatus(services, "third", null))
        .isEqualTo(Response.Status.OK.getStatusCode());
    createTable(services, "src", "t", null);

    // The table's data stays under the "src" namespace, whichever namespace it is renamed into.
    TableIdentifier inDst = TableIdentifier.of("dst", "t");
    renameTable(services, TableIdentifier.of("src", "t"), inDst);
    newHandler(services).tableExists(inDst);

    TableIdentifier inThird = TableIdentifier.of("third", "t");
    renameTable(services, inDst, inThird);
    newHandler(services).tableExists(inThird);

    TableIdentifier backInSrc = TableIdentifier.of("src", "t");
    renameTable(services, inThird, backInSrc);
    newHandler(services).tableExists(backInSrc);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testRenameTableIntoAncestorNamespaceWithCustomLocationRejectsOverlappingSibling(
      boolean optimizedSiblingCheck, @TempDir Path tmpDir) {
    var catalogLocation = tmpDir.resolve("warehouse").toAbsolutePath().toUri().toString();
    var services = createCustomNamespaceLocationServices(optimizedSiblingCheck, catalogLocation);
    Namespace parent = Namespace.of("parent");
    Namespace child = Namespace.of("parent", "child");
    createNamespaceAt(services, parent, null);
    // The child namespace is located outside its parent's location.
    createNamespaceAt(services, child, catalogLocation + "/elsewhere/child");
    // The table's location is under the child namespace: .../elsewhere/child/t.
    newHandler(services)
        .createTableDirect(
            child,
            CreateTableRequest.builder().withName("t").withSchema(SCHEMA).build(),
            EnumSet.noneOf(AccessDelegationMode.class),
            Optional.empty());
    TableIdentifier source = TableIdentifier.of(child, "t");

    // Move the table under namespace parent. Namespace child becomes the table's sibling.
    // The overlap check should detect that the table location (.../elsewhere/child/t)
    // now conflicts with namespace child's location (.../elsewhere/child).
    assertThatThrownBy(() -> renameTable(services, source, TableIdentifier.of(parent, "t")))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("conflicts with existing table or namespace");
    newHandler(services).tableExists(source);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testRenameViewIntoAncestorNamespaceWithCustomLocationRejectsOverlappingSibling(
      boolean optimizedSiblingCheck, @TempDir Path tmpDir) {
    var catalogLocation = tmpDir.resolve("warehouse").toAbsolutePath().toUri().toString();
    var services = createCustomNamespaceLocationServices(optimizedSiblingCheck, catalogLocation);
    Namespace parent = Namespace.of("parent");
    Namespace child = Namespace.of("parent", "child");
    createNamespaceAt(services, parent, null);
    createNamespaceAt(services, child, catalogLocation + "/elsewhere/child");
    newHandler(services)
        .createView(
            child,
            ImmutableCreateViewRequest.builder()
                .name("v")
                .schema(SCHEMA)
                .viewVersion(VIEW_VERSION)
                .build());
    TableIdentifier source = TableIdentifier.of(child, "v");

    assertThatThrownBy(() -> renameView(services, source, TableIdentifier.of(parent, "v")))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("conflicts with existing table or namespace");
    newHandler(services).viewExists(source);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testRenameTableIntoGrandparentNamespaceWithCustomLocationRejectsOverlappingSibling(
      boolean optimizedSiblingCheck, @TempDir Path tmpDir) {
    var catalogLocation = tmpDir.resolve("warehouse").toAbsolutePath().toUri().toString();
    var services = createCustomNamespaceLocationServices(optimizedSiblingCheck, catalogLocation);
    Namespace a = Namespace.of("a");
    Namespace b = Namespace.of("a", "b");
    Namespace c = Namespace.of("a", "b", "c");
    createNamespaceAt(services, a, null);
    // Namespace b is located outside of a. The default location of c is below b's.
    createNamespaceAt(services, b, catalogLocation + "/elsewhere/b");
    createNamespaceAt(services, c, null);
    newHandler(services)
        .createTableDirect(
            c,
            CreateTableRequest.builder().withName("t").withSchema(SCHEMA).build(),
            EnumSet.noneOf(AccessDelegationMode.class),
            Optional.empty());
    TableIdentifier source = TableIdentifier.of(c, "t");

    // Namespace b is not the table's immediate parent, but it becomes the table's sibling and its
    // location contains the table's location.
    assertThatThrownBy(() -> renameTable(services, source, TableIdentifier.of(a, "t")))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("conflicts with existing table or namespace");
    newHandler(services).tableExists(source);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testRenameTableWithUnstructuredLocationIntoAncestorNamespaceWithCustomLocation(
      boolean optimizedSiblingCheck, @TempDir Path tmpDir) {
    var catalogLocation = tmpDir.resolve("warehouse").toAbsolutePath().toUri().toString();
    var services = createCustomNamespaceLocationServices(optimizedSiblingCheck, catalogLocation);
    Namespace parent = Namespace.of("parent");
    Namespace child = Namespace.of("parent", "child");
    createNamespaceAt(services, parent, null);
    createNamespaceAt(services, child, catalogLocation + "/elsewhere/child");
    // The table's location is outside the child namespace, so it does not overlap with it.
    newHandler(services)
        .createTableDirect(
            child,
            CreateTableRequest.builder()
                .withName("t")
                .withSchema(SCHEMA)
                .withLocation(catalogLocation + "/unstructured/t")
                .build(),
            EnumSet.noneOf(AccessDelegationMode.class),
            Optional.empty());

    TableIdentifier renamed = TableIdentifier.of(parent, "t");
    renameTable(services, TableIdentifier.of(child, "t"), renamed);
    newHandler(services).tableExists(renamed);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testRenameViewIntoAncestorNamespaceRejectsOverlappingSibling(
      boolean optimizedSiblingCheck, @TempDir Path tmpDir) {
    var services = getRenameTestServices(optimizedSiblingCheck);
    var catalogLocation = tmpDir.resolve("warehouse").toAbsolutePath().toUri().toString();
    createCatalog(services, Map.of(), catalogLocation, List.of(catalogLocation));
    Namespace parent = Namespace.of("parent");
    Namespace child = Namespace.of("parent", "child");
    for (Namespace ns : List.of(parent, child)) {
      newHandler(services)
          .createNamespace(CreateNamespaceRequest.builder().withNamespace(ns).build());
    }
    newHandler(services)
        .createView(
            child,
            ImmutableCreateViewRequest.builder()
                .name("v")
                .schema(SCHEMA)
                .viewVersion(VIEW_VERSION)
                .build());
    TableIdentifier source = TableIdentifier.of(child, "v");

    // The view's location is under the parent namespace, but also under the child namespace, which
    // becomes the view's sibling.
    assertThatThrownBy(() -> renameView(services, source, TableIdentifier.of(parent, "v")))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("conflicts with existing table or namespace");
    newHandler(services).viewExists(source);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testRenameViewRejectsCustomMetadataPathOverlappingDestinationSibling(
      boolean optimizedSiblingCheck, @TempDir Path tmpDir) {
    var services = getRenameTestServices(optimizedSiblingCheck);
    var catalogLocation = tmpDir.resolve("warehouse").toAbsolutePath().toUri().toString();
    createCatalog(
        services,
        Map.of(ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "true"),
        catalogLocation,
        List.of(catalogLocation));
    newHandler(services)
        .createNamespace(
            CreateNamespaceRequest.builder().withNamespace(Namespace.of("src")).build());
    String metadataPath = catalogLocation + "/" + catalog + "/dst/shared";
    newHandler(services)
        .createView(
            Namespace.of("src"),
            ImmutableCreateViewRequest.builder()
                .name("v")
                .schema(SCHEMA)
                .viewVersion(VIEW_VERSION)
                .properties(Map.of(USER_SPECIFIED_WRITE_METADATA_LOCATION_KEY, metadataPath))
                .build());
    newHandler(services)
        .createNamespace(
            CreateNamespaceRequest.builder().withNamespace(Namespace.of("dst")).build());
    createTable(services, "dst", "sibling", metadataPath + "/child");
    TableIdentifier source = TableIdentifier.of("src", "v");
    assertThatThrownBy(() -> renameView(services, source, TableIdentifier.of("dst", "v")))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("conflicts with existing table or namespace");
    newHandler(services).viewExists(source);
  }

  @Test
  void testCredentialVendingRejectsTableOutsideItsNamespace(@TempDir Path tmpDir) {
    var services = getRenameTestServices(false);
    var catalogLocation = tmpDir.resolve("warehouse").toAbsolutePath().toUri().toString();
    createCatalog(
        services,
        Map.of(ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "true"),
        catalogLocation,
        List.of(catalogLocation));
    createRenameNamespaces(services);
    createTable(services, "src", "t", null);

    // While unstructured locations are allowed, the renamed table keeps its location in "src".
    TableIdentifier renamed = TableIdentifier.of("dst", "t");
    renameTable(services, TableIdentifier.of("src", "t"), renamed);
    newHandler(services).loadCredentials(renamed, Optional.empty());

    // Once they are disallowed, the table must not get credentials outside its namespace.
    // The table becomes unusable.
    updateCatalogProperties(
        services, Map.of(ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "false"));
    assertThatThrownBy(() -> newHandler(services).loadCredentials(renamed, Optional.empty()))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("Invalid locations");
    assertThatThrownBy(() ->
            newHandler(services)
                .loadTable(
                    renamed,
                    "all",
                    null,
                    EnumSet.of(AccessDelegationMode.VENDED_CREDENTIALS),
                    Optional.empty()))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("Invalid locations");
  }

  @Test
  void testUpdateTableRejectsWriteDataPathOutsideTableLocation(@TempDir Path tmpDir) {
    var services = getRenameTestServices(false);
    var catalogLocation = tmpDir.resolve("warehouse").toAbsolutePath().toUri().toString();
    createCatalog(services, Map.of(), catalogLocation, List.of(catalogLocation));
    createRenameNamespaces(services);
    createTable(services, "src", "t", null);

    // Inside the namespace, but outside the table's own location.
    TableIdentifier tableId = TableIdentifier.of("src", "t");
    String writeDataPath = catalogLocation + "/" + catalog + "/src/elsewhere";
    UpdateTableRequest updateRequest =
        UpdateTableRequest.create(
            tableId,
            List.of(),
            List.of(new MetadataUpdate.SetProperties(Map.of("write.data.path", writeDataPath))));
    assertThatThrownBy(() -> newHandler(services).updateTable(tableId, updateRequest))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("Invalid locations");
  }

  @ParameterizedTest
  @ValueSource(
      strings = {TableProperties.WRITE_DATA_LOCATION, TableProperties.WRITE_METADATA_LOCATION})
  void testCreateTableRejectsWritePathOutsideTableLocation(
      String writePathProperty, @TempDir Path tmpDir) {
    var services = getRenameTestServices(false);
    var catalogLocation = tmpDir.resolve("warehouse").toAbsolutePath().toUri().toString();
    createCatalog(services, Map.of(), catalogLocation, List.of(catalogLocation));
    createRenameNamespaces(services);

    // Inside the namespace, but outside the table's own location.
    String namespaceLocation = catalogLocation + "/" + catalog + "/src";
    CreateTableRequest request =
        CreateTableRequest.builder()
            .withName("t")
            .withSchema(SCHEMA)
            .setProperty(writePathProperty, namespaceLocation + "/elsewhere")
            .build();
    assertThatThrownBy(() ->
            newHandler(services)
                .createTableDirect(
                    Namespace.of("src"),
                    request,
                    EnumSet.of(AccessDelegationMode.VENDED_CREDENTIALS),
                    Optional.empty()))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("Invalid locations");
    assertThatThrownBy(() ->
            newHandler(services)
                .createTableStaged(
                    Namespace.of("src"),
                    request,
                    EnumSet.of(AccessDelegationMode.VENDED_CREDENTIALS),
                    Optional.empty()))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("Invalid locations");
    assertThatThrownBy(() ->
            newHandler(services)
                .loadTable(
                    TableIdentifier.of("src", "t"),
                    "all",
                    null,
                    EnumSet.noneOf(AccessDelegationMode.class),
                    Optional.empty()))
        .isInstanceOf(NoSuchTableException.class);

    // Under the table's own location.
    CreateTableRequest nested =
        CreateTableRequest.builder()
            .withName("t")
            .withSchema(SCHEMA)
            .setProperty(writePathProperty, namespaceLocation + "/t/elsewhere")
            .build();
    newHandler(services)
        .createTableDirect(
            Namespace.of("src"),
            nested,
            EnumSet.of(AccessDelegationMode.VENDED_CREDENTIALS),
            Optional.empty());
  }

  @Test
  void testRegisterTableRejectsWriteDataPathOutsideTableLocation(@TempDir Path tmpDir)
      throws IOException {
    var services = getRenameTestServices(false);
    var catalogLocation = tmpDir.resolve("warehouse").toAbsolutePath().toUri().toString();
    createCatalog(services, Map.of(), catalogLocation, List.of(catalogLocation));
    createRenameNamespaces(services);

    var tableDir = tmpDir.resolve("warehouse").resolve(catalog).resolve("src").resolve("t");
    var metadataPath = tableDir.resolve("metadata").resolve("00000.metadata.json");
    Files.createDirectories(metadataPath.getParent());
    // Inside the namespace, but outside the table's own location.
    String writeDataPath = catalogLocation + "/" + catalog + "/src/elsewhere";
    var metadata =
        TableMetadata.newTableMetadata(
            SCHEMA,
            PartitionSpec.unpartitioned(),
            SortOrder.unsorted(),
            tableDir.toAbsolutePath().toUri().toString(),
            Map.of(TableProperties.WRITE_DATA_LOCATION, writeDataPath));
    Files.writeString(metadataPath, TableMetadataParser.toJson(metadata), StandardCharsets.UTF_8);

    var registerRequest =
        ImmutableRegisterTableRequest.builder()
            .name("t")
            .metadataLocation(metadataPath.toAbsolutePath().toUri().toString())
            .build();
    assertThatThrownBy(() ->
            newHandler(services)
                .registerTable(
                    Namespace.of("src"),
                    registerRequest,
                    EnumSet.noneOf(AccessDelegationMode.class),
                    Optional.empty()))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("Invalid locations");
  }

  @Test
  void testCreateTableAllowsWriteDataPathOutsideTableLocationWhenUnstructured(
      @TempDir Path tmpDir) {
    var services = getRenameTestServices(false);
    var catalogLocation = tmpDir.resolve("warehouse").toAbsolutePath().toUri().toString();
    createCatalog(
        services,
        Map.of(ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "true"),
        catalogLocation,
        List.of(catalogLocation));
    createRenameNamespaces(services);

    CreateTableRequest request =
        CreateTableRequest.builder()
            .withName("t")
            .withSchema(SCHEMA)
            .setProperty(
                TableProperties.WRITE_DATA_LOCATION,
                catalogLocation + "/" + catalog + "/src/elsewhere")
            .build();
    newHandler(services)
        .createTableDirect(
            Namespace.of("src"),
            request,
            EnumSet.of(AccessDelegationMode.VENDED_CREDENTIALS),
            Optional.empty());
    newHandler(services).loadCredentials(TableIdentifier.of("src", "t"), Optional.empty());
  }

  private void updateCatalogProperties(TestServices services, Map<String, String> updates) {
    Catalog fetched;
    try (Response getResp =
        services
            .catalogsApi()
            .getCatalog(catalog, services.realmContext(), services.securityContext())) {
      assertThat(getResp.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
      fetched = getResp.readEntity(Catalog.class);
    }

    Map<String, String> properties = new HashMap<>(fetched.getProperties().toMap());
    properties.putAll(updates);
    UpdateCatalogRequest updateRequest =
        UpdateCatalogRequest.builder()
            .setCurrentEntityVersion(fetched.getEntityVersion())
            .setProperties(properties)
            .build();
    try (Response updateResp =
        services
            .catalogsApi()
            .updateCatalog(
                catalog, updateRequest, services.realmContext(), services.securityContext())) {
      assertThat(updateResp.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
    }
  }

  private static TestServices getRenameTestServices(boolean optimizedSiblingCheck) {
    return TestServices.builder()
        .config(
            Map.of(
                "ALLOW_INSECURE_STORAGE_TYPES",
                "true",
                "SUPPORTED_CATALOG_STORAGE_TYPES",
                List.of("FILE"),
                OPTIMIZED_SIBLING_CHECK.key(),
                String.valueOf(optimizedSiblingCheck)))
        .build();
  }

  /**
   * Creates services and a catalog allowing namespaces with custom locations, and tables outside
   * their namespace's location.
   */
  private TestServices createCustomNamespaceLocationServices(
      boolean optimizedSiblingCheck, String catalogLocation) {
    var services =
        TestServices.builder()
            .config(
                Map.of(
                    "ALLOW_INSECURE_STORAGE_TYPES",
                    "true",
                    "SUPPORTED_CATALOG_STORAGE_TYPES",
                    List.of("FILE"),
                    "ALLOW_NAMESPACE_CUSTOM_LOCATION",
                    "true",
                    OPTIMIZED_SIBLING_CHECK.key(),
                    String.valueOf(optimizedSiblingCheck)))
            .build();
    createCatalog(
        services,
        Map.of(ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "true"),
        catalogLocation,
        List.of(catalogLocation));
    return services;
  }

  private void createNamespaceAt(TestServices services, Namespace namespace, String location) {
    Map<String, String> properties = new HashMap<>();
    if (location != null) {
      properties.put("location", location);
    }
    newHandler(services)
        .createNamespace(
            CreateNamespaceRequest.builder()
                .withNamespace(namespace)
                .setProperties(properties)
                .build());
  }

  private void createRenameNamespaces(TestServices services) {
    assertThat(createNamespaceStatus(services, "src", null))
        .isEqualTo(Response.Status.OK.getStatusCode());
    assertThat(createNamespaceStatus(services, "dst", null))
        .isEqualTo(Response.Status.OK.getStatusCode());
  }

  private void createTable(
      TestServices services, String namespaceName, String tableName, String location) {
    CreateTableRequest.Builder request =
        CreateTableRequest.builder().withName(tableName).withSchema(SCHEMA);
    if (location != null) {
      request.withLocation(location);
    }
    try (Response response =
        services
            .restApi()
            .createTable(
                catalog,
                namespaceName,
                request.build(),
                null,
                IDEMPOTENCY_KEY,
                services.realmContext(),
                services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
    }
  }

  private void createView(TestServices services, String namespaceName, String viewName) {
    CreateViewRequest request =
        ImmutableCreateViewRequest.builder()
            .name(viewName)
            .schema(SCHEMA)
            .viewVersion(VIEW_VERSION)
            .build();
    try (Response response =
        services
            .restApi()
            .createView(
                catalog,
                namespaceName,
                request,
                services.realmContext(),
                services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
    }
  }

  private void renameView(TestServices services, TableIdentifier from, TableIdentifier to) {
    newHandler(services)
        .renameView(RenameTableRequest.builder().withSource(from).withDestination(to).build());
  }

  private void renameTable(TestServices services, TableIdentifier from, TableIdentifier to) {
    newHandler(services)
        .renameTable(RenameTableRequest.builder().withSource(from).withDestination(to).build());
  }

  private IcebergCatalogHandler newHandler(TestServices services) {
    return services.catalogAdapter().newHandler(services.securityContext(), catalog);
  }

  @SuppressWarnings({"deprecation", "RedundantSuppression"})
  private record TestSnapshot(
      long sequenceNumber,
      long snapshotId,
      Long parentId,
      long timestampMillis,
      String manifestListLocation)
      implements Snapshot {

    @Override
    public List<ManifestFile> allManifests(FileIO io) {
      return List.of();
    }

    @Override
    public List<ManifestFile> dataManifests(FileIO io) {
      return List.of();
    }

    @Override
    public List<ManifestFile> deleteManifests(FileIO io) {
      return List.of();
    }

    @Override
    public String operation() {
      return "append";
    }

    @Override
    public Map<String, String> summary() {
      return Map.of("operation", operation());
    }

    @Override
    public Iterable<DataFile> addedDataFiles(FileIO io) {
      return List.of();
    }

    @Override
    public Iterable<DataFile> removedDataFiles(FileIO io) {
      return List.of();
    }
  }
}
