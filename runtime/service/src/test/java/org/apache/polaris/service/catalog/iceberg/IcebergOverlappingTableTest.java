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

import static org.apache.polaris.core.config.FeatureConfiguration.ALLOW_TABLE_LOCATION_OVERLAP;
import static org.apache.polaris.core.config.FeatureConfiguration.ALLOW_UNSTRUCTURED_TABLE_LOCATION;
import static org.apache.polaris.core.config.FeatureConfiguration.DEFAULT_LOCATION_OBJECT_STORAGE_PREFIX_ENABLED;
import static org.apache.polaris.core.config.FeatureConfiguration.OPTIMIZED_SIBLING_CHECK;
import static org.apache.polaris.core.config.FeatureConfiguration.VALIDATE_VIEW_LOCATION_OVERLAP;
import static org.apache.polaris.service.admin.PolarisAuthzTestBase.SCHEMA;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import jakarta.ws.rs.core.Response;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.rest.requests.CreateNamespaceRequest;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.ImmutableRegisterTableRequest;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.polaris.core.admin.model.Catalog;
import org.apache.polaris.core.admin.model.CatalogProperties;
import org.apache.polaris.core.admin.model.CreateCatalogRequest;
import org.apache.polaris.core.admin.model.FileStorageConfigInfo;
import org.apache.polaris.core.admin.model.StorageConfigInfo;
import org.apache.polaris.service.TestServices;
import org.apache.polaris.service.catalog.AccessDelegationMode;
import org.apache.polaris.service.catalog.common.LocationUtils;
import org.apache.polaris.service.types.CreateGenericTableRequest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

public class IcebergOverlappingTableTest {

  private static final String namespace = "ns";
  private static final String catalog = "test-catalog";

  // UUID v7
  private static final UUID IDEMPOTENCY_KEY = new UUID(116617318654508422L, -7820829973016961092L);

  private String getTableName() {
    return "table_" + UUID.randomUUID();
  }

  /** Attempt to create a table at a given location, and return the response code */
  private int createTable(TestServices services, String location) {
    CreateTableRequest createTableRequest =
        CreateTableRequest.builder()
            .withName(getTableName())
            .withLocation(location)
            .withSchema(SCHEMA)
            .build();
    try (Response response =
        services
            .restApi()
            .createTable(
                catalog,
                namespace,
                createTableRequest,
                null,
                IDEMPOTENCY_KEY,
                services.realmContext(),
                services.securityContext())) {
      return response.getStatus();
    } catch (ForbiddenException e) {
      return Response.Status.FORBIDDEN.getStatusCode();
    }
  }

  private int createGenericTable(TestServices services, String location) {
    CreateGenericTableRequest createTableRequest =
        CreateGenericTableRequest.builder()
            .setName(getTableName())
            .setBaseLocation(location)
            .build();
    try (Response response =
        services
            .genericTableApi()
            .createGenericTable(
                catalog,
                namespace,
                createTableRequest,
                null,
                services.realmContext(),
                services.securityContext())) {
      return response.getStatus();
    } catch (ForbiddenException e) {
      return Response.Status.FORBIDDEN.getStatusCode();
    }
  }

  /** Attempt to stage-create a table at a given location, and return the response code. */
  private int createTableStaged(TestServices services, String location) {
    CreateTableRequest createTableRequest =
        CreateTableRequest.builder()
            .withName(getTableName())
            .withLocation(location)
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
      return response.getStatus();
    } catch (ForbiddenException e) {
      return Response.Status.FORBIDDEN.getStatusCode();
    }
  }

  /**
   * Attempt to create a table without a location, and return the location it gets created at If the
   * creation fails, this should return null
   */
  private String createTableWithName(TestServices services, String name) {
    CreateTableRequest createTableRequest =
        CreateTableRequest.builder().withName(name).withSchema(SCHEMA).build();
    try (Response response =
        services
            .restApi()
            .createTable(
                catalog,
                namespace,
                createTableRequest,
                null,
                IDEMPOTENCY_KEY,
                services.realmContext(),
                services.securityContext())) {
      if (response.getStatus() != Response.Status.OK.getStatusCode()) {
        return null;
      } else {
        return response.readEntity(LoadTableResponse.class).tableMetadata().location();
      }
    } catch (ForbiddenException e) {
      return null;
    }
  }

  private void createCatalogAndNamespace(
      TestServices services, Map<String, String> catalogConfig, String catalogLocation) {
    CatalogProperties.Builder propertiesBuilder =
        CatalogProperties.builder()
            .setDefaultBaseLocation(String.format("%s/%s", catalogLocation, catalog))
            .putAll(catalogConfig);

    StorageConfigInfo config =
        FileStorageConfigInfo.builder()
            .setStorageType(StorageConfigInfo.StorageTypeEnum.FILE)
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

    CreateNamespaceRequest createNamespaceRequest =
        CreateNamespaceRequest.builder().withNamespace(Namespace.of(namespace)).build();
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

  static Stream<Arguments> testTableLocationRestrictions() {
    Map<String, Object> laxServices =
        Map.of(
            "ALLOW_UNSTRUCTURED_TABLE_LOCATION",
            "true",
            "ALLOW_TABLE_LOCATION_OVERLAP",
            "true",
            "ALLOW_INSECURE_STORAGE_TYPES",
            "true",
            "SUPPORTED_CATALOG_STORAGE_TYPES",
            List.of("FILE", "S3"));
    Map<String, Object> strictServices =
        Map.of(
            "ALLOW_UNSTRUCTURED_TABLE_LOCATION",
            "false",
            "ALLOW_TABLE_LOCATION_OVERLAP",
            "false",
            "ALLOW_INSECURE_STORAGE_TYPES",
            "true",
            "SUPPORTED_CATALOG_STORAGE_TYPES",
            List.of("FILE", "S3"));
    // Disabling view overlap validation must not disable table overlap validation
    Map<String, Object> strictServicesWithoutViewOverlapValidation = new HashMap<>(strictServices);
    strictServicesWithoutViewOverlapValidation.put(VALIDATE_VIEW_LOCATION_OVERLAP.key(), "false");
    Map<String, Object> laxCatalog =
        Map.of(
            ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(),
            "true",
            ALLOW_TABLE_LOCATION_OVERLAP.catalogConfig(),
            "true");
    Map<String, Object> strictCatalog =
        Map.of(
            ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(),
            "false",
            ALLOW_TABLE_LOCATION_OVERLAP.catalogConfig(),
            "false");
    return Stream.of(
        Arguments.of(strictServices, Map.of(), Response.Status.FORBIDDEN.getStatusCode()),
        Arguments.of(strictServices, strictCatalog, Response.Status.FORBIDDEN.getStatusCode()),
        Arguments.of(strictServices, laxCatalog, Response.Status.OK.getStatusCode()),
        Arguments.of(
            strictServicesWithoutViewOverlapValidation,
            Map.of(),
            Response.Status.FORBIDDEN.getStatusCode()),
        Arguments.of(laxServices, Map.of(), Response.Status.OK.getStatusCode()),
        Arguments.of(laxServices, strictCatalog, Response.Status.FORBIDDEN.getStatusCode()),
        Arguments.of(laxServices, laxCatalog, Response.Status.OK.getStatusCode()));
  }

  @ParameterizedTest
  @MethodSource
  @DisplayName("Test restrictions on table locations")
  void testTableLocationRestrictions(
      Map<String, Object> serverConfig,
      Map<String, String> catalogConfig,
      int expectedStatusForOverlaps,
      @TempDir Path tempDir) {
    TestServices services = TestServices.builder().config(serverConfig).build();

    String baseLocation = tempDir.toAbsolutePath().toUri().toString();
    if (baseLocation.endsWith("/")) {
      baseLocation = baseLocation.substring(0, baseLocation.length() - 1);
    }
    createCatalogAndNamespace(services, catalogConfig, baseLocation);

    // Original table
    assertThat(
            createTable(
                services, String.format("%s/%s/%s/table_1", baseLocation, catalog, namespace)))
        .isEqualTo(Response.Status.OK.getStatusCode());

    assertThat(
            createGenericTable(
                services, String.format("%s/%s/%s/generic_1", baseLocation, catalog, namespace)))
        .isEqualTo(Response.Status.OK.getStatusCode());

    // Unrelated path
    assertThat(
            createTable(
                services, String.format("%s/%s/%s/table_2", baseLocation, catalog, namespace)))
        .isEqualTo(Response.Status.OK.getStatusCode());

    // Trailing slash makes this not overlap with table_1
    assertThat(
            createTable(
                services, String.format("%s/%s/%s/table_100", baseLocation, catalog, namespace)))
        .isEqualTo(Response.Status.OK.getStatusCode());

    // Repeat location
    assertThat(
            createTable(
                services, String.format("%s/%s/%s/table_100", baseLocation, catalog, namespace)))
        .isEqualTo(expectedStatusForOverlaps);
    assertThat(
            createTable(
                services, String.format("%s/%s/%s/generic_1", baseLocation, catalog, namespace)))
        .isEqualTo(expectedStatusForOverlaps);

    // Parent of existing location
    assertThat(createTable(services, String.format("%s/%s/%s", baseLocation, catalog, namespace)))
        .isEqualTo(expectedStatusForOverlaps);

    // Child of existing location
    assertThat(
            createTable(
                services,
                String.format("%s/%s/%s/table_100/child", baseLocation, catalog, namespace)))
        .isEqualTo(expectedStatusForOverlaps);

    // Outside the namespace
    assertThat(createTable(services, String.format("%s/%s", baseLocation, catalog)))
        .isEqualTo(expectedStatusForOverlaps);

    // Outside the catalog
    assertThat(createTable(services, String.format("%s", baseLocation)))
        .isEqualTo(Response.Status.FORBIDDEN.getStatusCode());
  }

  static Stream<Arguments> testStandardTableLocations() {
    Map<String, Object> noPrefixCatalog =
        Map.of(
            ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(),
            "true",
            ALLOW_TABLE_LOCATION_OVERLAP.catalogConfig(),
            "false",
            DEFAULT_LOCATION_OBJECT_STORAGE_PREFIX_ENABLED.catalogConfig(),
            "false");
    return Stream.of(Arguments.of(Map.of()), Arguments.of(noPrefixCatalog));
  }

  @ParameterizedTest
  @MethodSource
  @DisplayName("Test tables getting created at standard locations")
  void testStandardTableLocations(Map<String, String> catalogConfig, @TempDir Path tempDir) {
    Map<String, Object> strictServices =
        Map.of(
            "ALLOW_UNSTRUCTURED_TABLE_LOCATION",
            "false",
            "ALLOW_TABLE_LOCATION_OVERLAP",
            "false",
            "ALLOW_INSECURE_STORAGE_TYPES",
            "true",
            "SUPPORTED_CATALOG_STORAGE_TYPES",
            List.of("FILE", "S3"));

    TestServices services = TestServices.builder().config(strictServices).build();

    String baseLocation = tempDir.toAbsolutePath().toUri().toString();
    if (baseLocation.endsWith("/")) {
      baseLocation = baseLocation.substring(0, baseLocation.length() - 1);
    }
    createCatalogAndNamespace(services, catalogConfig, baseLocation);

    String tableName;

    tableName = getTableName();
    Assertions.assertEquals(
        String.format("%s/%s/%s/%s", baseLocation, catalog, namespace, tableName),
        createTableWithName(services, tableName));

    // Overlap fails:
    assertThat(
            createTable(
                services,
                String.format("%s/%s/%s/%s", baseLocation, catalog, namespace, tableName)))
        .isEqualTo(Response.Status.FORBIDDEN.getStatusCode());
  }

  static Stream<Arguments> testInvalidSetupsForObjectStorageLocation() {
    Map<String, Object> prefixAndNoOverlapCatalog =
        Map.of(
            DEFAULT_LOCATION_OBJECT_STORAGE_PREFIX_ENABLED.catalogConfig(),
            "true",
            ALLOW_TABLE_LOCATION_OVERLAP.catalogConfig(),
            "false");
    Map<String, Object> prefixAndOverlapButNoOptimizedCatalog =
        Map.of(
            DEFAULT_LOCATION_OBJECT_STORAGE_PREFIX_ENABLED.catalogConfig(),
            "true",
            ALLOW_TABLE_LOCATION_OVERLAP.catalogConfig(),
            "true");
    return Stream.of(
        Arguments.of(prefixAndNoOverlapCatalog),
        Arguments.of(prefixAndOverlapButNoOptimizedCatalog));
  }

  @ParameterizedTest
  @MethodSource
  @DisplayName("Test invalid configurations for enabling prefixed locations")
  void testInvalidSetupsForObjectStorageLocation(
      Map<String, String> catalogConfig, @TempDir Path tempDir) {
    Map<String, Object> strictServicesNoOptimizedOverlapCheck =
        Map.of(
            "ALLOW_UNSTRUCTURED_TABLE_LOCATION",
            "false",
            "ALLOW_TABLE_LOCATION_OVERLAP",
            "false",
            "ALLOW_INSECURE_STORAGE_TYPES",
            "true",
            "SUPPORTED_CATALOG_STORAGE_TYPES",
            List.of("FILE", "S3"),
            OPTIMIZED_SIBLING_CHECK.key(),
            "false");

    TestServices services =
        TestServices.builder().config(strictServicesNoOptimizedOverlapCheck).build();

    String baseLocation = tempDir.toAbsolutePath().toUri().toString();
    if (baseLocation.endsWith("/")) {
      baseLocation = baseLocation.substring(0, baseLocation.length() - 1);
    }
    createCatalogAndNamespace(services, catalogConfig, baseLocation);

    Assertions.assertThrows(
        IllegalStateException.class, () -> createTableWithName(services, getTableName()));
  }

  @Test
  @DisplayName("Test tables getting created at locations with a hash prefix")
  public void testHashedTableLocations(@TempDir Path tempDir) {
    Map<String, Object> strictServicesWithOptimizedOverlapCheck =
        Map.of(
            "ALLOW_UNSTRUCTURED_TABLE_LOCATION",
            "false",
            "ALLOW_TABLE_LOCATION_OVERLAP",
            "false",
            "ALLOW_INSECURE_STORAGE_TYPES",
            "true",
            "SUPPORTED_CATALOG_STORAGE_TYPES",
            List.of("FILE", "S3"),
            OPTIMIZED_SIBLING_CHECK.key(),
            "true");
    Map<String, String> hashedAndOverlapButNoOptimizedCatalog =
        Map.of(
            DEFAULT_LOCATION_OBJECT_STORAGE_PREFIX_ENABLED.catalogConfig(),
            "true",
            ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(),
            "true");

    TestServices services =
        TestServices.builder().config(strictServicesWithOptimizedOverlapCheck).build();

    String baseLocation = tempDir.toAbsolutePath().toUri().toString();
    if (baseLocation.endsWith("/")) {
      baseLocation = baseLocation.substring(0, baseLocation.length() - 1);
    }
    createCatalogAndNamespace(services, hashedAndOverlapButNoOptimizedCatalog, baseLocation);

    String tableName;
    String tableLocation;

    // Location check works:
    tableName = getTableName();
    Assertions.assertNotNull(createTableWithName(services, tableName));

    // Non-default pattern:
    tableName = getTableName();
    Assertions.assertNotEquals(
        String.format("%s/%s/%s/%s", baseLocation, catalog, namespace, tableName),
        createTableWithName(services, tableName));

    // Verify components:
    tableName = getTableName();
    tableLocation = createTableWithName(services, tableName);
    Assertions.assertEquals(
        String.format("%s/%s/", baseLocation, catalog),
        tableLocation.substring(0, String.format("%s/%s/", baseLocation, catalog).length()));
    Assertions.assertEquals(
        String.format("%s/%s", namespace, tableName),
        tableLocation.substring(
            String.format("%s/%s/", baseLocation, catalog).length()
                + (LocationUtils.HASH_BINARY_STRING_BITS + LocationUtils.ENTROPY_DIR_LENGTH)));

    // Overlap fails:
    assertThat(createTable(services, tableLocation))
        .isEqualTo(Response.Status.FORBIDDEN.getStatusCode());

    // The hashed prefix does not actually have to be stable, so this test
    // is okay to change in the future.
    assertThat(createTableWithName(services, "determinism_check").substring(baseLocation.length()))
        .isEqualTo("/test-catalog/1110/1010/0001/01111010/ns/determinism_check");
  }

  @Test
  @DisplayName("Stage create accepts caller-specified allowed location")
  void testStagedCreateAcceptsCustomLocation(@TempDir Path tempDir) {
    Map<String, Object> strictServices =
        Map.of(
            "ALLOW_UNSTRUCTURED_TABLE_LOCATION",
            "true",
            "ALLOW_TABLE_LOCATION_OVERLAP",
            "false",
            "ALLOW_INSECURE_STORAGE_TYPES",
            "true",
            "SUPPORTED_CATALOG_STORAGE_TYPES",
            List.of("FILE", "S3"));
    TestServices services = TestServices.builder().config(strictServices).build();

    String baseLocation = tempDir.toAbsolutePath().toUri().toString();
    if (baseLocation.endsWith("/")) {
      baseLocation = baseLocation.substring(0, baseLocation.length() - 1);
    }
    createCatalogAndNamespace(services, Map.of(), baseLocation);

    String someLocation = baseLocation + "/" + catalog + "/" + namespace + "/arbitrary-location";
    assertThat(createTableStaged(services, someLocation))
        .isEqualTo(Response.Status.OK.getStatusCode());
  }

  @Test
  @DisplayName("Stage create rejects same-name as existing table")
  void testStagedCreateRejectsExistingIdentifier(@TempDir Path tempDir) {
    Map<String, Object> strictServices =
        Map.of(
            "ALLOW_UNSTRUCTURED_TABLE_LOCATION",
            "true",
            "ALLOW_TABLE_LOCATION_OVERLAP",
            "false",
            "ALLOW_INSECURE_STORAGE_TYPES",
            "true",
            "SUPPORTED_CATALOG_STORAGE_TYPES",
            List.of("FILE", "S3"));
    TestServices services = TestServices.builder().config(strictServices).build();

    String baseLocation = tempDir.toAbsolutePath().toUri().toString();
    if (baseLocation.endsWith("/")) {
      baseLocation = baseLocation.substring(0, baseLocation.length() - 1);
    }
    createCatalogAndNamespace(services, Map.of(), baseLocation);

    String existing = "existing_table";
    assertThat(createTableWithName(services, existing)).isNotNull();

    CreateTableRequest request =
        CreateTableRequest.builder().withName(existing).withSchema(SCHEMA).stageCreate().build();
    assertThatThrownBy(() ->
            services
                .restApi()
                .createTable(
                    catalog,
                    namespace,
                    request,
                    null,
                    IDEMPOTENCY_KEY,
                    services.realmContext(),
                    services.securityContext()))
        .isInstanceOf(AlreadyExistsException.class);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @DisplayName("Stage create rejects derived location overlap with sibling")
  void testStagedCreateRejectsDerivedLocationOverlap(
      boolean validateViewOverlap, @TempDir Path tempDir) {
    Map<String, Object> strictServices =
        Map.of(
            "ALLOW_UNSTRUCTURED_TABLE_LOCATION",
            "true",
            "ALLOW_TABLE_LOCATION_OVERLAP",
            "false",
            "ALLOW_INSECURE_STORAGE_TYPES",
            "true",
            "SUPPORTED_CATALOG_STORAGE_TYPES",
            List.of("FILE", "S3"),
            VALIDATE_VIEW_LOCATION_OVERLAP.key(),
            String.valueOf(validateViewOverlap));
    TestServices services = TestServices.builder().config(strictServices).build();

    String baseLocation = tempDir.toAbsolutePath().toUri().toString();
    if (baseLocation.endsWith("/")) {
      baseLocation = baseLocation.substring(0, baseLocation.length() - 1);
    }
    createCatalogAndNamespace(services, Map.of(), baseLocation);

    // Create a table with custom location
    assertThat(
            createTable(
                services, String.format("%s/%s/%s/table_1", baseLocation, catalog, namespace)))
        .isEqualTo(Response.Status.OK.getStatusCode());

    // Stage-create "table_1" with no caller-specified location:
    // derived default location will overlap
    CreateTableRequest request2 =
        CreateTableRequest.builder().withName("table_1").withSchema(SCHEMA).stageCreate().build();
    assertThatThrownBy(() ->
            services
                .restApi()
                .createTable(
                    catalog,
                    namespace,
                    request2,
                    null,
                    IDEMPOTENCY_KEY,
                    services.realmContext(),
                    services.securityContext()))
        .isInstanceOf(ForbiddenException.class);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @DisplayName("Register rejects location overlap with sibling")
  void testRegisterRejectsLocationOverlap(boolean validateViewOverlap, @TempDir Path tempDir)
      throws Exception {
    Map<String, Object> strictServices =
        Map.of(
            "ALLOW_UNSTRUCTURED_TABLE_LOCATION",
            "false",
            "ALLOW_TABLE_LOCATION_OVERLAP",
            "false",
            "ALLOW_INSECURE_STORAGE_TYPES",
            "true",
            "SUPPORTED_CATALOG_STORAGE_TYPES",
            List.of("FILE", "S3"),
            VALIDATE_VIEW_LOCATION_OVERLAP.key(),
            String.valueOf(validateViewOverlap));
    TestServices services = TestServices.builder().config(strictServices).build();

    String baseLocation = tempDir.toAbsolutePath().toUri().toString();
    if (baseLocation.endsWith("/")) {
      baseLocation = baseLocation.substring(0, baseLocation.length() - 1);
    }
    createCatalogAndNamespace(services, Map.of(), baseLocation);

    String tableLocation = String.format("%s/%s/%s/table_1", baseLocation, catalog, namespace);
    assertThat(createTable(services, tableLocation)).isEqualTo(Response.Status.OK.getStatusCode());

    // Register another table at the location of table_1
    Path metadataPath =
        tempDir
            .resolve(catalog)
            .resolve(namespace)
            .resolve("table_1")
            .resolve("metadata")
            .resolve("register.metadata.json");
    Files.createDirectories(metadataPath.getParent());
    TableMetadata metadata =
        TableMetadata.newTableMetadata(
            SCHEMA, PartitionSpec.unpartitioned(), SortOrder.unsorted(), tableLocation, Map.of());
    Files.writeString(metadataPath, TableMetadataParser.toJson(metadata), StandardCharsets.UTF_8);
    var registerRequest =
        ImmutableRegisterTableRequest.builder()
            .name(getTableName())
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
        .isInstanceOf(ForbiddenException.class);
  }

  @Test
  @DisplayName("Stage create accepts derived location overlap with sibling")
  void testStagedCreateAcceptsDerivedLocationOverlap(@TempDir Path tempDir) {
    Map<String, Object> laxServices =
        Map.of(
            "ALLOW_UNSTRUCTURED_TABLE_LOCATION",
            "true",
            "ALLOW_TABLE_LOCATION_OVERLAP",
            "true",
            "ALLOW_INSECURE_STORAGE_TYPES",
            "true",
            "SUPPORTED_CATALOG_STORAGE_TYPES",
            List.of("FILE", "S3"));
    TestServices services = TestServices.builder().config(laxServices).build();

    String baseLocation = tempDir.toAbsolutePath().toUri().toString();
    if (baseLocation.endsWith("/")) {
      baseLocation = baseLocation.substring(0, baseLocation.length() - 1);
    }
    createCatalogAndNamespace(services, Map.of(), baseLocation);

    // Create a table with custom location
    assertThat(
            createTable(
                services, String.format("%s/%s/%s/table_1", baseLocation, catalog, namespace)))
        .isEqualTo(Response.Status.OK.getStatusCode());

    // Stage-create "table_1" with no caller-specified location:
    // derived default location will overlap
    CreateTableRequest request =
        CreateTableRequest.builder().withName("table_1").withSchema(SCHEMA).stageCreate().build();
    try (Response response =
        services
            .restApi()
            .createTable(
                catalog,
                namespace,
                request,
                null,
                IDEMPOTENCY_KEY,
                services.realmContext(),
                services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
    }
  }

  @Test
  @DisplayName("Stage create rejects caller-specified location when structured layout is enforced")
  void testStagedCreateRejectsCustomLocationWhenStructured(@TempDir Path tempDir) {
    Map<String, Object> strictServices =
        Map.of(
            "ALLOW_UNSTRUCTURED_TABLE_LOCATION",
            "false",
            "ALLOW_TABLE_LOCATION_OVERLAP",
            "false",
            "ALLOW_INSECURE_STORAGE_TYPES",
            "true",
            "SUPPORTED_CATALOG_STORAGE_TYPES",
            List.of("FILE", "S3"),
            OPTIMIZED_SIBLING_CHECK.key(),
            "true");
    TestServices services = TestServices.builder().config(strictServices).build();

    String baseLocation = tempDir.toAbsolutePath().toUri().toString();
    if (baseLocation.endsWith("/")) {
      baseLocation = baseLocation.substring(0, baseLocation.length() - 1);
    }
    createCatalogAndNamespace(services, Map.of(), baseLocation);

    String someLocation = baseLocation + "/" + catalog + "/unstructured-location";
    assertThat(createTableStaged(services, someLocation))
        .isEqualTo(Response.Status.FORBIDDEN.getStatusCode());
  }

  @Test
  @DisplayName(
      "Parent/child namespace and table overlaps are rejected when OPTIMIZED_SIBLING_CHECK is enabled")
  void testParentChildOverlapWithOptimizedSiblingCheck(@TempDir Path tempDir) {
    Map<String, Object> servicesWithOptimized =
        Map.of(
            "ALLOW_UNSTRUCTURED_TABLE_LOCATION",
            "true",
            "ALLOW_TABLE_LOCATION_OVERLAP",
            "false",
            "ALLOW_INSECURE_STORAGE_TYPES",
            "true",
            "SUPPORTED_CATALOG_STORAGE_TYPES",
            List.of("FILE", "S3"),
            OPTIMIZED_SIBLING_CHECK.key(),
            "true");

    // Use similar catalog config as other flag-enabled tests (hashed) to allow creation.
    Map<String, String> catalogConfig =
        Map.of(
            DEFAULT_LOCATION_OBJECT_STORAGE_PREFIX_ENABLED.catalogConfig(), "true",
            ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "true");

    TestServices services = TestServices.builder().config(servicesWithOptimized).build();

    String baseLocation = tempDir.toAbsolutePath().toUri().toString();
    if (baseLocation.endsWith("/")) {
      baseLocation = baseLocation.substring(0, baseLocation.length() - 1);
    }
    createCatalogAndNamespace(services, catalogConfig, baseLocation);

    // Test that you cannot create a table at the namespace's own location (parent case)
    String nsLocation = String.format("%s/%s/%s", baseLocation, catalog, namespace);
    assertThat(createTable(services, nsLocation))
        .isEqualTo(Response.Status.FORBIDDEN.getStatusCode());

    // Create a table using no explicit location (lets server derive a proper one under the ns)
    String derivedLocation = createTableWithName(services, getTableName());
    assertThat(derivedLocation).isNotNull();

    // Repeat of the derived location should be forbidden
    assertThat(createTable(services, derivedLocation))
        .isEqualTo(Response.Status.FORBIDDEN.getStatusCode());

    // Parent of the derived table location (the ns location) should be forbidden
    assertThat(createTable(services, nsLocation))
        .isEqualTo(Response.Status.FORBIDDEN.getStatusCode());

    // Child of the derived table location should be forbidden
    assertThat(createTable(services, derivedLocation + "/child"))
        .isEqualTo(Response.Status.FORBIDDEN.getStatusCode());
  }
}
