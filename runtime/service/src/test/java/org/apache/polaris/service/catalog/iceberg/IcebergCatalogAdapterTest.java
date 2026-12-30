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
import static org.apache.iceberg.CatalogProperties.URI;
import static org.apache.iceberg.CatalogProperties.WAREHOUSE_LOCATION;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.base.Strings;
import jakarta.ws.rs.core.Response;
import java.io.IOException;
import java.lang.reflect.Field;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SessionCatalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.rest.RESTCatalogAdapter;
import org.apache.iceberg.rest.requests.CreateNamespaceRequest;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.RenameTableRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.ListNamespacesResponse;
import org.apache.iceberg.rest.responses.ListTablesResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.types.Types;
import org.apache.polaris.core.admin.model.AuthenticationParameters;
import org.apache.polaris.core.admin.model.AwsStorageConfigInfo;
import org.apache.polaris.core.admin.model.BearerAuthenticationParameters;
import org.apache.polaris.core.admin.model.CatalogProperties;
import org.apache.polaris.core.admin.model.ConnectionConfigInfo;
import org.apache.polaris.core.admin.model.CreateCatalogRequest;
import org.apache.polaris.core.admin.model.ExternalCatalog;
import org.apache.polaris.core.admin.model.IcebergRestConnectionConfigInfo;
import org.apache.polaris.core.admin.model.StorageConfigInfo;
import org.apache.polaris.core.config.FeatureConfiguration;
import org.apache.polaris.service.TestServices;
import org.apache.polaris.service.config.PolarisIcebergObjectMapperCustomizer;
import org.apache.polaris.service.types.CommitViewRequest;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

public class IcebergCatalogAdapterTest {

  private static final String FEDERATED_CATALOG_NAME = "polaris-federated-catalog";

  private TestServices testServices;
  private IcebergCatalogAdapter catalogAdapter;

  @BeforeEach
  public void setUp() {
    // Set up test services with catalog federation enabled
    testServices =
        TestServices.builder()
            .config(
                Map.of(
                    "ENABLE_CATALOG_FEDERATION",
                    "true",
                    FeatureConfiguration.ALLOW_CLIENT_SPECIFIED_TABLE_LOCATION.key(),
                    "false",
                    FeatureConfiguration.LIST_PAGINATION_MAX_PAGE_SIZE.key(),
                    "100"))
            .build();
    catalogAdapter = Mockito.spy(testServices.catalogAdapter());

    // Prepare storage and connection configs for a federated Iceberg REST catalog
    String storageLocation = "s3://my-bucket/path/to/data";
    AwsStorageConfigInfo storageConfig =
        AwsStorageConfigInfo.builder()
            .setRoleArn("arn:aws:iam::012345678901:role/polaris-user-role")
            .setExternalId("externalId")
            .setUserArn("aws::a:user:arn")
            .setStorageType(StorageConfigInfo.StorageTypeEnum.S3)
            .setAllowedLocations(List.of(storageLocation, "s3://externally-owned-bucket"))
            .build();

    AuthenticationParameters authParams =
        BearerAuthenticationParameters.builder()
            .setAuthenticationType(AuthenticationParameters.AuthenticationTypeEnum.BEARER)
            .setBearerToken("xxx")
            .build();

    IcebergRestConnectionConfigInfo connectionConfig =
        IcebergRestConnectionConfigInfo.builder()
            .setConnectionType(ConnectionConfigInfo.ConnectionTypeEnum.ICEBERG_REST)
            .setAuthenticationParameters(authParams)
            .setUri("http://localhost:8080/api/v1/catalogs")
            .setRemoteCatalogName("remote-catalog")
            .build();

    // Register the catalog in the test environment
    testServices
        .catalogsApi()
        .createCatalog(
            new CreateCatalogRequest(
                ExternalCatalog.builder()
                    .setName(FEDERATED_CATALOG_NAME)
                    .setProperties(
                        CatalogProperties.builder().setDefaultBaseLocation(storageLocation).build())
                    .setConnectionConfigInfo(connectionConfig)
                    .setStorageConfigInfo(storageConfig)
                    .build()),
            testServices.realmContext(),
            testServices.securityContext());
  }

  @Test
  void testClientSpecifiedLocationAllowedForFederatedCatalog() throws IOException {
    try (InMemoryCatalog inMemoryCatalog = new InMemoryCatalog()) {
      inMemoryCatalog.initialize("inMemory", Map.of());
      mockCatalogAdapter(inMemoryCatalog);

      Namespace namespace = Namespace.of("ns");
      inMemoryCatalog.createNamespace(namespace);
      String tableName = "table";
      String location = "s3://externally-owned-bucket/client-location";
      CreateTableRequest request =
          CreateTableRequest.builder()
              .withName(tableName)
              .withSchema(new Schema())
              .withLocation(location)
              .build();

      try (Response response =
          catalogAdapter.createTable(
              FEDERATED_CATALOG_NAME,
              namespace.toString(),
              request,
              null,
              UUID.randomUUID(),
              testServices.realmContext(),
              testServices.securityContext())) {
        Assertions.assertThat(response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
      }
      Assertions.assertThat(
              inMemoryCatalog.loadTable(TableIdentifier.of(namespace, tableName)).location())
          .isEqualTo(location);
    }
  }

  @ParameterizedTest(name = "[{index}] initialPageToken={0}, pageSize={1}")
  @MethodSource("paginationTestCases")
  void testPaginationForFederatedCatalog(String initialPageToken, Integer pageSize)
      throws IOException {

    try (InMemoryCatalog inMemoryCatalog = new InMemoryCatalog()) {
      // Initialize and replace the default handler with one backed by in-memory catalog
      inMemoryCatalog.initialize("inMemory", Map.of());
      mockCatalogAdapter(inMemoryCatalog);

      // Set up 10 entities in the catalog: 10 namespaces, 10 tables, 10 views
      int entityCount = 10;
      for (int i = 0; i < entityCount; ++i) {
        inMemoryCatalog.createNamespace(Namespace.of("ns" + i));
        inMemoryCatalog.createTable(TableIdentifier.of("ns0", "table" + i), new Schema());
        inMemoryCatalog
            .buildView(TableIdentifier.of("ns0", "view" + i))
            .withSchema(new Schema())
            .withDefaultNamespace(Namespace.of("ns0"))
            .withQuery("a", "SELECT * FROM ns0.table" + i)
            .create();
      }

      // Determine starting index for pagination based on the initial page token
      int pageStart =
          Strings.isNullOrEmpty(initialPageToken) ? 0 : Integer.parseInt(initialPageToken);
      int remain = entityCount - pageStart;

      // Initial tokens for pagination
      String listNamespacePageToken = initialPageToken;
      String listTablesPageToken = initialPageToken;
      String listViewsPageToken = initialPageToken;

      // Simulate page-by-page fetching until all entities are consumed
      while (remain > 0) {
        // A requested page size is honoured even without an initial page token: a configured
        // LIST_PAGINATION_MAX_PAGE_SIZE makes the listing paginate from the first request, as it
        // does for a local catalog.
        int expectedSize = pageSize != null ? Math.min(remain, pageSize) : remain;

        // Verify namespaces pagination
        ListNamespacesResponse namespacesResponse =
            (ListNamespacesResponse)
                catalogAdapter
                    .listNamespaces(
                        FEDERATED_CATALOG_NAME,
                        listNamespacePageToken,
                        pageSize,
                        null,
                        testServices.realmContext(),
                        testServices.securityContext())
                    .getEntity();
        Assertions.assertThat(namespacesResponse.namespaces()).hasSize(expectedSize);
        listNamespacePageToken = namespacesResponse.nextPageToken();

        // Verify tables pagination
        ListTablesResponse tablesResponse =
            (ListTablesResponse)
                catalogAdapter
                    .listTables(
                        FEDERATED_CATALOG_NAME,
                        "ns0",
                        listTablesPageToken,
                        pageSize,
                        testServices.realmContext(),
                        testServices.securityContext())
                    .getEntity();
        Assertions.assertThat(tablesResponse.identifiers()).hasSize(expectedSize);
        listTablesPageToken = tablesResponse.nextPageToken();

        // Verify views pagination
        ListTablesResponse viewsResponse =
            (ListTablesResponse)
                catalogAdapter
                    .listViews(
                        FEDERATED_CATALOG_NAME,
                        "ns0",
                        listViewsPageToken,
                        pageSize,
                        testServices.realmContext(),
                        testServices.securityContext())
                    .getEntity();
        Assertions.assertThat(viewsResponse.identifiers()).hasSize(expectedSize);
        listViewsPageToken = viewsResponse.nextPageToken();

        remain -= expectedSize;
      }
    }
  }

  static Stream<Arguments> renameRequestsMissingIdentifier() {
    // operation x which identifier is omitted; the request carries only the other identifier.
    return Stream.of(
        Arguments.of(
            "table", "source", "{\"destination\":{\"namespace\":[\"ns\"],\"name\":\"newtable\"}}"),
        Arguments.of(
            "table", "destination", "{\"source\":{\"namespace\":[\"ns\"],\"name\":\"oldtable\"}}"),
        Arguments.of(
            "view", "source", "{\"destination\":{\"namespace\":[\"ns\"],\"name\":\"newview\"}}"),
        Arguments.of(
            "view", "destination", "{\"source\":{\"namespace\":[\"ns\"],\"name\":\"oldview\"}}"));
  }

  @ParameterizedTest(name = "rename {0} missing {1} -> 400")
  @MethodSource("renameRequestsMissingIdentifier")
  void testRenameRejectsMissingIdentifier(String operation, String missing, String json)
      throws IOException {
    RenameTableRequest request = renameRequest(json);
    if ("source".equals(missing)) {
      Assertions.assertThat(request.source()).isNull();
    } else {
      Assertions.assertThat(request.destination()).isNull();
    }
    Assertions.assertThatThrownBy(
            () -> {
              if ("table".equals(operation)) {
                catalogAdapter.renameTable(
                    FEDERATED_CATALOG_NAME,
                    request,
                    null,
                    testServices.realmContext(),
                    testServices.securityContext());
              } else {
                catalogAdapter.renameView(
                    FEDERATED_CATALOG_NAME,
                    request,
                    null,
                    testServices.realmContext(),
                    testServices.securityContext());
              }
            })
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(missing);
  }

  /**
   * Deserializes a rename request the same way the server does, i.e. with field-level visibility
   * and without invoking {@link RenameTableRequest#validate()}. This is the only way to obtain a
   * request whose {@code source} or {@code destination} is null, since the builder rejects nulls.
   */
  private static RenameTableRequest renameRequest(String json) throws IOException {
    ObjectMapper mapper = new ObjectMapper();
    new PolarisIcebergObjectMapperCustomizer("1M").customize(mapper);
    return mapper.readValue(json, RenameTableRequest.class);
  }

  @ParameterizedTest(name = "create namespace {0} -> 400")
  @ValueSource(strings = {"{}", "{\"namespace\":null}", "{\"properties\":{\"owner\":\"alice\"}}"})
  void testCreateNamespaceRejectsMissingNamespace(String json) throws IOException {
    CreateNamespaceRequest request = createNamespaceRequest(json);
    Assertions.assertThat(request.namespace()).isNull();
    Assertions.assertThatThrownBy(() ->
            catalogAdapter.createNamespace(
                FEDERATED_CATALOG_NAME,
                request,
                null,
                testServices.realmContext(),
                testServices.securityContext()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("namespace");
  }

  /**
   * Deserializes a create-namespace request the same way the server does. This is the only way to
   * obtain a request whose {@code namespace} is null, since the builder rejects a null namespace.
   */
  private static CreateNamespaceRequest createNamespaceRequest(String json) throws IOException {
    ObjectMapper mapper = new ObjectMapper();
    new PolarisIcebergObjectMapperCustomizer("1M").customize(mapper);
    return mapper.readValue(json, CreateNamespaceRequest.class);
  }

  /**
   * A federated listing is paginated by Polaris itself, so a client asking for more than the
   * configured maximum must be reduced to it rather than served an unbounded page.
   */
  @Test
  void testFederatedListingsAreBoundedByMaxPageSize() throws IOException {
    try (InMemoryCatalog inMemoryCatalog = new InMemoryCatalog()) {
      inMemoryCatalog.initialize("inMemory", Map.of());
      mockCatalogAdapter(inMemoryCatalog);

      // One more entity than the LIST_PAGINATION_MAX_PAGE_SIZE configured above
      int entityCount = 101;
      for (int i = 0; i < entityCount; ++i) {
        inMemoryCatalog.createNamespace(Namespace.of("ns" + i));
        inMemoryCatalog.createTable(TableIdentifier.of("ns0", "table" + i), new Schema());
        inMemoryCatalog
            .buildView(TableIdentifier.of("ns0", "view" + i))
            .withSchema(new Schema())
            .withDefaultNamespace(Namespace.of("ns0"))
            .withQuery("a", "SELECT * FROM ns0.table" + i)
            .create();
      }

      int requestedPageSize = 1000;
      int expectedPageSize = 100;

      ListNamespacesResponse namespaces =
          (ListNamespacesResponse)
              catalogAdapter
                  .listNamespaces(
                      FEDERATED_CATALOG_NAME,
                      "",
                      requestedPageSize,
                      null,
                      testServices.realmContext(),
                      testServices.securityContext())
                  .getEntity();
      Assertions.assertThat(namespaces.namespaces()).hasSize(expectedPageSize);
      Assertions.assertThat(namespaces.nextPageToken()).isNotNull();

      ListTablesResponse tables =
          (ListTablesResponse)
              catalogAdapter
                  .listTables(
                      FEDERATED_CATALOG_NAME,
                      "ns0",
                      "",
                      requestedPageSize,
                      testServices.realmContext(),
                      testServices.securityContext())
                  .getEntity();
      Assertions.assertThat(tables.identifiers()).hasSize(expectedPageSize);
      Assertions.assertThat(tables.nextPageToken()).isNotNull();

      ListTablesResponse views =
          (ListTablesResponse)
              catalogAdapter
                  .listViews(
                      FEDERATED_CATALOG_NAME,
                      "ns0",
                      "",
                      requestedPageSize,
                      testServices.realmContext(),
                      testServices.securityContext())
                  .getEntity();
      Assertions.assertThat(views.identifiers()).hasSize(expectedPageSize);
      Assertions.assertThat(views.nextPageToken()).isNotNull();
    }
  }

  /**
   * A federated listing that supplies neither a page token nor a page size asks for the complete
   * result, so it is rejected when that does not fit the configured maximum rather than served a
   * page that looks complete. A listing that does fit is answered in full.
   */
  @Test
  void testFederatedListingsWithoutAPageTokenAreRejectedWhenTheyDoNotFit() throws IOException {
    try (InMemoryCatalog inMemoryCatalog = new InMemoryCatalog()) {
      inMemoryCatalog.initialize("inMemory", Map.of());
      mockCatalogAdapter(inMemoryCatalog);

      // One more entity than the LIST_PAGINATION_MAX_PAGE_SIZE configured above
      int entityCount = 101;
      for (int i = 0; i < entityCount; ++i) {
        inMemoryCatalog.createNamespace(Namespace.of("ns" + i));
        inMemoryCatalog.createTable(TableIdentifier.of("ns0", "table" + i), new Schema());
      }

      Assertions.assertThatThrownBy(() ->
              catalogAdapter.listNamespaces(
                  FEDERATED_CATALOG_NAME,
                  null,
                  null,
                  null,
                  testServices.realmContext(),
                  testServices.securityContext()))
          .isInstanceOf(BadRequestException.class)
          .hasMessageContaining("100");

      Assertions.assertThatThrownBy(() ->
              catalogAdapter.listTables(
                  FEDERATED_CATALOG_NAME,
                  "ns0",
                  null,
                  null,
                  testServices.realmContext(),
                  testServices.securityContext()))
          .isInstanceOf(BadRequestException.class)
          .hasMessageContaining("100");

      // ns1 holds no tables, so the same unpaged request fits and is answered in full.
      ListTablesResponse empty =
          (ListTablesResponse)
              catalogAdapter
                  .listTables(
                      FEDERATED_CATALOG_NAME,
                      "ns1",
                      null,
                      null,
                      testServices.realmContext(),
                      testServices.securityContext())
                  .getEntity();
      Assertions.assertThat(empty.identifiers()).isEmpty();
      Assertions.assertThat(empty.nextPageToken()).isNull();
    }
  }

  private void mockCatalogAdapter(org.apache.iceberg.catalog.Catalog catalog) {
    // Override handler creation to inject in-memory catalog and suppress actual close()
    Mockito.doAnswer(
            invocation -> {
              IcebergCatalogHandler realHandler =
                  (IcebergCatalogHandler) invocation.callRealMethod();
              IcebergCatalogHandler wrappedHandler = Mockito.spy(realHandler);

              // Override initializeCatalog to inject test catalog using reflection
              Mockito.doAnswer(
                      innerInvocation -> {
                        for (String fieldName :
                            List.of("baseCatalog", "namespaceCatalog", "viewCatalog")) {
                          Field field = IcebergCatalogHandler.class.getDeclaredField(fieldName);
                          field.setAccessible(true);
                          field.set(wrappedHandler, catalog);
                        }
                        Field federatedField =
                            IcebergCatalogHandler.class.getDeclaredField("isFederated");
                        federatedField.setAccessible(true);
                        federatedField.set(wrappedHandler, true);
                        return null;
                      })
                  .when(wrappedHandler)
                  .initializeCatalog();

              // Prevent catalog from being closed during test lifecycle
              Mockito.doNothing().when(wrappedHandler).close();

              return wrappedHandler;
            })
        .when(catalogAdapter)
        .newHandler(Mockito.any(), Mockito.any());
  }

  private static Stream<Arguments> paginationTestCases() {
    return Stream.of(
        Arguments.of(null, null),
        Arguments.of(null, 1),
        Arguments.of(null, 3),
        Arguments.of(null, 5),
        Arguments.of(null, 10),
        Arguments.of(null, 20),
        Arguments.of("", null),
        Arguments.of("", 1),
        Arguments.of("", 3),
        Arguments.of("", 5),
        Arguments.of("", 10),
        Arguments.of("", 20),
        Arguments.of("5", null),
        Arguments.of("5", 1),
        Arguments.of("5", 3),
        Arguments.of("5", 5),
        Arguments.of("5", 10));
  }

  /**
   * The view update path must honour {@code ALLOW_SPECIFYING_FILE_IO_IMPL} like every other
   * property-carrying endpoint; otherwise a view created without {@code io-impl} can be given one
   * on replace.
   */
  @Test
  void testReplaceViewRejectsFileIoImpl() throws IOException {
    CommitViewRequest request =
        commitViewRequest(
            "{\"identifier\":{\"namespace\":[\"ns\"],\"name\":\"v\"},"
                + "\"requirements\":[],"
                + "\"updates\":[{\"action\":\"set-properties\","
                + "\"updates\":{\"io-impl\":\"org.apache.iceberg.hadoop.HadoopFileIO\"}}]}");

    Assertions.assertThatThrownBy(() ->
            catalogAdapter.replaceView(
                FEDERATED_CATALOG_NAME,
                "ns",
                "v",
                request,
                UUID.randomUUID(),
                testServices.realmContext(),
                testServices.securityContext()))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("io-impl");
  }

  static Stream<Arguments> stagedCreateOnFederatedRestCatalogCases() {
    return Stream.of(false, true)
        .flatMap(partitioned ->
            Stream.of(1, 2, 3).map(formatVersion -> Arguments.of(partitioned, formatVersion)));
  }

  @ParameterizedTest(name = "partitioned={0}, formatVersion={1}")
  @MethodSource("stagedCreateOnFederatedRestCatalogCases")
  void testStagedCreateOnFederatedRestCatalog(boolean partitioned, int formatVersion)
      throws IOException {
    try (InMemoryCatalog remoteBackend = new InMemoryCatalog();
        RESTCatalog remoteCatalog =
            new RESTCatalog(
                SessionCatalog.SessionContext.createEmpty(),
                config -> new RESTCatalogAdapter(remoteBackend))) {
      remoteBackend.initialize("remote", Map.of(WAREHOUSE_LOCATION, "s3://my-bucket/path/to/data"));
      remoteCatalog.initialize(
          "remote",
          Map.of(
              URI, "http://localhost", FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));
      mockCatalogAdapter(remoteCatalog);

      Namespace namespace = Namespace.of("ns");
      remoteBackend.createNamespace(namespace);
      TableIdentifier identifier = TableIdentifier.of(namespace, "ctas");

      // A staged create, completed by committing the staged metadata as the Iceberg REST client
      // does, e.g. for CREATE TABLE AS SELECT.
      Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
      TableMetadata staged;
      try (Response response =
          catalogAdapter.createTable(
              FEDERATED_CATALOG_NAME,
              namespace.toString(),
              CreateTableRequest.builder()
                  .withName(identifier.name())
                  .withSchema(schema)
                  .withPartitionSpec(
                      partitioned
                          ? PartitionSpec.builderFor(schema).identity("id").build()
                          : PartitionSpec.unpartitioned())
                  .setProperty(TableProperties.FORMAT_VERSION, String.valueOf(formatVersion))
                  .stageCreate()
                  .build(),
              null,
              UUID.randomUUID(),
              testServices.realmContext(),
              testServices.securityContext())) {
        staged = response.readEntity(LoadTableResponse.class).tableMetadata();
      }
      UpdateTableRequest commitCreate =
          UpdateTableRequest.create(
              identifier,
              List.of(new UpdateRequirement.AssertTableDoesNotExist()),
              List.of(
                  new MetadataUpdate.AssignUUID(staged.uuid()),
                  new MetadataUpdate.UpgradeFormatVersion(staged.formatVersion()),
                  new MetadataUpdate.AddSchema(staged.schema()),
                  new MetadataUpdate.SetCurrentSchema(-1),
                  new MetadataUpdate.AddPartitionSpec(staged.spec()),
                  new MetadataUpdate.SetDefaultPartitionSpec(-1),
                  new MetadataUpdate.AddSortOrder(SortOrder.unsorted()),
                  new MetadataUpdate.SetDefaultSortOrder(-1),
                  new MetadataUpdate.SetLocation(staged.location()),
                  new MetadataUpdate.SetProperties(staged.properties())));
      LoadTableResponse created =
          catalogAdapter
              .newHandler(testServices.securityContext(), FEDERATED_CATALOG_NAME)
              .updateTableForStagedCreate(identifier, commitCreate);

      Table remoteTable = remoteBackend.loadTable(identifier);
      Assertions.assertThat(staged.formatVersion()).isEqualTo(formatVersion);
      Assertions.assertThat(remoteTable.uuid().toString()).isEqualTo(staged.uuid());
      Assertions.assertThat(remoteTable.schema().asStruct()).isEqualTo(staged.schema().asStruct());
      Assertions.assertThat(remoteTable.spec().isPartitioned()).isEqualTo(partitioned);
      Assertions.assertThat(((BaseTable) remoteTable).operations().current().formatVersion())
          .isEqualTo(formatVersion);
      Assertions.assertThat(created.tableMetadata().schema().asStruct())
          .isEqualTo(staged.schema().asStruct());
      Assertions.assertThat(created.tableMetadata().formatVersion()).isEqualTo(formatVersion);
    }
  }

  /** Deserializes a commit-view request the same way the server does. */
  private static CommitViewRequest commitViewRequest(String json) throws IOException {
    ObjectMapper mapper = new ObjectMapper();
    new PolarisIcebergObjectMapperCustomizer("1M").customize(mapper);
    return mapper.readValue(json, CommitViewRequest.class);
  }
}
