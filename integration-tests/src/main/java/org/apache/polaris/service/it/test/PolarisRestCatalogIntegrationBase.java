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

import static jakarta.ws.rs.core.Response.Status.NOT_FOUND;
import static org.apache.polaris.service.it.env.PolarisClient.polarisClient;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Sets;
import jakarta.ws.rs.ProcessingException;
import jakarta.ws.rs.client.Entity;
import jakarta.ws.rs.client.Invocation;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.Response;
import java.io.IOException;
import java.lang.reflect.Method;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.BaseTransaction;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.UpdatePartitionSpec;
import org.apache.iceberg.UpdateSchema;
import org.apache.iceberg.catalog.CatalogTests;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableCommit;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.RESTException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.ResolvingFileIO;
import org.apache.iceberg.metrics.ImmutableScanReport;
import org.apache.iceberg.metrics.ScanMetrics;
import org.apache.iceberg.metrics.ScanMetricsResult;
import org.apache.iceberg.metrics.ScanReport;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.rest.RESTUtil;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.ReportMetricsRequest;
import org.apache.iceberg.rest.responses.ErrorResponse;
import org.apache.iceberg.rest.responses.ListNamespacesResponse;
import org.apache.iceberg.rest.responses.ListTablesResponse;
import org.apache.iceberg.rest.responses.LoadCredentialsResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.view.BaseView;
import org.apache.polaris.core.admin.model.Catalog;
import org.apache.polaris.core.admin.model.CatalogGrant;
import org.apache.polaris.core.admin.model.CatalogPrivilege;
import org.apache.polaris.core.admin.model.CatalogProperties;
import org.apache.polaris.core.admin.model.GrantResource;
import org.apache.polaris.core.admin.model.GrantResources;
import org.apache.polaris.core.admin.model.NamespaceGrant;
import org.apache.polaris.core.admin.model.NamespacePrivilege;
import org.apache.polaris.core.admin.model.PolarisCatalog;
import org.apache.polaris.core.admin.model.PrincipalWithCredentials;
import org.apache.polaris.core.admin.model.StorageConfigInfo;
import org.apache.polaris.core.admin.model.TableGrant;
import org.apache.polaris.core.admin.model.TablePrivilege;
import org.apache.polaris.core.admin.model.ViewGrant;
import org.apache.polaris.core.admin.model.ViewPrivilege;
import org.apache.polaris.core.config.FeatureConfiguration;
import org.apache.polaris.core.entity.PolarisEntityConstants;
import org.apache.polaris.core.rest.NamespaceUtils;
import org.apache.polaris.service.it.env.CatalogApi;
import org.apache.polaris.service.it.env.CatalogConfig;
import org.apache.polaris.service.it.env.ClientCredentials;
import org.apache.polaris.service.it.env.ClientPrincipal;
import org.apache.polaris.service.it.env.GenericTableApi;
import org.apache.polaris.service.it.env.IcebergHelper;
import org.apache.polaris.service.it.env.IntegrationTestsHelper;
import org.apache.polaris.service.it.env.ManagementApi;
import org.apache.polaris.service.it.env.PolarisApiEndpoints;
import org.apache.polaris.service.it.env.PolarisClient;
import org.apache.polaris.service.it.env.RestCatalogConfig;
import org.apache.polaris.service.it.ext.PolarisIntegrationTestExtension;
import org.apache.polaris.service.types.CreateGenericTableRequest;
import org.apache.polaris.service.types.GenericTable;
import org.apache.polaris.service.types.ListGenericTablesResponse;
import org.assertj.core.api.Assertions;
import org.assertj.core.api.Assumptions;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.assertj.core.configuration.PreferredAssumptionException;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Import the full core Iceberg catalog tests by hitting the REST service via the RESTCatalog
 * client.
 *
 * @implSpec @implSpec This test expects the server to be configured with the following features
 *     configured:
 *     <ul>
 *       <li>{@link FeatureConfiguration#ALLOW_EXTERNAL_CATALOG_CREDENTIAL_VENDING}: {@code false}
 *     </ul>
 *     CODE_COPIED_TO_POLARIS From Apache Iceberg Version: 1.7.1
 */
@ExtendWith(PolarisIntegrationTestExtension.class)
public abstract class PolarisRestCatalogIntegrationBase extends CatalogTests<RESTCatalog> {
  protected static final String VIEW_QUERY = "select * from ns1.layer1_table";
  // subpath shouldn't start with a slash, as it is appended to the base URI
  private static final String CATALOG_LOCATION_SUBPATH =
      Optional.ofNullable(System.getenv("INTEGRATION_TEST_CATALOG_LOCATION_SUBPATH"))
          .orElse("path/to/data-" + UUID.randomUUID());
  private static final String EXTERNAL_CATALOG_LOCATION_SUBPATH =
      Optional.ofNullable(System.getenv("INTEGRATION_TEST_EXTERNAL_CATALOG_LOCATION_SUBPATH"))
          .orElse("external-catalog-" + UUID.randomUUID());
  private static ClientPrincipal adminPrincipal;
  private static PolarisApiEndpoints endpoints;
  private static PolarisClient client;

  private String principalToken;
  private String principalRoleName;
  private String adminToken;

  private ManagementApi managementApi;
  private CatalogApi catalogApi;
  private GenericTableApi genericTableApi;
  private RESTCatalog restCatalog;
  private String currentCatalogName;
  private Map<String, String> restCatalogConfig;
  private URI externalCatalogBaseLocation;
  private String catalogBaseLocation;

  /**
   * Default RESTCatalog properties. Most tests from the parent class expect these properties to be
   * set.
   */
  private static final Map<String, String> DEFAULT_REST_CATALOG_CONFIG =
      Map.of(
          org.apache.iceberg.CatalogProperties.TABLE_DEFAULT_PREFIX + "default-key1",
          "catalog-default-key1",
          org.apache.iceberg.CatalogProperties.TABLE_DEFAULT_PREFIX + "default-key2",
          "catalog-default-key2",
          org.apache.iceberg.CatalogProperties.TABLE_DEFAULT_PREFIX + "override-key3",
          "catalog-default-key3",
          org.apache.iceberg.CatalogProperties.TABLE_OVERRIDE_PREFIX + "override-key3",
          "catalog-override-key3",
          org.apache.iceberg.CatalogProperties.TABLE_OVERRIDE_PREFIX + "override-key4",
          "catalog-override-key4");

  private static final Map<String, String> DEFAULT_CATALOG_PROPERTIES =
      Map.of(
          "polaris.config.allow.unstructured.table.location", "true",
          "polaris.config.allow.external.metadata.file.location", "true",
          "polaris.config.list-pagination-enabled", "true",
          "polaris.config.namespace-custom-location.enabled", "true");

  /**
   * Get the storage configuration information for the catalog.
   *
   * @return StorageConfigInfo instance containing the storage configuration
   */
  protected abstract StorageConfigInfo getStorageConfigInfo();

  /**
   * A hook for test subclasses to initialize {@link FileIO} objects used by test cases themselves
   * for accessing test storage.
   *
   * <p>Important: this FileIO instance is not tied to a REST Catalog; it is created by test code
   * performing adhoc, direct access to the storage; thus, it may not be configured with the same
   * properties as the ones used by {@link #catalog()}!
   */
  protected <T extends FileIO> T initializeClientFileIO(T fileIO) {
    fileIO.initialize(clientFileIOProperties().build());
    return fileIO;
  }

  private void assertViewMetadataFileExists(String metadataLocation, boolean shouldBeDeleted) {
    try (ResolvingFileIO fileIO = new ResolvingFileIO()) {
      initializeClientFileIO(fileIO);
      fileIO.setConf(new Configuration());
      if (shouldBeDeleted) {
        Awaitility.await()
            .atMost(Duration.ofSeconds(20))
            .untilAsserted(() ->
                assertThat(fileIO.newInputFile(metadataLocation).exists())
                    .as("View metadata file should be deleted when purge is enabled")
                    .isFalse());
      } else {
        assertThat(fileIO.newInputFile(metadataLocation).exists())
            .as("View metadata file should remain when purge is disabled")
            .isTrue();
      }
    }
  }

  /**
   * Get the properties to be used for {@linkplain #initializeClientFileIO(FileIO) initializing} the
   * {@link FileIO} instance used by test code for accessing test storage.
   */
  protected ImmutableMap.Builder<String, String> clientFileIOProperties() {
    return ImmutableMap.builder();
  }

  /**
   * The expected location for a table. Some tests rely on this location, but the default
   * implementation uses file:// locations.
   */
  @Override
  protected String baseTableLocation(TableIdentifier identifier) {
    return RESTUtil.stripTrailingSlash(catalogBaseLocation)
        + "/"
        + identifier.namespace()
        + "/"
        + identifier.name();
  }

  /** Get the base URI for the external catalog. */
  protected URI externalCatalogBaseLocation() {
    return externalCatalogBaseLocation;
  }

  @BeforeAll
  static void setup(PolarisApiEndpoints apiEndpoints, ClientPrincipal admin) {
    adminPrincipal = admin;
    endpoints = apiEndpoints;
    client = polarisClient(endpoints);
  }

  static {
    Assumptions.setPreferredAssumptionException(PreferredAssumptionException.JUNIT5);
  }

  @AfterAll
  static void close() throws Exception {
    client.close();
  }

  @BeforeEach
  public void before(TestInfo testInfo) {
    adminToken = obtainToken(client, adminPrincipal);
    managementApi = client.managementApi(adminToken);

    String principalName = client.newEntityName("snowman-rest");
    principalRoleName = client.newEntityName("rest-admin");
    ClientPrincipal testPrincipal = createTestPrincipal(client, principalName, principalRoleName);
    principalToken = obtainToken(client, testPrincipal);

    catalogApi = client.catalogApi(principalToken);
    genericTableApi = client.genericTableApi(principalToken);

    Method method = testInfo.getTestMethod().orElseThrow();
    currentCatalogName = client.newEntityName(method.getName());

    StorageConfigInfo storageConfig = getStorageConfigInfo();
    URI testRuntimeURI = URI.create(storageConfig.getAllowedLocations().getFirst());
    catalogBaseLocation = testRuntimeURI + "/" + CATALOG_LOCATION_SUBPATH;
    externalCatalogBaseLocation =
        URI.create(
            testRuntimeURI + "/" + EXTERNAL_CATALOG_LOCATION_SUBPATH + "/" + method.getName());

    CatalogProperties.Builder catalogPropsBuilder = CatalogProperties.builder(catalogBaseLocation);

    // Sources of catalog properties:
    // 1. DEFAULT_CATALOG_PROPERTIES
    // 2. config from annotations
    // 3. DROP_WITH_PURGE_ENABLED
    // 4. FILE scheme adjustments

    catalogPropsBuilder.putAll(DEFAULT_CATALOG_PROPERTIES);

    catalogPropsBuilder.putAll(
        IntegrationTestsHelper.mergeFromAnnotatedElements(
            testInfo, CatalogConfig.class, CatalogConfig::properties));

    catalogPropsBuilder.addProperty(
        FeatureConfiguration.DROP_WITH_PURGE_ENABLED.catalogConfig(), "true");

    Catalog.TypeEnum catalogType =
        IntegrationTestsHelper.extractFromAnnotatedElements(
            testInfo, CatalogConfig.class, CatalogConfig::value, Catalog.TypeEnum.INTERNAL);

    Catalog catalog =
        PolarisCatalog.builder()
            .setType(catalogType)
            .setName(currentCatalogName)
            .setProperties(catalogPropsBuilder.build())
            .setStorageConfigInfo(storageConfig)
            .build();

    createPolarisCatalog(catalog);
    makeAdmin(principalRoleName, catalog);

    ImmutableMap.Builder<String, String> restCatalogConfigBuilder = ImmutableMap.builder();

    // Sources of RESTCatalog properties:
    // 1. DEFAULT_REST_CATALOG_CONFIG
    // 3. FileIO implementation
    // 2. config from annotations
    // 4. config from extraCatalogProperties()
    // 5. config passed directly to initCatalog() (not stored in restCatalogConfig)

    restCatalogConfigBuilder.putAll(DEFAULT_REST_CATALOG_CONFIG);

    restCatalogConfigBuilder.put(
        org.apache.iceberg.CatalogProperties.FILE_IO_IMPL,
        restCatalogFileIOImplementation().getName());

    restCatalogConfigBuilder.putAll(
        IntegrationTestsHelper.mergeFromAnnotatedElements(
            testInfo, RestCatalogConfig.class, RestCatalogConfig::value));

    restCatalogConfigBuilder.putAll(extraCatalogProperties(testInfo));

    restCatalogConfig = restCatalogConfigBuilder.buildKeepingLast();
    restCatalog = initCatalog(currentCatalogName, Map.of());
  }

  protected boolean vendsCredentials() {
    return true;
  }

  protected void makeAdmin(String principalRoleName, Catalog catalog) {
    managementApi.makeAdmin(principalRoleName, catalog);
  }

  /**
   * Creates a test principal with the specified name and role. Subclasses can override this method
   * to customize the principal creation process, e.g. when using federated principals.
   */
  protected ClientPrincipal createTestPrincipal(
      PolarisClient client, String principalName, String principalRoleName) {
    PrincipalWithCredentials principalWithCredentials =
        managementApi.createPrincipalWithRole(principalName, principalRoleName);
    return new ClientPrincipal(
        principalWithCredentials.getPrincipal().getName(),
        new ClientCredentials(
            principalWithCredentials.getCredentials().getClientId(),
            principalWithCredentials.getCredentials().getClientSecret()));
  }

  /**
   * Obtain an access token for the given principal credentials.
   *
   * <p>By default, this method uses the {@link PolarisClient} to obtain the token from the Polaris
   * internal OAuth2 token endpoint.
   *
   * <p>Subclasses can override this method to customize the token acquisition process, e.g. when
   * using external identity providers.
   */
  protected String obtainToken(PolarisClient client, ClientPrincipal principal) {
    return client.obtainToken(principal);
  }

  @AfterEach
  public void cleanUp() throws IOException {
    try {
      if (restCatalog != null) {
        restCatalog.close();
      }
    } finally {
      cleanUp(client, adminToken);
    }
  }

  /**
   * Cleans up the Polaris environment after each test.
   *
   * <p>Subclasses can override this method to perform additional cleanup actions.
   */
  protected void cleanUp(PolarisClient client, String adminToken) {
    client.cleanUp(adminToken);
  }

  @Override
  protected RESTCatalog catalog() {
    return restCatalog;
  }

  /** Overridable methods to allow subclasses to execute additional logic on catalog creation. */
  protected void createPolarisCatalog(Catalog catalog) {
    managementApi.createCatalog(catalog);
  }

  /**
   * Initialize a RESTCatalog for testing.
   *
   * @param catalogName this parameter is currently unused. All RESTCatalog instances created by
   *     tests have the name "polaris".
   * @param additionalProperties additional properties to apply on top of the configured defaults.
   *     Some tests in the parent class use this to inject test-specific properties e.g. {@link
   *     #testCatalogWithCustomMetricsReporter()}.
   * @return a configured instance of RESTCatalog
   */
  @Override
  protected RESTCatalog initCatalog(String catalogName, Map<String, String> additionalProperties) {
    ImmutableMap.Builder<String, String> extraPropertiesBuilder = ImmutableMap.builder();
    extraPropertiesBuilder.putAll(restCatalogConfig);
    extraPropertiesBuilder.putAll(additionalProperties);
    return IcebergHelper.restCatalog(
        endpoints, currentCatalogName, extraPropertiesBuilder.buildKeepingLast(), principalToken);
  }

  /**
   * Additional properties to apply when creating the RESTCatalog, on top of the default test
   * settings and any properties specified via {@link RestCatalogConfig} annotations.
   *
   * <p>This is useful when subclasses need to override some of the default settings with a value
   * that cannot be expressed via annotations (e.g. because it needs to refer to some other
   * test-local state).
   */
  protected Map<String, String> extraCatalogProperties(TestInfo testInfo) {
    return Map.of();
  }

  /** The FileIO implementation class name to be used for the RESTCatalog instance. */
  protected Class<? extends FileIO> restCatalogFileIOImplementation() {
    return ResolvingFileIO.class;
  }

  @Override
  protected boolean requiresNamespaceCreate() {
    return true;
  }

  @Override
  protected boolean supportsNestedNamespaces() {
    return true;
  }

  @Override
  protected boolean supportsServerSideRetry() {
    return true;
  }

  @Override
  protected boolean supportsNamesWithSlashes() {
    return false;
  }

  @Override
  protected boolean overridesRequestedLocation() {
    return true;
  }

  @Test
  public void testListGrantsOnCatalogObjectsToCatalogRoles() {
    restCatalog.createNamespace(Namespace.of("ns1"));
    restCatalog.createNamespace(Namespace.of("ns1", "ns1a"));
    restCatalog.createNamespace(Namespace.of("ns2"));

    restCatalog.buildTable(TableIdentifier.of(Namespace.of("ns1"), "tbl1"), SCHEMA).create();
    restCatalog
        .buildTable(TableIdentifier.of(Namespace.of("ns1", "ns1a"), "tbl1"), SCHEMA)
        .create();
    restCatalog.buildTable(TableIdentifier.of(Namespace.of("ns2"), "tbl2"), SCHEMA).create();

    restCatalog
        .buildView(TableIdentifier.of(Namespace.of("ns1"), "view1"))
        .withSchema(SCHEMA)
        .withDefaultNamespace(Namespace.of("ns1"))
        .withQuery("spark", VIEW_QUERY)
        .create();
    restCatalog
        .buildView(TableIdentifier.of(Namespace.of("ns1", "ns1a"), "view1"))
        .withSchema(SCHEMA)
        .withDefaultNamespace(Namespace.of("ns1"))
        .withQuery("spark", VIEW_QUERY)
        .create();
    restCatalog
        .buildView(TableIdentifier.of(Namespace.of("ns2"), "view2"))
        .withSchema(SCHEMA)
        .withDefaultNamespace(Namespace.of("ns1"))
        .withQuery("spark", VIEW_QUERY)
        .create();

    CatalogGrant catalogGrant1 =
        new CatalogGrant(CatalogPrivilege.CATALOG_MANAGE_CONTENT, GrantResource.TypeEnum.CATALOG);

    CatalogGrant catalogGrant2 =
        new CatalogGrant(CatalogPrivilege.NAMESPACE_FULL_METADATA, GrantResource.TypeEnum.CATALOG);

    CatalogGrant catalogGrant3 =
        new CatalogGrant(CatalogPrivilege.VIEW_FULL_METADATA, GrantResource.TypeEnum.CATALOG);

    NamespaceGrant namespaceGrant1 =
        new NamespaceGrant(
            List.of("ns1"),
            NamespacePrivilege.NAMESPACE_FULL_METADATA,
            GrantResource.TypeEnum.NAMESPACE);

    NamespaceGrant namespaceGrant2 =
        new NamespaceGrant(
            List.of("ns1", "ns1a"),
            NamespacePrivilege.TABLE_CREATE,
            GrantResource.TypeEnum.NAMESPACE);

    NamespaceGrant namespaceGrant3 =
        new NamespaceGrant(
            List.of("ns2"),
            NamespacePrivilege.VIEW_READ_PROPERTIES,
            GrantResource.TypeEnum.NAMESPACE);

    TableGrant tableGrant1 =
        new TableGrant(
            List.of("ns1"),
            "tbl1",
            TablePrivilege.TABLE_FULL_METADATA,
            GrantResource.TypeEnum.TABLE);

    TableGrant tableGrant2 =
        new TableGrant(
            List.of("ns1", "ns1a"),
            "tbl1",
            TablePrivilege.TABLE_READ_DATA,
            GrantResource.TypeEnum.TABLE);

    TableGrant tableGrant3 =
        new TableGrant(
            List.of("ns2"), "tbl2", TablePrivilege.TABLE_WRITE_DATA, GrantResource.TypeEnum.TABLE);

    ViewGrant viewGrant1 =
        new ViewGrant(
            List.of("ns1"), "view1", ViewPrivilege.VIEW_FULL_METADATA, GrantResource.TypeEnum.VIEW);

    ViewGrant viewGrant2 =
        new ViewGrant(
            List.of("ns1", "ns1a"),
            "view1",
            ViewPrivilege.VIEW_READ_PROPERTIES,
            GrantResource.TypeEnum.VIEW);

    ViewGrant viewGrant3 =
        new ViewGrant(
            List.of("ns2"),
            "view2",
            ViewPrivilege.VIEW_WRITE_PROPERTIES,
            GrantResource.TypeEnum.VIEW);

    managementApi.createCatalogRole(currentCatalogName, "catalogrole1");
    managementApi.createCatalogRole(currentCatalogName, "catalogrole2");

    List<GrantResource> role1Grants =
        List.of(
            catalogGrant1,
            catalogGrant2,
            namespaceGrant1,
            namespaceGrant2,
            tableGrant1,
            tableGrant2,
            viewGrant1,
            viewGrant2);
    role1Grants.forEach(grant -> managementApi.addGrant(currentCatalogName, "catalogrole1", grant));
    List<GrantResource> role2Grants =
        List.of(
            catalogGrant1,
            catalogGrant3,
            namespaceGrant1,
            namespaceGrant3,
            tableGrant1,
            tableGrant3,
            viewGrant1,
            viewGrant3);
    role2Grants.forEach(grant -> managementApi.addGrant(currentCatalogName, "catalogrole2", grant));

    // List grants for catalogrole1
    assertThat(managementApi.listGrants(currentCatalogName, "catalogrole1"))
        .extracting(GrantResources::getGrants)
        .asInstanceOf(InstanceOfAssertFactories.list(GrantResource.class))
        .containsExactlyInAnyOrder(role1Grants.toArray(new GrantResource[0]));

    // List grants for catalogrole2
    assertThat(managementApi.listGrants(currentCatalogName, "catalogrole2"))
        .extracting(GrantResources::getGrants)
        .asInstanceOf(InstanceOfAssertFactories.list(GrantResource.class))
        .containsExactlyInAnyOrder(role2Grants.toArray(new GrantResource[0]));
  }

  @Test
  public void testListGrantsAfterRename() {
    restCatalog.createNamespace(Namespace.of("ns1"));
    restCatalog.createNamespace(Namespace.of("ns1", "ns1a"));
    restCatalog.createNamespace(Namespace.of("ns2"));

    restCatalog
        .buildTable(TableIdentifier.of(Namespace.of("ns1", "ns1a"), "tbl1"), SCHEMA)
        .create();

    TableGrant tableGrant1 =
        new TableGrant(
            List.of("ns1", "ns1a"),
            "tbl1",
            TablePrivilege.TABLE_FULL_METADATA,
            GrantResource.TypeEnum.TABLE);

    managementApi.createCatalogRole(currentCatalogName, "catalogrole1");
    managementApi.addGrant(currentCatalogName, "catalogrole1", tableGrant1);

    // Grants will follow the table through the rename
    restCatalog.renameTable(
        TableIdentifier.of(Namespace.of("ns1", "ns1a"), "tbl1"),
        TableIdentifier.of(Namespace.of("ns2"), "newtable"));

    TableGrant expectedGrant =
        new TableGrant(
            List.of("ns2"),
            "newtable",
            TablePrivilege.TABLE_FULL_METADATA,
            GrantResource.TypeEnum.TABLE);

    assertThat(managementApi.listGrants(currentCatalogName, "catalogrole1"))
        .extracting(GrantResources::getGrants)
        .asInstanceOf(InstanceOfAssertFactories.list(GrantResource.class))
        .containsExactly(expectedGrant);
  }

  @Test
  public void testRenameTableReturns204() {
    restCatalog.createNamespace(Namespace.of("rename_ns"));
    restCatalog
        .buildTable(TableIdentifier.of(Namespace.of("rename_ns"), "src_table"), SCHEMA)
        .create();

    catalogApi.renameTable(
        currentCatalogName,
        TableIdentifier.of(Namespace.of("rename_ns"), "src_table"),
        TableIdentifier.of(Namespace.of("rename_ns"), "dst_table"));
  }

  @Test
  public void testCreateTableWithOverriddenBaseLocation() {
    Catalog catalog = managementApi.getCatalog(currentCatalogName);
    Map<String, String> catalogProps = new HashMap<>(catalog.getProperties().toMap());
    catalogProps.put(
        FeatureConfiguration.ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "false");
    managementApi.updateCatalog(catalog, catalogProps);

    restCatalog.createNamespace(Namespace.of("ns1"));
    restCatalog.createNamespace(
        Namespace.of("ns1", "ns1a"),
        ImmutableMap.of(
            PolarisEntityConstants.ENTITY_BASE_LOCATION,
            catalogBaseLocation + "/ns1/ns1a-override"));

    TableIdentifier tableIdentifier = TableIdentifier.of(Namespace.of("ns1", "ns1a"), "tbl1");
    restCatalog
        .buildTable(tableIdentifier, SCHEMA)
        .withLocation(catalogBaseLocation + "/ns1/ns1a-override/tbl1-override")
        .create();
    Table table = restCatalog.loadTable(tableIdentifier);
    assertThat(table)
        .isNotNull()
        .isInstanceOf(BaseTable.class)
        .asInstanceOf(InstanceOfAssertFactories.type(BaseTable.class))
        .returns(catalogBaseLocation + "/ns1/ns1a-override/tbl1-override", BaseTable::location);
  }

  @Test
  public void testCreateTableWithOverriddenBaseLocationCannotOverlapSibling() {
    Catalog catalog = managementApi.getCatalog(currentCatalogName);
    Map<String, String> catalogProps = new HashMap<>(catalog.getProperties().toMap());
    catalogProps.put(
        FeatureConfiguration.ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "false");
    managementApi.updateCatalog(catalog, catalogProps);

    restCatalog.createNamespace(Namespace.of("ns1"));
    restCatalog.createNamespace(
        Namespace.of("ns1", "ns1a"),
        ImmutableMap.of(
            PolarisEntityConstants.ENTITY_BASE_LOCATION,
            catalogBaseLocation + "/ns1/ns1a-override"));

    TableIdentifier tableIdentifier = TableIdentifier.of(Namespace.of("ns1", "ns1a"), "tbl1");
    restCatalog
        .buildTable(tableIdentifier, SCHEMA)
        .withLocation(catalogBaseLocation + "/ns1/ns1a-override/tbl1-override")
        .create();
    Table table = restCatalog.loadTable(tableIdentifier);
    assertThat(table)
        .isNotNull()
        .isInstanceOf(BaseTable.class)
        .asInstanceOf(InstanceOfAssertFactories.type(BaseTable.class))
        .returns(catalogBaseLocation + "/ns1/ns1a-override/tbl1-override", BaseTable::location);

    Assertions.assertThatThrownBy(() ->
            restCatalog
                .buildTable(TableIdentifier.of(Namespace.of("ns1", "ns1a"), "tbl2"), SCHEMA)
                .withLocation(catalogBaseLocation + "/ns1/ns1a-override/tbl1-override")
                .create())
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("because it conflicts with existing table or namespace");
  }

  @Test
  public void testCreateTableWithOverriddenBaseLocationMustResideInNsDirectory() {
    Catalog catalog = managementApi.getCatalog(currentCatalogName);
    Map<String, String> catalogProps = new HashMap<>(catalog.getProperties().toMap());
    catalogProps.put(
        FeatureConfiguration.ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "false");
    managementApi.updateCatalog(catalog, catalogProps);

    restCatalog.createNamespace(Namespace.of("ns1"));
    restCatalog.createNamespace(
        Namespace.of("ns1", "ns1a"),
        ImmutableMap.of(
            PolarisEntityConstants.ENTITY_BASE_LOCATION,
            catalogBaseLocation + "/ns1/ns1a-override"));

    TableIdentifier tableIdentifier = TableIdentifier.of(Namespace.of("ns1", "ns1a"), "tbl1");
    assertThatThrownBy(() ->
            restCatalog
                .buildTable(tableIdentifier, SCHEMA)
                .withLocation(catalogBaseLocation + "/ns1/ns1a/tbl1-override")
                .create())
        .isInstanceOf(ForbiddenException.class);
  }

  /**
   * Create an EXTERNAL catalog. The test configuration, by default, disables access delegation for
   * EXTERNAL catalogs, so register a table and try to load it with the REST client configured to
   * try to fetch vended credentials. Expect an IllegalArgumentException (HTTP 400 Bad Request).
   */
  @CatalogConfig(Catalog.TypeEnum.EXTERNAL)
  @RestCatalogConfig({"header.X-Iceberg-Access-Delegation", "vended-credentials"})
  @Test
  public void testLoadTableWithAccessDelegationForExternalCatalogWithConfigDisabled() {
    Namespace ns1 = Namespace.of("ns1");
    restCatalog.createNamespace(ns1);
    TableMetadata tableMetadata =
        TableMetadata.newTableMetadata(
            new Schema(List.of(Types.NestedField.required(1, "col1", new Types.StringType()))),
            PartitionSpec.unpartitioned(),
            externalCatalogBaseLocation + "/ns1/my_table",
            Map.of());
    try (ResolvingFileIO resolvingFileIO = new ResolvingFileIO()) {
      initializeClientFileIO(resolvingFileIO);
      resolvingFileIO.setConf(new Configuration());
      String fileLocation = externalCatalogBaseLocation + "/ns1/my_table/metadata/v1.metadata.json";
      TableMetadataParser.write(tableMetadata, resolvingFileIO.newOutputFile(fileLocation));
      // Use the REST API directly to bypass requesting vended credentials, otherwise the
      // register-table operation would fail like the load-table one below.
      catalogApi.registerTable(currentCatalogName, ns1, "my_table", fileLocation, false);
      try {
        Assertions.assertThatThrownBy(
                () -> restCatalog.loadTable(TableIdentifier.of(ns1, "my_table")))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("is not enabled for this external catalog")
            .hasMessageContaining(
                FeatureConfiguration.ALLOW_EXTERNAL_CATALOG_CREDENTIAL_VENDING.catalogConfig());
      } finally {
        resolvingFileIO.deleteFile(fileLocation);
      }
    }
  }

  /**
   * Create an EXTERNAL catalog. The test configuration, by default, disables access delegation for
   * EXTERNAL catalogs. Register a table and attempt to load it WITHOUT access delegation. This
   * should succeed.
   */
  @CatalogConfig(Catalog.TypeEnum.EXTERNAL)
  @RestCatalogConfig({"header.X-Iceberg-Access-Delegation", ""}) // force empty header
  @Test
  public void testLoadTableWithoutAccessDelegationForExternalCatalogWithConfigDisabled() {
    Namespace ns1 = Namespace.of("ns1");
    restCatalog.createNamespace(ns1);
    TableMetadata tableMetadata =
        TableMetadata.newTableMetadata(
            new Schema(List.of(Types.NestedField.required(1, "col1", new Types.StringType()))),
            PartitionSpec.unpartitioned(),
            externalCatalogBaseLocation + "/ns1/my_table",
            Map.of());
    try (ResolvingFileIO resolvingFileIO = new ResolvingFileIO()) {
      initializeClientFileIO(resolvingFileIO);
      resolvingFileIO.setConf(new Configuration());
      String fileLocation = externalCatalogBaseLocation + "/ns1/my_table/metadata/v1.metadata.json";
      TableMetadataParser.write(tableMetadata, resolvingFileIO.newOutputFile(fileLocation));
      restCatalog.registerTable(TableIdentifier.of(ns1, "my_table"), fileLocation);
      try {
        restCatalog.loadTable(TableIdentifier.of(ns1, "my_table"));
      } finally {
        resolvingFileIO.deleteFile(fileLocation);
      }
    }
  }

  /**
   * Create an EXTERNAL catalog. The test configuration, by default, disables access delegation for
   * EXTERNAL catalogs. However, we set <code>enable.credential.vending</code> to <code>true</code>
   * for this catalog, enabling it. Register a table and attempt to load it WITH access delegation.
   * This should succeed.
   */
  @CatalogConfig(
      value = Catalog.TypeEnum.EXTERNAL,
      properties = {"enable.credential.vending", "true"})
  @RestCatalogConfig({"header.X-Iceberg-Access-Delegation", "vended-credentials"})
  @Test
  public void testLoadTableWithAccessDelegationForExternalCatalogWithConfigEnabledForCatalog() {
    Namespace ns1 = Namespace.of("ns1");
    restCatalog.createNamespace(ns1);
    TableMetadata tableMetadata =
        TableMetadata.newTableMetadata(
            new Schema(List.of(Types.NestedField.required(1, "col1", new Types.StringType()))),
            PartitionSpec.unpartitioned(),
            externalCatalogBaseLocation + "/ns1/my_table",
            Map.of());
    try (ResolvingFileIO resolvingFileIO = new ResolvingFileIO()) {
      initializeClientFileIO(resolvingFileIO);
      resolvingFileIO.setConf(new Configuration());
      String fileLocation = externalCatalogBaseLocation + "/ns1/my_table/metadata/v1.metadata.json";
      TableMetadataParser.write(tableMetadata, resolvingFileIO.newOutputFile(fileLocation));
      restCatalog.registerTable(TableIdentifier.of(ns1, "my_table"), fileLocation);
      try {
        restCatalog.loadTable(TableIdentifier.of(ns1, "my_table"));
      } finally {
        resolvingFileIO.deleteFile(fileLocation);
      }
    }
  }

  @Test
  public void testLoadCredentialsEndpoint() {
    Assumptions.assumeThat(vendsCredentials()).isTrue();
    Namespace ns1 = Namespace.of("ns1");
    restCatalog.createNamespace(ns1);
    try {
      TableIdentifier tableIdentifier = TableIdentifier.of(ns1, "tbl1");
      Table table = restCatalog.createTable(tableIdentifier, SCHEMA);
      assertThat(table.location()).isNotNull();

      LoadCredentialsResponse response =
          catalogApi.loadCredentials(currentCatalogName, tableIdentifier);
      assertThat(response).isNotNull();
      assertThat(response.credentials()).isNotEmpty();
      assertThat(response.credentials().get(0).prefix()).isEqualTo(table.location());
      assertThat(response.credentials().get(0).config()).isNotEmpty();
    } finally {
      catalogApi.purge(currentCatalogName, ns1);
    }
  }

  /**
   * Register a table. Then, invoke an initial loadTable request to fetch and ensure ETag is
   * present. Then, invoke a second loadTable to ensure that ETag is matched.
   */
  @Test
  public void testLoadTableTwiceWithETag() {
    Namespace ns1 = Namespace.of("ns1");
    restCatalog.createNamespace(ns1);
    TableMetadata tableMetadata =
        TableMetadata.newTableMetadata(
            new Schema(List.of(Types.NestedField.required(1, "col1", new Types.StringType()))),
            PartitionSpec.unpartitioned(),
            externalCatalogBaseLocation + "/ns1/my_table",
            Map.of());
    try (ResolvingFileIO resolvingFileIO = new ResolvingFileIO()) {
      initializeClientFileIO(resolvingFileIO);
      resolvingFileIO.setConf(new Configuration());
      String fileLocation = externalCatalogBaseLocation + "/ns1/my_table/metadata/v1.metadata.json";
      TableMetadataParser.write(tableMetadata, resolvingFileIO.newOutputFile(fileLocation));
      restCatalog.registerTable(TableIdentifier.of(ns1, "my_table_etagged"), fileLocation);
      Invocation invocation =
          catalogApi
              .request("v1/" + currentCatalogName + "/namespaces/ns1/tables/my_table_etagged")
              .build("GET");
      try (Response initialLoadTable = invocation.invoke()) {
        assertThat(initialLoadTable.getHeaders()).containsKey(HttpHeaders.ETAG);
        String etag = initialLoadTable.getHeaders().getFirst(HttpHeaders.ETAG).toString();

        Invocation etaggedInvocation =
            catalogApi
                .request("v1/" + currentCatalogName + "/namespaces/ns1/tables/my_table_etagged")
                .header(HttpHeaders.IF_NONE_MATCH, etag)
                .build("GET");

        try (Response etaggedLoadTable = etaggedInvocation.invoke()) {
          assertThat(etaggedLoadTable.getStatus())
              .isEqualTo(Response.Status.NOT_MODIFIED.getStatusCode());
        }
      } finally {
        resolvingFileIO.deleteFile(fileLocation);
      }
    }
  }

  /**
   * Invoke an initial registerTable request to fetch and ensure ETag is present. Then, invoke a
   * second loadTable to ensure that ETag is matched.
   */
  @Test
  public void testRegisterAndLoadTableWithReturnedETag() {
    Namespace ns1 = Namespace.of("ns1");
    restCatalog.createNamespace(ns1);
    TableMetadata tableMetadata =
        TableMetadata.newTableMetadata(
            new Schema(List.of(Types.NestedField.required(1, "col1", new Types.StringType()))),
            PartitionSpec.unpartitioned(),
            externalCatalogBaseLocation + "/ns1/my_table",
            Map.of());
    try (ResolvingFileIO resolvingFileIO = new ResolvingFileIO()) {
      initializeClientFileIO(resolvingFileIO);
      resolvingFileIO.setConf(new Configuration());
      String fileLocation = externalCatalogBaseLocation + "/ns1/my_table/metadata/v1.metadata.json";
      TableMetadataParser.write(tableMetadata, resolvingFileIO.newOutputFile(fileLocation));

      Invocation registerInvocation =
          catalogApi
              .request("v1/" + currentCatalogName + "/namespaces/ns1/register")
              .buildPost(
                  Entity.json(
                      Map.of("name", "my_etagged_table", "metadata-location", fileLocation)));
      try (Response registerResponse = registerInvocation.invoke()) {
        assertThat(registerResponse.getHeaders()).containsKey(HttpHeaders.ETAG);
        String etag = registerResponse.getHeaders().getFirst(HttpHeaders.ETAG).toString();

        Invocation etaggedInvocation =
            catalogApi
                .request("v1/" + currentCatalogName + "/namespaces/ns1/tables/my_etagged_table")
                .header(HttpHeaders.IF_NONE_MATCH, etag)
                .build("GET");

        try (Response etaggedLoadTable = etaggedInvocation.invoke()) {
          assertThat(etaggedLoadTable.getStatus())
              .isEqualTo(Response.Status.NOT_MODIFIED.getStatusCode());
        }

      } finally {
        resolvingFileIO.deleteFile(fileLocation);
      }
    }
  }

  /**
   * Build an Iceberg table, then invoke a subsequent register table call that overwrites the
   * existing table metadata. Verifies that the overwrite is applied and the catalog reflects the
   * updated metadata.
   */
  @RestCatalogConfig({"header.X-Iceberg-Access-Delegation", ""})
  @Test
  public void testRegisterTableOverwrite() {
    Namespace ns = Namespace.of("ns_overwrite_rest");
    restCatalog.createNamespace(ns);

    // Create a source table and capture its metadata location
    TableIdentifier ident = TableIdentifier.of(ns, "source_table");
    Table source = restCatalog.buildTable(ident, SCHEMA).create();
    String currentMetadataLocation =
        ((BaseTable) source).operations().current().metadataFileLocation();
    String metadataDir =
        currentMetadataLocation.substring(0, currentMetadataLocation.lastIndexOf('/') + 1);
    String newMetadataLocation = metadataDir + "overwrite-v1.metadata.json";

    try (ResolvingFileIO resolvingFileIO = new ResolvingFileIO()) {
      initializeClientFileIO(resolvingFileIO);
      resolvingFileIO.setConf(new Configuration());

      // Write a new metadata file (re-using the current metadata contents)
      TableMetadataParser.write(
          ((BaseTable) source).operations().current(),
          resolvingFileIO.newOutputFile(newMetadataLocation));

      try {
        // register with overwrite=true
        restCatalog.registerTable(ident, newMetadataLocation, true);

        // Reload the table via REST client and verify metadata-location updated
        Table loaded = restCatalog.loadTable(ident);
        assertThat(((BaseTable) loaded).operations().current().metadataFileLocation())
            .isEqualTo(newMetadataLocation);
      } finally {
        // Clean up the old metadata file
        resolvingFileIO.deleteFile(currentMetadataLocation);
      }
    }
  }

  /**
   * Attempt to invoke registerTable with overwrite=true against an EXTERNAL (federated) catalog.
   * Polaris only supports the overwrite path for its internal IcebergCatalog; EXTERNAL catalogs
   * must receive a 400 Bad Request.
   */
  @CatalogConfig(Catalog.TypeEnum.EXTERNAL)
  @RestCatalogConfig({"header.X-Iceberg-Access-Delegation", ""})
  @Test
  public void testRegisterTableOverwriteRejectedForExternalCatalog() {
    Namespace ns = Namespace.of("ns_overwrite_ext");
    restCatalog.createNamespace(ns);

    TableMetadata tableMetadata =
        TableMetadata.newTableMetadata(
            new Schema(List.of(Types.NestedField.required(1, "col1", new Types.StringType()))),
            PartitionSpec.unpartitioned(),
            externalCatalogBaseLocation + "/ns_overwrite_ext/my_table",
            Map.of());
    try (ResolvingFileIO resolvingFileIO = new ResolvingFileIO()) {
      initializeClientFileIO(resolvingFileIO);
      resolvingFileIO.setConf(new Configuration());

      String fileLocation =
          externalCatalogBaseLocation + "/ns_overwrite_ext/my_table/metadata/v1.metadata.json";
      try {
        TableMetadataParser.write(tableMetadata, resolvingFileIO.newOutputFile(fileLocation));

        // Register the table without overwrite first (must succeed)
        restCatalog.registerTable(TableIdentifier.of(ns, "my_table"), fileLocation);

        // Now attempt to register again with overwrite=true — must be rejected with 400
        assertThatThrownBy(() ->
                restCatalog.registerTable(TableIdentifier.of(ns, "my_table"), fileLocation, true))
            .isInstanceOf(BadRequestException.class)
            .hasMessageContaining(
                "Register table overwrite is only supported for internal Polaris catalogs");
      } finally {
        resolvingFileIO.deleteFile(fileLocation);
      }
    }
  }

  /**
   * Verify that a table with commit history can be handed off from a retired catalog to a new
   * catalog sharing the same storage configuration and base location, preserving table UUID,
   * snapshots, history, and schemas, and allowing subsequent commits whose parent is the source
   * table's last snapshot.
   */
  @Test
  public void testRegisterTableHandoffToNewCatalog() throws IOException {
    Namespace ns = Namespace.of("ns_handoff");
    restCatalog.createNamespace(ns);

    TableIdentifier ident = TableIdentifier.of(ns, "handoff_table");
    Table source = restCatalog.createTable(ident, SCHEMA);
    source.newFastAppend().appendFile(FILE_A).commit();
    source.newFastAppend().appendFile(FILE_B).commit();

    String metadataFileLocation =
        ((BaseTable) source).operations().current().metadataFileLocation();
    UUID sourceUuid = source.uuid();
    var sourceCurrentSnapshot = source.currentSnapshot();
    var sourceSnapshots = source.snapshots();
    var sourceHistory = source.history();
    var sourceSchemas = source.schemas();

    Catalog sourceCatalog = managementApi.getCatalog(currentCatalogName);
    String newCatalogName = client.newEntityName("handoff_target");
    Catalog targetCatalog =
        PolarisCatalog.builder()
            .setType(sourceCatalog.getType())
            .setName(newCatalogName)
            .setProperties(sourceCatalog.getProperties())
            .setStorageConfigInfo(sourceCatalog.getStorageConfigInfo())
            .build();

    // Retire the source catalog: drop table without purge, drop namespace, drop catalog
    assertThat(restCatalog.dropTable(ident, false)).isTrue();
    assertThat(restCatalog.dropNamespace(ns)).isTrue();
    managementApi.dropCatalog(currentCatalogName);

    // Create the new catalog with the source catalog's storage config and register the table
    createPolarisCatalog(targetCatalog);
    makeAdmin(principalRoleName, targetCatalog);

    try (RESTCatalog targetRestCatalog =
        IcebergHelper.restCatalog(endpoints, newCatalogName, restCatalogConfig, principalToken)) {
      targetRestCatalog.createNamespace(ns);
      Table registered = targetRestCatalog.registerTable(ident, metadataFileLocation);

      assertThat(registered.uuid()).isEqualTo(sourceUuid);
      assertThat(registered.currentSnapshot()).isEqualTo(sourceCurrentSnapshot);
      assertThat(registered.snapshots()).containsExactlyElementsOf(sourceSnapshots);
      assertThat(registered.history()).isEqualTo(sourceHistory);
      assertThat(registered.schemas().keySet()).isEqualTo(sourceSchemas.keySet());
      sourceSchemas.forEach((schemaId, expectedSchema) -> {
        Schema actualSchema = registered.schemas().get(schemaId);
        assertThat(actualSchema).isNotNull();
        assertThat(actualSchema.sameSchema(expectedSchema)).isTrue();
      });

      registered.newFastAppend().appendFile(FILE_C).commit();
      assertThat(registered.currentSnapshot().parentId())
          .isEqualTo(sourceCurrentSnapshot.snapshotId());
    }
  }

  /**
   * Create an INTERNAL catalog. Register a table WITH access delegation and verify that the
   * registerTable response contains vended credentials (when supported by the storage type).
   */
  @RestCatalogConfig({"header.X-Iceberg-Access-Delegation", "vended-credentials"})
  @Test
  public void testRegisterTableWithAccessDelegation() {
    Namespace ns1 = Namespace.of("ns1");
    restCatalog.createNamespace(ns1);
    TableMetadata tableMetadata =
        TableMetadata.newTableMetadata(
            new Schema(List.of(Types.NestedField.required(1, "col1", new Types.StringType()))),
            PartitionSpec.unpartitioned(),
            catalogBaseLocation + "/ns1/my_table",
            Map.of());
    try (ResolvingFileIO resolvingFileIO = new ResolvingFileIO()) {
      initializeClientFileIO(resolvingFileIO);
      resolvingFileIO.setConf(new Configuration());
      String fileLocation = catalogBaseLocation + "/ns1/my_table/metadata/v1.metadata.json";
      TableMetadataParser.write(tableMetadata, resolvingFileIO.newOutputFile(fileLocation));
      try {
        LoadTableResponse registerResponse =
            catalogApi.registerTableWithAccessDelegation(
                currentCatalogName, ns1, "my_table", fileLocation, false);

        assertThat(registerResponse).isNotNull();
        assertThat(registerResponse.tableMetadata()).isNotNull();
        assertThat(registerResponse.tableMetadata().location()).isEqualTo(tableMetadata.location());
        assertThat(registerResponse.metadataLocation()).isEqualTo(fileLocation);

        if (vendsCredentials()) {
          assertThat(registerResponse.credentials())
              .as("Cloud storage should vend credentials")
              .isNotEmpty();
        }
      } finally {
        resolvingFileIO.deleteFile(fileLocation);
      }
    }
  }

  /**
   * Create an EXTERNAL catalog with credential vending enabled. Register a table WITH access
   * delegation and verify that the registerTable response contains vended credentials (when
   * supported by the storage type).
   */
  @CatalogConfig(
      value = Catalog.TypeEnum.EXTERNAL,
      properties = {"polaris.config.enable.credential.vending", "true"})
  @RestCatalogConfig({"header.X-Iceberg-Access-Delegation", "vended-credentials"})
  @Test
  public void testRegisterTableWithAccessDelegationForExternalCatalog() {
    Namespace ns1 = Namespace.of("ns1");
    restCatalog.createNamespace(ns1);
    TableMetadata tableMetadata =
        TableMetadata.newTableMetadata(
            new Schema(List.of(Types.NestedField.required(1, "col1", new Types.StringType()))),
            PartitionSpec.unpartitioned(),
            externalCatalogBaseLocation + "/ns1/my_table",
            Map.of());
    try (ResolvingFileIO resolvingFileIO = new ResolvingFileIO()) {
      initializeClientFileIO(resolvingFileIO);
      resolvingFileIO.setConf(new Configuration());
      String fileLocation = externalCatalogBaseLocation + "/ns1/my_table/metadata/v1.metadata.json";
      TableMetadataParser.write(tableMetadata, resolvingFileIO.newOutputFile(fileLocation));
      try {
        LoadTableResponse registerResponse =
            catalogApi.registerTableWithAccessDelegation(
                currentCatalogName, ns1, "my_table", fileLocation, false);

        assertThat(registerResponse).isNotNull();
        assertThat(registerResponse.tableMetadata()).isNotNull();
        assertThat(registerResponse.tableMetadata().location()).isEqualTo(tableMetadata.location());
        assertThat(registerResponse.metadataLocation()).isEqualTo(fileLocation);

        if (vendsCredentials()) {
          assertThat(registerResponse.credentials())
              .as("Cloud storage should vend credentials")
              .isNotEmpty();
        }
      } finally {
        resolvingFileIO.deleteFile(fileLocation);
      }
    }
  }

  /**
   * Create an EXTERNAL catalog. The test configuration, by default, disables access delegation for
   * EXTERNAL catalogs, so try to register a table with the REST client configured to try to fetch
   * vended credentials. Expect an IllegalArgumentException (HTTP 400 Bad Request).
   */
  @CatalogConfig(Catalog.TypeEnum.EXTERNAL)
  @RestCatalogConfig({"header.X-Iceberg-Access-Delegation", "vended-credentials"})
  @Test
  public void testRegisterTableWithAccessDelegationForExternalCatalogWithConfigDisabled() {
    Namespace ns1 = Namespace.of("ns1");
    restCatalog.createNamespace(ns1);
    TableMetadata tableMetadata =
        TableMetadata.newTableMetadata(
            new Schema(List.of(Types.NestedField.required(1, "col1", new Types.StringType()))),
            PartitionSpec.unpartitioned(),
            externalCatalogBaseLocation + "/ns1/my_table",
            Map.of());
    try (ResolvingFileIO resolvingFileIO = new ResolvingFileIO()) {
      initializeClientFileIO(resolvingFileIO);
      resolvingFileIO.setConf(new Configuration());
      String fileLocation = externalCatalogBaseLocation + "/ns1/my_table/metadata/v1.metadata.json";
      TableMetadataParser.write(tableMetadata, resolvingFileIO.newOutputFile(fileLocation));
      try {
        assertThatThrownBy(() ->
                restCatalog.registerTable(TableIdentifier.of(ns1, "my_table"), fileLocation, false))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("is not enabled for this external catalog")
            .hasMessageContaining(
                FeatureConfiguration.ALLOW_EXTERNAL_CATALOG_CREDENTIAL_VENDING.catalogConfig());
      } finally {
        resolvingFileIO.deleteFile(fileLocation);
      }
    }
  }

  /**
   * Create an INTERNAL catalog. Register a table WITH access delegation + overwrite and verify that
   * the registerTable response contains vended credentials (when supported by the storage type).
   */
  @RestCatalogConfig({"header.X-Iceberg-Access-Delegation", "vended-credentials"})
  @Test
  public void testRegisterTableOverwriteWithAccessDelegation() {
    Namespace ns1 = Namespace.of("ns1");
    restCatalog.createNamespace(ns1);

    // Create a source table and capture its metadata location
    TableIdentifier tableIdentifier = TableIdentifier.of(ns1, "tbl1");
    Table source = restCatalog.createTable(tableIdentifier, SCHEMA);
    assertThat(source.location()).isNotNull();
    TableMetadata tableMetadata = ((BaseTable) source).operations().current();
    String currentMetadataLocation =
        ((BaseTable) source).operations().current().metadataFileLocation();
    String metadataDir =
        currentMetadataLocation.substring(0, currentMetadataLocation.lastIndexOf('/') + 1);
    String newMetadataLocation = metadataDir + "overwrite-v1.metadata.json";

    try (ResolvingFileIO resolvingFileIO = new ResolvingFileIO()) {
      initializeClientFileIO(resolvingFileIO);
      resolvingFileIO.setConf(new Configuration());

      // Write a new metadata file (re-using the current metadata contents)
      TableMetadataParser.write(
          ((BaseTable) source).operations().current(),
          resolvingFileIO.newOutputFile(newMetadataLocation));

      try {

        LoadTableResponse registerResponse =
            catalogApi.registerTableWithAccessDelegation(
                currentCatalogName, ns1, "tbl1", tableMetadata.metadataFileLocation(), true);

        assertThat(registerResponse).isNotNull();
        assertThat(registerResponse.tableMetadata()).isNotNull();
        assertThat(registerResponse.tableMetadata().location()).isEqualTo(tableMetadata.location());
        assertThat(registerResponse.metadataLocation())
            .isEqualTo(tableMetadata.metadataFileLocation());

        if (vendsCredentials()) {
          assertThat(registerResponse.credentials())
              .as("Cloud storage should vend credentials")
              .isNotEmpty();
        }

      } finally {
        // Clean up the old metadata file
        resolvingFileIO.deleteFile(currentMetadataLocation);
      }
    }
  }

  /**
   * Create an EXTERNAL catalog. Try to register with overwrite a table and request fetch vended
   * credentials. Expect an IllegalArgumentException (HTTP 400 Bad Request) because overwrite is not
   * enabled for external catalogs.
   */
  @CatalogConfig(Catalog.TypeEnum.EXTERNAL)
  @RestCatalogConfig({"header.X-Iceberg-Access-Delegation", "vended-credentials"})
  @Test
  public void testRegisterTableOverwriteWithAccessDelegationForExternalCatalogForbidden() {
    Namespace ns1 = Namespace.of("ns1");
    restCatalog.createNamespace(ns1);
    TableMetadata tableMetadata =
        TableMetadata.newTableMetadata(
            new Schema(List.of(Types.NestedField.required(1, "col1", new Types.StringType()))),
            PartitionSpec.unpartitioned(),
            externalCatalogBaseLocation + "/ns1/my_table",
            Map.of());
    try (ResolvingFileIO resolvingFileIO = new ResolvingFileIO()) {
      initializeClientFileIO(resolvingFileIO);
      resolvingFileIO.setConf(new Configuration());
      String fileLocation = externalCatalogBaseLocation + "/ns1/my_table/metadata/v1.metadata.json";
      TableMetadataParser.write(tableMetadata, resolvingFileIO.newOutputFile(fileLocation));
      try {
        assertThatThrownBy(() ->
                restCatalog.registerTable(TableIdentifier.of(ns1, "my_table"), fileLocation, true))
            .isInstanceOf(BadRequestException.class)
            .hasMessageContaining(
                "Register table overwrite is only supported for internal Polaris catalogs");
      } finally {
        resolvingFileIO.deleteFile(fileLocation);
      }
    }
  }

  @Test
  public void testCreateAndLoadTableWithReturnedEtag() {
    Namespace ns1 = Namespace.of("ns1");
    restCatalog.createNamespace(ns1);
    TableMetadata tableMetadata =
        TableMetadata.newTableMetadata(
            new Schema(List.of(Types.NestedField.required(1, "col1", new Types.StringType()))),
            PartitionSpec.unpartitioned(),
            externalCatalogBaseLocation + "/ns1/my_table",
            Map.of());
    try (ResolvingFileIO resolvingFileIO = new ResolvingFileIO()) {
      initializeClientFileIO(resolvingFileIO);
      resolvingFileIO.setConf(new Configuration());
      String fileLocation = externalCatalogBaseLocation + "/ns1/my_table/metadata/v1.metadata.json";
      TableMetadataParser.write(tableMetadata, resolvingFileIO.newOutputFile(fileLocation));

      Invocation createInvocation =
          catalogApi
              .request("v1/" + currentCatalogName + "/namespaces/ns1/tables")
              .buildPost(
                  Entity.json(
                      CreateTableRequest.builder()
                          .withName("my_etagged_table")
                          .withLocation(tableMetadata.location())
                          .withPartitionSpec(tableMetadata.spec())
                          .withSchema(tableMetadata.schema())
                          .withWriteOrder(tableMetadata.sortOrder())
                          .build()));
      try (Response createResponse = createInvocation.invoke()) {
        assertThat(createResponse.getHeaders()).containsKey(HttpHeaders.ETAG);
        String etag = createResponse.getHeaders().getFirst(HttpHeaders.ETAG).toString();

        Invocation etaggedInvocation =
            catalogApi
                .request("v1/" + currentCatalogName + "/namespaces/ns1/tables/my_etagged_table")
                .header(HttpHeaders.IF_NONE_MATCH, etag)
                .build("GET");

        try (Response etaggedLoadTable = etaggedInvocation.invoke()) {
          assertThat(etaggedLoadTable.getStatus())
              .isEqualTo(Response.Status.NOT_MODIFIED.getStatusCode());
        }
      } finally {
        resolvingFileIO.deleteFile(fileLocation);
      }
    }
  }

  @Test
  public void testSendMetricsReport() {
    restCatalog.createNamespace(Namespace.of("ns1"));
    restCatalog.buildTable(TableIdentifier.of(Namespace.of("ns1"), "tbl1"), SCHEMA).create();

    ScanReport scanReport =
        ImmutableScanReport.builder()
            .tableName("tbl1")
            .schemaId(4)
            .addProjectedFieldIds(1, 2, 3)
            .addProjectedFieldNames("c1", "c2", "c3")
            .snapshotId(23L)
            .filter(Expressions.alwaysTrue())
            .scanMetrics(ScanMetricsResult.fromScanMetrics(ScanMetrics.noop()))
            .build();
    Invocation.Builder metricEndpoint =
        catalogApi.request(
            "v1/{cat}/namespaces/ns1/tables/tbl1/metrics", Map.of("cat", currentCatalogName));
    try (Response response =
        metricEndpoint.post(Entity.json(ReportMetricsRequest.of(scanReport)))) {
      assertThat(response).returns(Response.Status.NO_CONTENT.getStatusCode(), Response::getStatus);
    }
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      value = {
        "POST|plan|{}",
        "GET|plan/plan-1|",
        "DELETE|plan/plan-1|",
        "POST|tasks|{\"plan-task\": \"task-1\"}"
      })
  public void testScanPlanningEndpointsNotImplemented(String method, String path, String body) {
    restCatalog.createNamespace(Namespace.of("ns1"));
    restCatalog.buildTable(TableIdentifier.of(Namespace.of("ns1"), "tbl1"), SCHEMA).create();
    Invocation.Builder endpoint =
        catalogApi.request(
            "v1/{cat}/namespaces/ns1/tables/tbl1/" + path, Map.of("cat", currentCatalogName));
    try (Response response =
        body == null ? endpoint.method(method) : endpoint.method(method, Entity.json(body))) {
      assertThat(response)
          .returns(Response.Status.NOT_IMPLEMENTED.getStatusCode(), Response::getStatus);
    }
  }

  @Test
  public void testSendNotificationInternalCatalog() {
    Map<String, String> payload =
        ImmutableMap.<String, String>builder()
            .put("table-name", "tbl1")
            .put("timestamps", "" + System.currentTimeMillis())
            .put("table-uuid", UUID.randomUUID().toString())
            .put("metadata-location", "s3://my-bucket/path/to/metadata.json")
            .build();
    restCatalog.createNamespace(Namespace.of("ns1"));
    Invocation.Builder notificationEndpoint =
        catalogApi.request(
            "v1/{cat}/namespaces/ns1/tables/tbl1/notifications", Map.of("cat", currentCatalogName));
    try (Response response =
        notificationEndpoint.post(
            Entity.json(Map.of("notification-type", "CREATE", "payload", payload)))) {
      assertThat(response)
          .returns(Response.Status.BAD_REQUEST.getStatusCode(), Response::getStatus)
          .extracting(r -> r.readEntity(ErrorResponse.class))
          .returns("Cannot update internal catalog via notifications", ErrorResponse::message);
    }

    // NotificationType.VALIDATE should also surface the same error.
    try (Response response =
        notificationEndpoint.post(
            Entity.json(Map.of("notification-type", "VALIDATE", "payload", payload)))) {
      assertThat(response)
          .returns(Response.Status.BAD_REQUEST.getStatusCode(), Response::getStatus)
          .extracting(r -> r.readEntity(ErrorResponse.class))
          .returns("Cannot update internal catalog via notifications", ErrorResponse::message);
    }
  }

  // Test copied from iceberg/core/src/test/java/org/apache/iceberg/rest/TestRESTCatalog.java
  // TODO: If TestRESTCatalog can be refactored to be more usable as a shared base test class,
  // just inherit these test cases from that instead of copying them here.
  @Test
  public void diffAgainstSingleTable() {
    Namespace namespace = Namespace.of("namespace");
    TableIdentifier identifier = TableIdentifier.of(namespace, "multipleDiffsAgainstSingleTable");

    if (requiresNamespaceCreate()) {
      catalog().createNamespace(namespace);
    }

    Table table = catalog().buildTable(identifier, SCHEMA).create();
    Transaction transaction = table.newTransaction();

    UpdateSchema updateSchema =
        transaction.updateSchema().addColumn("new_col", Types.LongType.get());
    Schema expectedSchema = updateSchema.apply();
    updateSchema.commit();

    UpdatePartitionSpec updateSpec =
        transaction.updateSpec().addField("shard", Expressions.bucket("id", 16));
    PartitionSpec expectedSpec = updateSpec.apply();
    updateSpec.commit();

    TableCommit tableCommit =
        TableCommit.create(
            identifier,
            ((BaseTransaction) transaction).startMetadata(),
            ((BaseTransaction) transaction).currentMetadata());

    restCatalog.commitTransaction(tableCommit);

    Table loaded = catalog().loadTable(identifier);
    assertThat(loaded.schema().asStruct()).isEqualTo(expectedSchema.asStruct());
    assertThat(loaded.spec().fields()).isEqualTo(expectedSpec.fields());
  }

  // Test copied from iceberg/core/src/test/java/org/apache/iceberg/rest/TestRESTCatalog.java
  // TODO: If TestRESTCatalog can be refactored to be more usable as a shared base test class,
  // just inherit these test cases from that instead of copying them here.
  @Test
  public void multipleDiffsAgainstMultipleTables() {
    Namespace namespace = Namespace.of("multiDiffNamespace");
    TableIdentifier identifier1 = TableIdentifier.of(namespace, "multiDiffTable1");
    TableIdentifier identifier2 = TableIdentifier.of(namespace, "multiDiffTable2");

    if (requiresNamespaceCreate()) {
      catalog().createNamespace(namespace);
    }

    Table table1 = catalog().buildTable(identifier1, SCHEMA).create();
    Table table2 = catalog().buildTable(identifier2, SCHEMA).create();
    Transaction t1Transaction = table1.newTransaction();
    Transaction t2Transaction = table2.newTransaction();

    UpdateSchema updateSchema =
        t1Transaction.updateSchema().addColumn("new_col", Types.LongType.get());
    Schema expectedSchema = updateSchema.apply();
    updateSchema.commit();

    UpdateSchema updateSchema2 =
        t2Transaction.updateSchema().addColumn("new_col2", Types.LongType.get());
    Schema expectedSchema2 = updateSchema2.apply();
    updateSchema2.commit();

    TableCommit tableCommit1 =
        TableCommit.create(
            identifier1,
            ((BaseTransaction) t1Transaction).startMetadata(),
            ((BaseTransaction) t1Transaction).currentMetadata());

    TableCommit tableCommit2 =
        TableCommit.create(
            identifier2,
            ((BaseTransaction) t2Transaction).startMetadata(),
            ((BaseTransaction) t2Transaction).currentMetadata());

    restCatalog.commitTransaction(tableCommit1, tableCommit2);

    assertThat(catalog().loadTable(identifier1).schema().asStruct())
        .isEqualTo(expectedSchema.asStruct());

    assertThat(catalog().loadTable(identifier2).schema().asStruct())
        .isEqualTo(expectedSchema2.asStruct());
  }

  // Test copied from iceberg/core/src/test/java/org/apache/iceberg/rest/TestRESTCatalog.java
  // TODO: If TestRESTCatalog can be refactored to be more usable as a shared base test class,
  // just inherit these test cases from that instead of copying them here.
  @Test
  public void multipleDiffsAgainstMultipleTablesLastFails() {
    Namespace namespace = Namespace.of("multiDiffNamespace");
    TableIdentifier identifier1 = TableIdentifier.of(namespace, "multiDiffTable1");
    TableIdentifier identifier2 = TableIdentifier.of(namespace, "multiDiffTable2");

    if (requiresNamespaceCreate()) {
      catalog().createNamespace(namespace);
    }

    catalog().createTable(identifier1, SCHEMA);
    catalog().createTable(identifier2, SCHEMA);

    Table table1 = catalog().loadTable(identifier1);
    Table table2 = catalog().loadTable(identifier2);
    Schema originalSchemaOne = table1.schema();

    Transaction t1Transaction = catalog().loadTable(identifier1).newTransaction();
    t1Transaction.updateSchema().addColumn("new_col1", Types.LongType.get()).commit();

    Transaction t2Transaction = catalog().loadTable(identifier2).newTransaction();
    t2Transaction.updateSchema().renameColumn("data", "new-column").commit();

    // delete the column that is being renamed in the above TX to cause a conflict
    table2.updateSchema().deleteColumn("data").commit();
    Schema updatedSchemaTwo = table2.schema();

    TableCommit tableCommit1 =
        TableCommit.create(
            identifier1,
            ((BaseTransaction) t1Transaction).startMetadata(),
            ((BaseTransaction) t1Transaction).currentMetadata());

    TableCommit tableCommit2 =
        TableCommit.create(
            identifier2,
            ((BaseTransaction) t2Transaction).startMetadata(),
            ((BaseTransaction) t2Transaction).currentMetadata());

    assertThatThrownBy(() -> restCatalog.commitTransaction(tableCommit1, tableCommit2))
        .isInstanceOf(CommitFailedException.class)
        .hasMessageContaining("Requirement failed: current schema changed: expected id 0 != 1");

    Schema schema1 = catalog().loadTable(identifier1).schema();
    assertThat(schema1.asStruct()).isEqualTo(originalSchemaOne.asStruct());

    Schema schema2 = catalog().loadTable(identifier2).schema();
    assertThat(schema2.asStruct()).isEqualTo(updatedSchemaTwo.asStruct());
    assertThat(schema2.findField("data")).isNull();
    assertThat(schema2.findField("new-column")).isNull();
    assertThat(schema2.columns()).hasSize(1);
  }

  /**
   * With {@code write.metadata.delete-after-commit.enabled=true}, old metadata files evicted from
   * the metadata log must NOT be deleted while a multi-table transaction is in flight: if a later
   * table in the transaction fails, the catalog rolls back to metadata pointers that must still
   * resolve to existing files.
   */
  @Test
  public void testCommitTransactionDoesNotDeleteOldMetadataFilesOnFailure() {
    Namespace namespace = Namespace.of("txnMetadataRetainNs");
    TableIdentifier identifier1 = TableIdentifier.of(namespace, "txnMetadataRetainTable1");
    TableIdentifier identifier2 = TableIdentifier.of(namespace, "txnMetadataRetainTable2");

    if (requiresNamespaceCreate()) {
      catalog().createNamespace(namespace);
    }

    // Keep only one previous metadata version, so every commit makes the oldest metadata file a
    // deletion candidate.
    Map<String, String> deleteAfterCommitProps =
        Map.of(
            TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "true",
            TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "1");

    catalog().buildTable(identifier1, SCHEMA).withProperties(deleteAfterCommitProps).create();
    Table table2 =
        catalog().buildTable(identifier2, SCHEMA).withProperties(deleteAfterCommitProps).create();

    // Move table1 from v1 to v2 so the single previous-versions slot is filled with v1.
    catalog()
        .loadTable(identifier1)
        .updateSchema()
        .addColumn("extra_col", Types.LongType.get())
        .commit();

    // Capture all metadata file locations of table1 before the failing transaction (v2 + v1).
    TableMetadata preTxnMetadata =
        ((BaseTable) catalog().loadTable(identifier1)).operations().current();
    List<String> preTxnMetadataLocations =
        Stream.concat(
                Stream.of(preTxnMetadata.metadataFileLocation()),
                preTxnMetadata.previousFiles().stream().map(TableMetadata.MetadataLogEntry::file))
            .toList();
    assertThat(preTxnMetadataLocations).hasSizeGreaterThanOrEqualTo(2);

    // Transaction: a benign update on table1 (would evict v1 from the metadata log) and a
    // conflicting update on table2 that makes the transaction fail as a whole.
    Transaction t1Transaction = catalog().loadTable(identifier1).newTransaction();
    t1Transaction.updateSchema().addColumn("new_col1", Types.LongType.get()).commit();

    Transaction t2Transaction = catalog().loadTable(identifier2).newTransaction();
    t2Transaction.updateSchema().renameColumn("data", "new-column").commit();

    // delete the column that is being renamed in the above TX to cause a conflict
    table2.updateSchema().deleteColumn("data").commit();

    TableCommit tableCommit1 =
        TableCommit.create(
            identifier1,
            ((BaseTransaction) t1Transaction).startMetadata(),
            ((BaseTransaction) t1Transaction).currentMetadata());
    TableCommit tableCommit2 =
        TableCommit.create(
            identifier2,
            ((BaseTransaction) t2Transaction).startMetadata(),
            ((BaseTransaction) t2Transaction).currentMetadata());

    assertThatThrownBy(() -> restCatalog.commitTransaction(tableCommit1, tableCommit2))
        .isInstanceOf(CommitFailedException.class);

    // The transaction failed, so every metadata file that existed before it must still exist.
    try (ResolvingFileIO resolvingFileIO = new ResolvingFileIO()) {
      initializeClientFileIO(resolvingFileIO);
      resolvingFileIO.setConf(new Configuration());
      for (String location : preTxnMetadataLocations) {
        assertThat(resolvingFileIO.newInputFile(location).exists())
            .as("Metadata file %s must not be deleted by a failed transaction", location)
            .isTrue();
      }
    }
  }

  /**
   * Positive counterpart of {@link #testCommitTransactionDoesNotDeleteOldMetadataFilesOnFailure}:
   * once a multi-table transaction commits successfully, metadata files evicted from the metadata
   * log are deleted (deferred until after the atomic commit).
   */
  @Test
  public void testCommitTransactionDeletesOldMetadataFilesAfterSuccess() {
    Namespace namespace = Namespace.of("txnMetadataDeleteNs");
    TableIdentifier identifier1 = TableIdentifier.of(namespace, "txnMetadataDeleteTable1");
    TableIdentifier identifier2 = TableIdentifier.of(namespace, "txnMetadataDeleteTable2");

    if (requiresNamespaceCreate()) {
      catalog().createNamespace(namespace);
    }

    Map<String, String> deleteAfterCommitProps =
        Map.of(
            TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "true",
            TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "1");

    catalog().buildTable(identifier1, SCHEMA).withProperties(deleteAfterCommitProps).create();
    catalog().buildTable(identifier2, SCHEMA).withProperties(deleteAfterCommitProps).create();

    // Move table1 from v1 to v2; v1 now occupies the single previous-versions slot and will be
    // evicted (and become deletable) by the next commit.
    catalog()
        .loadTable(identifier1)
        .updateSchema()
        .addColumn("extra_col", Types.LongType.get())
        .commit();

    TableMetadata preTxnMetadata =
        ((BaseTable) catalog().loadTable(identifier1)).operations().current();
    assertThat(preTxnMetadata.previousFiles()).isNotEmpty();
    String evictedMetadataLocation = preTxnMetadata.previousFiles().get(0).file();

    Transaction t1Transaction = catalog().loadTable(identifier1).newTransaction();
    t1Transaction.updateSchema().addColumn("new_col1", Types.LongType.get()).commit();

    Transaction t2Transaction = catalog().loadTable(identifier2).newTransaction();
    t2Transaction.updateSchema().addColumn("new_col2", Types.LongType.get()).commit();

    TableCommit tableCommit1 =
        TableCommit.create(
            identifier1,
            ((BaseTransaction) t1Transaction).startMetadata(),
            ((BaseTransaction) t1Transaction).currentMetadata());
    TableCommit tableCommit2 =
        TableCommit.create(
            identifier2,
            ((BaseTransaction) t2Transaction).startMetadata(),
            ((BaseTransaction) t2Transaction).currentMetadata());

    restCatalog.commitTransaction(tableCommit1, tableCommit2);

    TableMetadata postTxnMetadata =
        ((BaseTable) catalog().loadTable(identifier1)).operations().current();

    try (ResolvingFileIO resolvingFileIO = new ResolvingFileIO()) {
      initializeClientFileIO(resolvingFileIO);
      resolvingFileIO.setConf(new Configuration());
      assertThat(resolvingFileIO.newInputFile(evictedMetadataLocation).exists())
          .as(
              "Metadata file %s evicted by the committed transaction must be deleted",
              evictedMetadataLocation)
          .isFalse();
      assertThat(resolvingFileIO.newInputFile(postTxnMetadata.metadataFileLocation()).exists())
          .as("Current metadata file must exist after the committed transaction")
          .isTrue();
    }
  }

  @Test
  public void testMultipleConflictingCommitsToSingleTableInTransaction() {
    Namespace namespace = Namespace.of("ns1");
    TableIdentifier identifier =
        TableIdentifier.of(namespace, "multipleConflictingCommitsAgainstSingleTable");

    if (requiresNamespaceCreate()) {
      catalog().createNamespace(namespace);
    }

    // Start two independent transactions on the same base table.
    Table table = catalog().buildTable(identifier, SCHEMA).create();
    Schema originalSchema = catalog().loadTable(identifier).schema();
    Transaction transaction1 = table.newTransaction();
    Transaction transaction2 = table.newTransaction();

    transaction1.updateSchema().renameColumn("data", "new-column1").commit();
    transaction2.updateSchema().renameColumn("data", "new-column2").commit();

    TableCommit tableCommit1 =
        TableCommit.create(
            identifier,
            ((BaseTransaction) transaction1).startMetadata(),
            ((BaseTransaction) transaction1).currentMetadata());
    TableCommit tableCommit2 =
        TableCommit.create(
            identifier,
            ((BaseTransaction) transaction2).startMetadata(),
            ((BaseTransaction) transaction2).currentMetadata());

    // "Initial" commit requirements will succeed for both commits being based on the original
    // table but should fail the entire transaction on the second commit.
    assertThatThrownBy(() -> restCatalog.commitTransaction(tableCommit1, tableCommit2))
        .isInstanceOf(CommitFailedException.class);

    // If an implementation validates all UpdateRequirements up-front, then it might pass
    // tests where the UpdateRequirement fails up-front without being atomic. Here we can
    // catch such scenarios where update requirements appear to be fine up-front but will
    // fail when trying to commit the second update, and verify that nothing was actually
    // committed in the end.
    Schema latestCommittedSchema = catalog().loadTable(identifier).schema();
    assertThat(latestCommittedSchema.asStruct()).isEqualTo(originalSchema.asStruct());
  }

  @Test
  public void testCoalescedConflictOnOneTableRollsBackEntireTransaction() {
    Namespace namespace = Namespace.of("coalescingAtomicNs");
    TableIdentifier goodId = TableIdentifier.of(namespace, "goodTable");
    TableIdentifier conflictId = TableIdentifier.of(namespace, "conflictTable");

    if (requiresNamespaceCreate()) {
      catalog().createNamespace(namespace);
    }

    catalog().createTable(goodId, SCHEMA);
    catalog().createTable(conflictId, SCHEMA);

    Schema originalGoodSchema = catalog().loadTable(goodId).schema();
    Schema originalConflictSchema = catalog().loadTable(conflictId).schema();

    // goodTable: a single non-conflicting schema change
    Transaction goodTx = catalog().loadTable(goodId).newTransaction();
    goodTx.updateSchema().addColumn("new_col", Types.LongType.get()).commit();

    // conflictTable: two independent transactions that both rename the same column,
    // producing two TableCommits for the same table. The first rename succeeds,
    // but the second conflicts because the schema has already changed.
    Table conflictTable = catalog().loadTable(conflictId);
    Transaction conflictTx1 = conflictTable.newTransaction();
    Transaction conflictTx2 = conflictTable.newTransaction();
    conflictTx1.updateSchema().renameColumn("data", "renamed-col1").commit();
    conflictTx2.updateSchema().renameColumn("data", "renamed-col2").commit();

    TableCommit goodCommit =
        TableCommit.create(
            goodId,
            ((BaseTransaction) goodTx).startMetadata(),
            ((BaseTransaction) goodTx).currentMetadata());
    TableCommit conflictCommit1 =
        TableCommit.create(
            conflictId,
            ((BaseTransaction) conflictTx1).startMetadata(),
            ((BaseTransaction) conflictTx1).currentMetadata());
    TableCommit conflictCommit2 =
        TableCommit.create(
            conflictId,
            ((BaseTransaction) conflictTx2).startMetadata(),
            ((BaseTransaction) conflictTx2).currentMetadata());

    // The coalescing logic groups conflictCommit1 and conflictCommit2 together.
    // The first rename succeeds, but the second fails requirement validation
    // (schema ID changed). This should fail the entire transaction atomically.
    assertThatThrownBy(
            () -> restCatalog.commitTransaction(goodCommit, conflictCommit1, conflictCommit2))
        .isInstanceOf(CommitFailedException.class);

    // Verify atomicity: neither table should have changed.
    assertThat(catalog().loadTable(goodId).schema().asStruct())
        .isEqualTo(originalGoodSchema.asStruct());
    assertThat(catalog().loadTable(conflictId).schema().asStruct())
        .isEqualTo(originalConflictSchema.asStruct());
  }

  @Test
  public void testMultipleNonConflictingUpdatesToSameTableWithSchemaAndProperties() {
    Namespace namespace = Namespace.of("coalescingMixedNs");
    TableIdentifier identifier = TableIdentifier.of(namespace, "coalescingMixedTable");

    if (requiresNamespaceCreate()) {
      catalog().createNamespace(namespace);
    }

    // Use a single Iceberg transaction that performs both a schema change and a property update.
    // This produces a single TableCommit containing multiple metadata updates, verifying
    // that the server correctly handles multiple update types within a single commit request.
    Table table = catalog().buildTable(identifier, SCHEMA).create();
    Transaction transaction = table.newTransaction();

    UpdateSchema updateSchema =
        transaction.updateSchema().addColumn("new_col", Types.LongType.get());
    Schema expectedSchema = updateSchema.apply();
    updateSchema.commit();

    transaction.updateProperties().set("prop-key", "prop-val").commit();

    TableCommit tableCommit =
        TableCommit.create(
            identifier,
            ((BaseTransaction) transaction).startMetadata(),
            ((BaseTransaction) transaction).currentMetadata());

    restCatalog.commitTransaction(tableCommit);

    // Verify both schema and property updates were applied.
    Table loaded = catalog().loadTable(identifier);
    assertThat(loaded.schema().asStruct()).isEqualTo(expectedSchema.asStruct());
    assertThat(loaded.properties()).containsEntry("prop-key", "prop-val");
  }

  @Test
  public void testTableExistsStatus() {
    String tableName = "tbl1";
    Namespace namespace = Namespace.of("ns1");
    TableIdentifier identifier = TableIdentifier.of(namespace, tableName);

    if (requiresNamespaceCreate()) {
      catalog().createNamespace(namespace);
    }

    catalog().buildTable(identifier, SCHEMA).create();

    try (Response response =
        catalogApi
            .request(
                "v1/{cat}/namespaces/{ns}/tables/{table}",
                Map.of("cat", currentCatalogName, "ns", namespace.toString(), "table", tableName))
            .head()) {
      assertThat(response).returns(Response.Status.NO_CONTENT.getStatusCode(), Response::getStatus);
    }
  }

  @Test
  public void testDropTableStatus() {
    String tableName = "tbl1";
    Namespace namespace = Namespace.of("ns1");
    TableIdentifier identifier = TableIdentifier.of(namespace, tableName);

    if (requiresNamespaceCreate()) {
      catalog().createNamespace(namespace);
    }

    catalog().buildTable(identifier, SCHEMA).create();

    try (Response response =
        catalogApi
            .request(
                "v1/{cat}/namespaces/{ns}/tables/{table}",
                Map.of("cat", currentCatalogName, "ns", namespace.toString(), "table", tableName))
            .delete()) {
      assertThat(response).returns(Response.Status.NO_CONTENT.getStatusCode(), Response::getStatus);
    }
  }

  @Test
  public void testCreateAndUpdateViewWithCustomMetadataLocation() {
    TableIdentifier identifier = TableIdentifier.of("custom_metadata", "view");
    catalog().createNamespace(identifier.namespace());
    String metadataPath =
        getStorageConfigInfo().getAllowedLocations().getFirst()
            + "/view-metadata-"
            + UUID.randomUUID();
    var view =
        catalog()
            .buildView(identifier)
            .withSchema(SCHEMA)
            .withDefaultNamespace(identifier.namespace())
            .withQuery("spark", "select 1")
            .withProperty("write.metadata.path", metadataPath)
            .create();
    assertThat(
            URI.create(((BaseView) view).operations().current().metadataFileLocation())
                .resolve("."))
        .isEqualTo(URI.create(metadataPath + "/"));
    String updatedPath = metadataPath + "-updated";
    view.updateProperties().set("write.metadata.path", updatedPath).commit();
    var updated = catalog().loadView(identifier);
    assertThat(
            URI.create(((BaseView) updated).operations().current().metadataFileLocation())
                .resolve("."))
        .isEqualTo(URI.create(updatedPath + "/"));
  }

  @Test
  public void testViewExistsStatus() {
    String tableName = "tbl1";
    String viewName = "view1";
    Namespace namespace = Namespace.of("ns1");
    TableIdentifier identifier = TableIdentifier.of(namespace, tableName);

    if (requiresNamespaceCreate()) {
      catalog().createNamespace(namespace);
    }

    catalog().buildTable(identifier, SCHEMA).create();

    restCatalog
        .buildView(TableIdentifier.of(namespace, viewName))
        .withSchema(SCHEMA)
        .withDefaultNamespace(namespace)
        .withQuery("spark", VIEW_QUERY)
        .create();

    try (Response response =
        catalogApi
            .request(
                "v1/{cat}/namespaces/{ns}/views/{view}",
                Map.of("cat", currentCatalogName, "ns", namespace.toString(), "view", viewName))
            .head()) {
      assertThat(response).returns(Response.Status.NO_CONTENT.getStatusCode(), Response::getStatus);
    }
  }

  @Test
  public void testDropViewStatus() {
    String tableName = "tbl1";
    String viewName = "view1";
    Namespace namespace = Namespace.of("ns1");
    TableIdentifier identifier = TableIdentifier.of(namespace, tableName);

    if (requiresNamespaceCreate()) {
      catalog().createNamespace(namespace);
    }

    catalog().buildTable(identifier, SCHEMA).create();

    restCatalog
        .buildView(TableIdentifier.of(namespace, viewName))
        .withSchema(SCHEMA)
        .withDefaultNamespace(namespace)
        .withQuery("spark", VIEW_QUERY)
        .create();

    try (Response response =
        catalogApi
            .request(
                "v1/{cat}/namespaces/{ns}/views/{view}",
                Map.of("cat", currentCatalogName, "ns", namespace.toString(), "view", viewName))
            .delete()) {
      assertThat(response).returns(Response.Status.NO_CONTENT.getStatusCode(), Response::getStatus);
    }
  }

  @ParameterizedTest
  @CsvSource({"true,false", "false,false", "true,true", "false,true"})
  public void testDropViewWithPurge(boolean purgeViewMetadataOnDrop, boolean customMetadataPath) {
    restCatalog.createNamespace(Namespace.of("ns1"));
    TableIdentifier id = TableIdentifier.of(Namespace.of("ns1"), "view1");
    var builder =
        restCatalog
            .buildView(id)
            .withSchema(SCHEMA)
            .withDefaultNamespace(Namespace.of("ns1"))
            .withQuery("spark", VIEW_QUERY);
    if (customMetadataPath) {
      builder.withProperty(
          "write.metadata.path",
          getStorageConfigInfo().getAllowedLocations().getFirst()
              + "/purge-view-metadata-"
              + UUID.randomUUID());
    }
    builder.create();

    String metadataLocation =
        ((BaseView) restCatalog.loadView(id)).operations().current().metadataFileLocation();

    Catalog catalog = managementApi.getCatalog(currentCatalogName);
    Map<String, String> catalogProps = new HashMap<>(catalog.getProperties().toMap());
    // DROP_WITH_PURGE_ENABLED guards client-requested table purges, not view drops.
    catalogProps.put(FeatureConfiguration.DROP_WITH_PURGE_ENABLED.catalogConfig(), "false");
    catalogProps.put(
        FeatureConfiguration.PURGE_VIEW_METADATA_ON_DROP.catalogConfig(),
        Boolean.toString(purgeViewMetadataOnDrop));
    managementApi.updateCatalog(catalog, catalogProps);

    assertThatCode(() -> restCatalog.dropView(id)).doesNotThrowAnyException();

    assertViewMetadataFileExists(metadataLocation, purgeViewMetadataOnDrop);
  }

  @Test
  public void testDropViewWithDefaultPurgeViewMetadataOnDrop() {
    restCatalog.createNamespace(Namespace.of("ns1"));
    TableIdentifier id = TableIdentifier.of(Namespace.of("ns1"), "view1");
    restCatalog
        .buildView(id)
        .withSchema(SCHEMA)
        .withDefaultNamespace(Namespace.of("ns1"))
        .withQuery("spark", VIEW_QUERY)
        .create();

    Catalog catalog = managementApi.getCatalog(currentCatalogName);
    Map<String, String> catalogProps = new HashMap<>(catalog.getProperties().toMap());
    // Remove the purge related configs so defaults are used.
    catalogProps.remove(FeatureConfiguration.DROP_WITH_PURGE_ENABLED.catalogConfig());
    catalogProps.remove(FeatureConfiguration.PURGE_VIEW_METADATA_ON_DROP.catalogConfig());
    managementApi.updateCatalog(catalog, catalogProps);

    assertThatCode(() -> restCatalog.dropView(id)).doesNotThrowAnyException();
  }

  private enum SiblingKind {
    TABLE("Table"),
    VIEW("View"),
    NAMESPACE("Namespace"),
    GENERIC_TABLE("Generic table");

    private final String displayName;

    SiblingKind(String displayName) {
      this.displayName = displayName;
    }
  }

  static Stream<Arguments> siblingNameConflicts() {
    return Arrays.stream(SiblingKind.values())
        .flatMap(existing ->
            Arrays.stream(SiblingKind.values())
                .filter(requested -> requested != existing)
                .map(requested -> Arguments.of(existing, requested)));
  }

  @ParameterizedTest
  @MethodSource("siblingNameConflicts")
  void testCreateRejectsNameOfDifferentSiblingKind(SiblingKind existing, SiblingKind requested) {
    Namespace parent = Namespace.of("ns1");
    TableIdentifier name = TableIdentifier.of(parent, "clash");
    restCatalog.createNamespace(parent);
    try {
      createSibling(existing, name);
      if (requested == SiblingKind.GENERIC_TABLE) {
        try (Response response =
            genericTableApi
                .request(
                    "polaris/v1/{cat}/namespaces/{ns}/generic-tables",
                    Map.of("cat", currentCatalogName, "ns", "ns1"))
                .post(
                    Entity.json(
                        CreateGenericTableRequest.builder()
                            .setName(name.name())
                            .setFormat("format")
                            .build()))) {
          assertThat(response.getStatus()).isEqualTo(Response.Status.CONFLICT.getStatusCode());
          assertThat(response.readEntity(String.class)).contains(existing.displayName);
        }
      } else {
        assertThatThrownBy(() -> createSibling(requested, name))
            .isInstanceOf(AlreadyExistsException.class)
            .hasMessageContaining("already exists")
            .hasMessageContaining(existing.displayName);
      }
    } finally {
      genericTableApi.purge(currentCatalogName, parent);
    }
  }

  @Test
  void testSameNameUnderDifferentParentIsAllowed() {
    Namespace first = Namespace.of("first");
    Namespace second = Namespace.of("second");
    restCatalog.createNamespace(first);
    restCatalog.createNamespace(second);
    Namespace child = Namespace.of("first", "shared");
    restCatalog.createNamespace(child);

    TableIdentifier table = TableIdentifier.of(second, "shared");
    createSibling(SiblingKind.TABLE, table);
    assertThat(restCatalog.tableExists(table)).isTrue();
    assertThat(restCatalog.namespaceExists(child)).isTrue();
  }

  @ParameterizedTest
  @EnumSource(
      value = SiblingKind.class,
      names = {"TABLE", "VIEW"})
  void testRenameRejectsNamespaceNameInSameParent(SiblingKind kind) {
    Namespace parent = Namespace.of("ns1");
    TableIdentifier source = TableIdentifier.of(parent, "source");
    TableIdentifier target = TableIdentifier.of(parent, "clash");
    restCatalog.createNamespace(parent);
    restCatalog.createNamespace(Namespace.of("ns1", "clash"));
    createSibling(kind, source);

    if (kind == SiblingKind.TABLE) {
      assertThatThrownBy(() -> restCatalog.renameTable(source, target))
          .isInstanceOf(AlreadyExistsException.class)
          .hasMessageContaining("Namespace with same name already exists");
      assertThat(restCatalog.tableExists(source)).isTrue();
    } else {
      assertThatThrownBy(() -> restCatalog.renameView(source, target))
          .isInstanceOf(AlreadyExistsException.class)
          .hasMessageContaining("Namespace with same name already exists");
      assertThat(restCatalog.viewExists(source)).isTrue();
    }
  }

  private void createSibling(SiblingKind kind, TableIdentifier identifier) {
    switch (kind) {
      case TABLE -> restCatalog.buildTable(identifier, SCHEMA).create();
      case VIEW ->
          restCatalog
              .buildView(identifier)
              .withSchema(SCHEMA)
              .withDefaultNamespace(identifier.namespace())
              .withQuery("spark", VIEW_QUERY)
              .create();
      case NAMESPACE -> {
        String[] levels =
            Arrays.copyOf(identifier.namespace().levels(), identifier.namespace().length() + 1);
        levels[levels.length - 1] = identifier.name();
        restCatalog.createNamespace(Namespace.of(levels));
      }
      case GENERIC_TABLE ->
          genericTableApi.createGenericTable(currentCatalogName, identifier, "format", Map.of());
    }
  }

  @Test
  public void testRenameViewStatus() {
    String tableName = "tbl1";
    String viewName = "view1";
    String newViewName = "view2";
    Namespace namespace = Namespace.of("ns1");
    TableIdentifier identifier = TableIdentifier.of(namespace, tableName);

    if (requiresNamespaceCreate()) {
      catalog().createNamespace(namespace);
    }

    catalog().buildTable(identifier, SCHEMA).create();

    restCatalog
        .buildView(TableIdentifier.of(namespace, viewName))
        .withSchema(SCHEMA)
        .withDefaultNamespace(namespace)
        .withQuery("spark", VIEW_QUERY)
        .create();

    Map<String, Object> payload =
        Map.of(
            "source", Map.of("namespace", List.of(namespace.toString()), "name", viewName),
            "destination", Map.of("namespace", List.of(namespace.toString()), "name", newViewName));

    // Perform view rename
    try (Response response =
        catalogApi
            .request("v1/{cat}/views/rename", Map.of("cat", currentCatalogName))
            .post(Entity.json(payload))) {
      assertThat(response).returns(Response.Status.NO_CONTENT.getStatusCode(), Response::getStatus);
    }

    // Original view should no longer exists
    try (Response response =
        catalogApi
            .request(
                "v1/{cat}/namespaces/{ns}/views/{view}",
                Map.of("cat", currentCatalogName, "ns", namespace.toString(), "view", viewName))
            .head()) {
      assertThat(response).returns(NOT_FOUND.getStatusCode(), Response::getStatus);
    }

    // New view should exist
    try (Response response =
        catalogApi
            .request(
                "v1/{cat}/namespaces/{ns}/views/{view}",
                Map.of("cat", currentCatalogName, "ns", namespace.toString(), "view", newViewName))
            .head()) {
      assertThat(response).returns(Response.Status.NO_CONTENT.getStatusCode(), Response::getStatus);
    }
  }

  @Test
  public void testLoadCredentials() {
    String tableName = "tbl1";
    Namespace namespace = Namespace.of("ns1");
    TableIdentifier identifier = TableIdentifier.of(namespace, tableName);

    catalog().createNamespace(namespace);
    catalog().buildTable(identifier, SCHEMA).create();

    try (Response response =
        catalogApi
            .request(
                "v1/{cat}/namespaces/{ns}/tables/{table}/credentials",
                Map.of("cat", currentCatalogName, "ns", namespace.toString(), "table", tableName))
            .head()) {
      assertThat(response).returns(Response.Status.OK.getStatusCode(), Response::getStatus);
    }
  }

  @Test
  public void testCreateGenericTable() {
    Namespace namespace = Namespace.of("ns1");
    restCatalog.createNamespace(namespace);
    TableIdentifier tableIdentifier = TableIdentifier.of(namespace, "tbl1");

    try {
      GenericTable createResponse =
          genericTableApi.createGenericTable(
              currentCatalogName, tableIdentifier, "format", Map.of());
      assertThat(createResponse.getFormat()).isEqualTo("format");
    } finally {
      genericTableApi.purge(currentCatalogName, namespace);
    }
  }

  @Test
  public void testLoadGenericTable() {
    Namespace namespace = Namespace.of("ns1");
    restCatalog.createNamespace(namespace);
    TableIdentifier tableIdentifier = TableIdentifier.of(namespace, "tbl1");

    try {
      genericTableApi.createGenericTable(currentCatalogName, tableIdentifier, "format", Map.of());

      GenericTable loadResponse =
          genericTableApi.getGenericTable(currentCatalogName, tableIdentifier);
      assertThat(loadResponse.getFormat()).isEqualTo("format");

    } finally {
      genericTableApi.purge(currentCatalogName, namespace);
    }
  }

  @Test
  public void testListGenericTables() {
    Namespace namespace = Namespace.of("ns1");
    restCatalog.createNamespace(namespace);
    TableIdentifier tableIdentifier1 = TableIdentifier.of(namespace, "tbl1");
    TableIdentifier tableIdentifier2 = TableIdentifier.of(namespace, "tbl2");

    try {
      genericTableApi.createGenericTable(currentCatalogName, tableIdentifier1, "format", Map.of());
      genericTableApi.createGenericTable(currentCatalogName, tableIdentifier2, "format", Map.of());

      List<TableIdentifier> identifiers =
          genericTableApi.listGenericTables(currentCatalogName, namespace);

      assertThat(identifiers).hasSize(2);
      assertThat(identifiers).containsExactlyInAnyOrder(tableIdentifier1, tableIdentifier2);
    } finally {
      genericTableApi.purge(currentCatalogName, namespace);
    }
  }

  @Test
  public void testDropGenericTable() {
    Namespace namespace = Namespace.of("ns1");
    restCatalog.createNamespace(namespace);
    TableIdentifier tableIdentifier = TableIdentifier.of(namespace, "tbl1");

    try {
      genericTableApi.createGenericTable(currentCatalogName, tableIdentifier, "format", Map.of());

      GenericTable loadResponse =
          genericTableApi.getGenericTable(currentCatalogName, tableIdentifier);
      assertThat(loadResponse.getFormat()).isEqualTo("format");

      genericTableApi.dropGenericTable(currentCatalogName, tableIdentifier);

      assertThatCode(() -> genericTableApi.getGenericTable(currentCatalogName, tableIdentifier))
          .isInstanceOf(ProcessingException.class);

    } finally {
      genericTableApi.purge(currentCatalogName, namespace);
    }
  }

  @Test
  public void testGrantsOnGenericTable() {
    Namespace namespace = Namespace.of("ns1");
    restCatalog.createNamespace(namespace);

    try {
      TableIdentifier tableIdentifier = TableIdentifier.of(namespace, "tbl1");
      genericTableApi.createGenericTable(currentCatalogName, tableIdentifier, "format", Map.of());

      managementApi.createCatalogRole(currentCatalogName, "catalogrole1");

      List<TableGrant> tableGrants =
          Arrays.stream(TablePrivilege.values())
              .map(p -> {
                return new TableGrant(List.of("ns1"), "tbl1", p, GrantResource.TypeEnum.TABLE);
              })
              .toList();

      tableGrants.forEach(g -> managementApi.addGrant(currentCatalogName, "catalogrole1", g));

      GrantResources grants = managementApi.listGrants(currentCatalogName, "catalogrole1");
      assertThat(grants.getGrants()).containsExactlyInAnyOrderElementsOf(tableGrants);

    } finally {
      genericTableApi.purge(currentCatalogName, namespace);
    }
  }

  @Test
  public void testGrantsOnNonExistingGenericTable() {
    Namespace namespace = Namespace.of("ns1");
    restCatalog.createNamespace(namespace);

    try {
      managementApi.createCatalogRole(currentCatalogName, "catalogrole1");

      Stream<TableGrant> tableGrants =
          Arrays.stream(TablePrivilege.values())
              .map(p -> {
                return new TableGrant(List.of("ns1"), "tbl1", p, GrantResource.TypeEnum.TABLE);
              });

      tableGrants.forEach(g -> {
        try (Response response =
            managementApi
                .request(
                    "v1/catalogs/{cat}/catalog-roles/{role}/grants",
                    Map.of("cat", currentCatalogName, "role", "catalogrole1"))
                .put(Entity.json(g))) {

          assertThat(response.getStatus()).isEqualTo(NOT_FOUND.getStatusCode());
        }
      });
    } finally {
      genericTableApi.purge(currentCatalogName, namespace);
    }
  }

  @Test
  public void testDropNonExistingGenericTable() {
    Namespace namespace = Namespace.of("ns1");
    restCatalog.createNamespace(namespace);
    TableIdentifier tableIdentifier = TableIdentifier.of(namespace, "tbl1");

    try {
      String ns =
          NamespaceUtils.joinNamespace(
              tableIdentifier.namespace(), NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
      try (Response res =
          genericTableApi
              .request(
                  "polaris/v1/{cat}/namespaces/{ns}/generic-tables/{table}",
                  Map.of("cat", currentCatalogName, "table", tableIdentifier.name(), "ns", ns))
              .delete()) {
        assertThat(res.getStatus()).isEqualTo(NOT_FOUND.getStatusCode());
      }
    } finally {
      genericTableApi.purge(currentCatalogName, namespace);
    }
  }

  @Test
  public void testLoadTableWithSnapshots() {
    Namespace namespace = Namespace.of("ns1");
    restCatalog.createNamespace(namespace);
    try {
      TableIdentifier tableIdentifier = TableIdentifier.of(namespace, "tbl1");
      restCatalog.createTable(tableIdentifier, SCHEMA);

      assertThatCode(() -> catalogApi.loadTable(currentCatalogName, tableIdentifier, "ALL"))
          .doesNotThrowAnyException();
      assertThatCode(() -> catalogApi.loadTable(currentCatalogName, tableIdentifier, "all"))
          .doesNotThrowAnyException();
      assertThatCode(() -> catalogApi.loadTable(currentCatalogName, tableIdentifier, "refs"))
          .doesNotThrowAnyException();
      assertThatCode(() -> catalogApi.loadTable(currentCatalogName, tableIdentifier, "REFS"))
          .doesNotThrowAnyException();
      assertThatCode(() -> catalogApi.loadTable(currentCatalogName, tableIdentifier, "not-real"))
          .isInstanceOf(RESTException.class)
          .hasMessageContaining("Unrecognized snapshots")
          .hasMessageContaining("code=" + Response.Status.BAD_REQUEST.getStatusCode());
    } finally {
      genericTableApi.purge(currentCatalogName, namespace);
    }
  }

  @Test
  public void testLoadTableWithRefFiltering() {
    Namespace namespace = Namespace.of("ns1");
    restCatalog.createNamespace(namespace);
    try {
      TableIdentifier tableIdentifier = TableIdentifier.of(namespace, "tbl1");

      restCatalog.createTable(tableIdentifier, SCHEMA);

      Table table = restCatalog.loadTable(tableIdentifier);

      // Create an orphaned snapshot:
      table.newAppend().appendFile(FILE_A).commit();
      long snapshotIdA = table.currentSnapshot().snapshotId();
      table.newAppend().appendFile(FILE_B).commit();
      table.manageSnapshots().setCurrentSnapshot(snapshotIdA).commit();

      var allSnapshots =
          catalogApi
              .loadTable(currentCatalogName, tableIdentifier, "ALL")
              .tableMetadata()
              .snapshots();
      assertThat(allSnapshots).hasSize(2);

      var refsSnapshots =
          catalogApi
              .loadTable(currentCatalogName, tableIdentifier, "REFS")
              .tableMetadata()
              .snapshots();
      assertThat(refsSnapshots).hasSize(1);
      assertThat(refsSnapshots.getFirst().snapshotId()).isEqualTo(snapshotIdA);
    } finally {
      genericTableApi.purge(currentCatalogName, namespace);
    }
  }

  @Test
  public void testCreateGenericTableWithReservedProperty() {
    Namespace namespace = Namespace.of("ns1");
    restCatalog.createNamespace(namespace);
    TableIdentifier tableIdentifier = TableIdentifier.of(namespace, "tbl1");

    String ns =
        NamespaceUtils.joinNamespace(
            tableIdentifier.namespace(), NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    try (Response res =
        genericTableApi
            .request(
                "polaris/v1/{cat}/namespaces/{ns}/generic-tables/",
                Map.of("cat", currentCatalogName, "ns", ns))
            .post(
                Entity.json(
                    CreateGenericTableRequest.builder()
                        .setName(tableIdentifier.name())
                        .setFormat("format")
                        .setDoc("doc")
                        .setProperties(Map.of("polaris.reserved", "true"))
                        .build()))) {
      assertThat(res.getStatus()).isEqualTo(Response.Status.BAD_REQUEST.getStatusCode());
      assertThat(res.readEntity(String.class)).contains("reserved prefix");
    }

    genericTableApi.purge(currentCatalogName, namespace);
  }

  @Test
  public void testCreateNamespaceWithReservedProperty() {
    Namespace namespace = Namespace.of("ns1");
    assertThatCode(
            () -> {
              restCatalog.createNamespace(namespace, ImmutableMap.of("polaris.reserved", "true"));
            })
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("reserved prefix");
  }

  @Test
  public void testUpdateNamespaceWithReservedProperty() {
    Namespace namespace = Namespace.of("ns1");
    restCatalog.createNamespace(namespace, ImmutableMap.of("a", "b"));
    restCatalog.setProperties(namespace, ImmutableMap.of("c", "d"));
    assertThatCode(
            () -> {
              restCatalog.setProperties(namespace, ImmutableMap.of("polaris.reserved", "true"));
            })
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("reserved prefix");
    genericTableApi.purge(currentCatalogName, namespace);
  }

  @Test
  public void testRemoveReservedPropertyFromNamespace() {
    Namespace namespace = Namespace.of("ns1");
    restCatalog.createNamespace(namespace, ImmutableMap.of("a", "b"));
    restCatalog.removeProperties(namespace, Sets.newHashSet("a"));
    assertThatCode(
            () -> {
              restCatalog.removeProperties(namespace, Sets.newHashSet("polaris.reserved"));
            })
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("reserved prefix");
    genericTableApi.purge(currentCatalogName, namespace);
  }

  @Test
  public void testCreateTableWithReservedProperty() {
    Namespace namespace = Namespace.of("ns1");
    restCatalog.createNamespace(namespace);
    TableIdentifier identifier = TableIdentifier.of(namespace, "t1");
    assertThatCode(
            () -> {
              restCatalog.createTable(
                  identifier,
                  SCHEMA,
                  PartitionSpec.unpartitioned(),
                  ImmutableMap.of("polaris.reserved", ""));
            })
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("reserved prefix");
    genericTableApi.purge(currentCatalogName, namespace);
  }

  @Test
  public void testUpdateTableWithReservedProperty() {
    Namespace namespace = Namespace.of("ns1");
    restCatalog.createNamespace(namespace);
    TableIdentifier identifier = TableIdentifier.of(namespace, "t1");
    restCatalog.createTable(identifier, SCHEMA);
    assertThatCode(
            () -> {
              var txn =
                  restCatalog.newReplaceTableTransaction(
                      identifier,
                      SCHEMA,
                      PartitionSpec.unpartitioned(),
                      ImmutableMap.of("polaris.reserved", ""),
                      false);
              txn.commitTransaction();
            })
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("reserved prefix");
    genericTableApi.purge(currentCatalogName, namespace);
  }

  @Test
  public void testLoadTableWithNonMatchingIfNoneMatchHeader() {
    // Create a table first
    Namespace ns1 = Namespace.of("ns1");
    restCatalog.createNamespace(ns1);
    restCatalog
        .buildTable(
            TableIdentifier.of(ns1, "test_table"),
            new Schema(List.of(Types.NestedField.required(1, "col1", Types.StringType.get()))))
        .create();

    // Load table with a non-matching If-None-Match header
    String nonMatchingETag = "W/\"non-matching-etag-value\"";
    Invocation invocation =
        catalogApi
            .request("v1/" + currentCatalogName + "/namespaces/ns1/tables/test_table")
            .header(HttpHeaders.IF_NONE_MATCH, nonMatchingETag)
            .build("GET");

    try (Response response = invocation.invoke()) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
      assertThat(response.getHeaders()).containsKey(HttpHeaders.ETAG);

      LoadTableResponse loadTableResponse = response.readEntity(LoadTableResponse.class);
      assertThat(loadTableResponse).isNotNull();
      assertThat(loadTableResponse.metadataLocation()).isNotNull();
    }
  }

  @Test
  public void testLoadTableWithMultipleIfNoneMatchETags() {
    // Create a table first
    Namespace ns1 = Namespace.of("ns1");
    restCatalog.createNamespace(ns1);
    restCatalog
        .buildTable(
            TableIdentifier.of(ns1, "test_table"),
            new Schema(List.of(Types.NestedField.required(1, "col1", Types.StringType.get()))))
        .create();

    // First, load the table to get the ETag
    Invocation initialInvocation =
        catalogApi
            .request("v1/" + currentCatalogName + "/namespaces/ns1/tables/test_table")
            .build("GET");

    String correctETag;
    try (Response initialResponse = initialInvocation.invoke()) {
      assertThat(initialResponse.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
      assertThat(initialResponse.getHeaders()).containsKey(HttpHeaders.ETAG);
      correctETag = initialResponse.getHeaders().getFirst(HttpHeaders.ETAG).toString();
    }

    // Create multiple ETags, one of which matches
    String wrongETag1 = "W/\"wrong-etag-1\"";
    String wrongETag2 = "W/\"wrong-etag-2\"";
    String multipleETags = wrongETag1 + ", " + correctETag + ", " + wrongETag2;

    // Load the table with multiple ETags
    Invocation etaggedInvocation =
        catalogApi
            .request("v1/" + currentCatalogName + "/namespaces/ns1/tables/test_table")
            .header(HttpHeaders.IF_NONE_MATCH, multipleETags)
            .build("GET");

    try (Response etaggedResponse = etaggedInvocation.invoke()) {
      assertThat(etaggedResponse.getStatus())
          .isEqualTo(Response.Status.NOT_MODIFIED.getStatusCode());
      assertThat(etaggedResponse.hasEntity()).isFalse();
    }
  }

  @Test
  public void testLoadTableWithWildcardIfNoneMatchReturns400() {
    // Create a table first
    Namespace ns1 = Namespace.of("ns1");
    restCatalog.createNamespace(ns1);
    restCatalog
        .buildTable(
            TableIdentifier.of(ns1, "test_table"),
            new Schema(List.of(Types.NestedField.required(1, "col1", Types.StringType.get()))))
        .create();

    // Load table with wildcard If-None-Match header (should be rejected)
    Invocation invocation =
        catalogApi
            .request("v1/" + currentCatalogName + "/namespaces/ns1/tables/test_table")
            .header(HttpHeaders.IF_NONE_MATCH, "*")
            .build("GET");

    try (Response response = invocation.invoke()) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.BAD_REQUEST.getStatusCode());
    }
  }

  @Test
  public void testLoadNonExistentTableWithIfNoneMatch() {
    // Create namespace but not the table
    Namespace ns1 = Namespace.of("ns1");
    restCatalog.createNamespace(ns1);

    // Try to load a non-existent table with If-None-Match header
    String etag = "W/\"some-etag\"";
    Invocation invocation =
        catalogApi
            .request("v1/" + currentCatalogName + "/namespaces/ns1/tables/non_existent_table")
            .header(HttpHeaders.IF_NONE_MATCH, etag)
            .build("GET");

    try (Response response = invocation.invoke()) {
      // Should return 404 Not Found regardless of If-None-Match header
      assertThat(response.getStatus()).isEqualTo(NOT_FOUND.getStatusCode());
    }
  }

  @Test
  public void testETagBehaviorForTableSchemaChanges() {
    Namespace ns1 = Namespace.of("ns1");
    restCatalog.createNamespace(ns1);
    TableIdentifier tableId = TableIdentifier.of(ns1, "test_schema_evolution_table");

    // Create initial table with v1 schema
    Schema v1Schema =
        new Schema(
            List.of(
                Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "name", Types.StringType.get())));
    restCatalog.buildTable(tableId, v1Schema).create();

    // Load table and get v1 ETag
    Invocation v1Invocation =
        catalogApi
            .request(
                "v1/" + currentCatalogName + "/namespaces/ns1/tables/test_schema_evolution_table")
            .build("GET");

    String v1ETag;
    try (Response v1Response = v1Invocation.invoke()) {
      assertThat(v1Response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
      assertThat(v1Response.getHeaders()).containsKey(HttpHeaders.ETAG);
      v1ETag = v1Response.getHeaders().getFirst(HttpHeaders.ETAG).toString();
    }

    // Evolve schema to v2 (add email column)
    restCatalog
        .loadTable(tableId)
        .updateSchema()
        .addColumn("email", Types.StringType.get())
        .commit();

    // Load table and get v2 ETag
    Invocation v2Invocation =
        catalogApi
            .request(
                "v1/" + currentCatalogName + "/namespaces/ns1/tables/test_schema_evolution_table")
            .build("GET");

    String v2ETag;
    try (Response v2Response = v2Invocation.invoke()) {
      assertThat(v2Response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
      assertThat(v2Response.getHeaders()).containsKey(HttpHeaders.ETAG);
      v2ETag = v2Response.getHeaders().getFirst(HttpHeaders.ETAG).toString();
    }

    // Evolve schema to v3 (add age column)
    restCatalog
        .loadTable(tableId)
        .updateSchema()
        .addColumn("age", Types.IntegerType.get())
        .commit();

    // Load table and get v3 ETag
    Invocation v3Invocation =
        catalogApi
            .request(
                "v1/" + currentCatalogName + "/namespaces/ns1/tables/test_schema_evolution_table")
            .build("GET");

    String v3ETag;
    try (Response v3Response = v3Invocation.invoke()) {
      assertThat(v3Response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
      assertThat(v3Response.getHeaders()).containsKey(HttpHeaders.ETAG);
      v3ETag = v3Response.getHeaders().getFirst(HttpHeaders.ETAG).toString();
    }

    // Verify all ETags are different
    assertThat(v1ETag).isNotEqualTo(v2ETag);
    assertThat(v1ETag).isNotEqualTo(v3ETag);
    assertThat(v2ETag).isNotEqualTo(v3ETag);

    // Test If-None-Match with v1 ETag against current v3 table
    Invocation v1EtagTestInvocation =
        catalogApi
            .request(
                "v1/" + currentCatalogName + "/namespaces/ns1/tables/test_schema_evolution_table")
            .header(HttpHeaders.IF_NONE_MATCH, v1ETag)
            .build("GET");

    try (Response v1EtagTestResponse = v1EtagTestInvocation.invoke()) {
      // Should return 200 OK because table has evolved since v1
      assertThat(v1EtagTestResponse.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
      assertThat(v1EtagTestResponse.getHeaders()).containsKey(HttpHeaders.ETAG);

      String currentETag = v1EtagTestResponse.getHeaders().getFirst(HttpHeaders.ETAG).toString();
      assertThat(currentETag).isEqualTo(v3ETag); // Should match current v3 ETag
    }

    // Test with multiple ETags including v1 and v2
    String multipleETags = v1ETag + ", " + v2ETag;
    Invocation multipleEtagsInvocation =
        catalogApi
            .request(
                "v1/" + currentCatalogName + "/namespaces/ns1/tables/test_schema_evolution_table")
            .header(HttpHeaders.IF_NONE_MATCH, multipleETags)
            .build("GET");

    try (Response multipleEtagsResponse = multipleEtagsInvocation.invoke()) {
      // Should return 200 OK because current v3 ETag doesn't match v1 or v2
      assertThat(multipleEtagsResponse.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
    }

    // Test with multiple ETags including v1 and v3
    multipleETags = v1ETag + ", " + v3ETag;
    multipleEtagsInvocation =
        catalogApi
            .request(
                "v1/" + currentCatalogName + "/namespaces/ns1/tables/test_schema_evolution_table")
            .header(HttpHeaders.IF_NONE_MATCH, multipleETags)
            .build("GET");

    try (Response multipleEtagsResponse = multipleEtagsInvocation.invoke()) {
      // Should return 304 Not Modified because ETag matches current v3
      assertThat(multipleEtagsResponse.getStatus())
          .isEqualTo(Response.Status.NOT_MODIFIED.getStatusCode());
      assertThat(multipleEtagsResponse.hasEntity()).isFalse();
    }

    // Test with current v3 ETag
    Invocation currentEtagInvocation =
        catalogApi
            .request(
                "v1/" + currentCatalogName + "/namespaces/ns1/tables/test_schema_evolution_table")
            .header(HttpHeaders.IF_NONE_MATCH, v3ETag)
            .build("GET");

    try (Response currentEtagResponse = currentEtagInvocation.invoke()) {
      // Should return 304 Not Modified because ETag matches current version
      assertThat(currentEtagResponse.getStatus())
          .isEqualTo(Response.Status.NOT_MODIFIED.getStatusCode());
      assertThat(currentEtagResponse.hasEntity()).isFalse();
    }
  }

  @Test
  public void testETagBehaviorForTableDropAndRecreateIntegration() {
    // Integration test equivalent of testETagBehaviorForTableDropAndRecreate unit test
    Namespace ns1 = Namespace.of("ns1");
    restCatalog.createNamespace(ns1);
    TableIdentifier tableId = TableIdentifier.of(ns1, "test_drop_recreate_behavior_table");

    // Create original table
    Schema originalSchema =
        new Schema(
            List.of(
                Types.NestedField.required(1, "original_id", Types.LongType.get()),
                Types.NestedField.optional(2, "original_name", Types.StringType.get())));
    restCatalog.buildTable(tableId, originalSchema).create();

    // Load original table and get ETag
    Invocation originalInvocation =
        catalogApi
            .request(
                "v1/"
                    + currentCatalogName
                    + "/namespaces/ns1/tables/test_drop_recreate_behavior_table")
            .build("GET");

    String originalETag;
    String originalMetadataLocation;
    try (Response originalResponse = originalInvocation.invoke()) {
      assertThat(originalResponse.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
      assertThat(originalResponse.getHeaders()).containsKey(HttpHeaders.ETAG);
      originalETag = originalResponse.getHeaders().getFirst(HttpHeaders.ETAG).toString();

      LoadTableResponse originalLoadResponse = originalResponse.readEntity(LoadTableResponse.class);
      originalMetadataLocation = originalLoadResponse.metadataLocation();
    }

    // Drop the table
    restCatalog.dropTable(tableId);

    // Recreate table with completely different schema
    Schema recreatedSchema =
        new Schema(
            List.of(
                Types.NestedField.required(1, "recreated_uuid", Types.StringType.get()),
                Types.NestedField.optional(2, "recreated_data", Types.StringType.get()),
                Types.NestedField.optional(
                    3, "recreated_timestamp", Types.TimestampType.withoutZone())));
    restCatalog.buildTable(tableId, recreatedSchema).create();

    // Load recreated table and get ETag
    Invocation recreatedInvocation =
        catalogApi
            .request(
                "v1/"
                    + currentCatalogName
                    + "/namespaces/ns1/tables/test_drop_recreate_behavior_table")
            .build("GET");

    String recreatedETag;
    String recreatedMetadataLocation;
    try (Response recreatedResponse = recreatedInvocation.invoke()) {
      assertThat(recreatedResponse.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
      assertThat(recreatedResponse.getHeaders()).containsKey(HttpHeaders.ETAG);
      recreatedETag = recreatedResponse.getHeaders().getFirst(HttpHeaders.ETAG).toString();

      LoadTableResponse recreatedLoadResponse =
          recreatedResponse.readEntity(LoadTableResponse.class);
      recreatedMetadataLocation = recreatedLoadResponse.metadataLocation();
    }

    // Verify ETags and metadata locations are completely different
    assertThat(originalETag).isNotEqualTo(recreatedETag);
    assertThat(originalMetadataLocation).isNotEqualTo(recreatedMetadataLocation);

    // Test If-None-Match with original ETag against recreated table
    Invocation originalEtagTestInvocation =
        catalogApi
            .request(
                "v1/"
                    + currentCatalogName
                    + "/namespaces/ns1/tables/test_drop_recreate_behavior_table")
            .header(HttpHeaders.IF_NONE_MATCH, originalETag)
            .build("GET");

    try (Response originalEtagTestResponse = originalEtagTestInvocation.invoke()) {
      // Should return 200 OK because it's a completely different table
      assertThat(originalEtagTestResponse.getStatus())
          .isEqualTo(Response.Status.OK.getStatusCode());
      assertThat(originalEtagTestResponse.getHeaders()).containsKey(HttpHeaders.ETAG);

      String currentETag =
          originalEtagTestResponse.getHeaders().getFirst(HttpHeaders.ETAG).toString();
      assertThat(currentETag).isEqualTo(recreatedETag); // Should match recreated table ETag

      LoadTableResponse currentLoadResponse =
          originalEtagTestResponse.readEntity(LoadTableResponse.class);

      // Verify we get the recreated table schema (not the original)
      assertThat(currentLoadResponse.tableMetadata().schema().columns()).hasSize(3);
      assertThat(currentLoadResponse.tableMetadata().schema().findField("recreated_uuid"))
          .isNotNull();
      assertThat(currentLoadResponse.tableMetadata().schema().findField("recreated_data"))
          .isNotNull();
      assertThat(currentLoadResponse.tableMetadata().schema().findField("recreated_timestamp"))
          .isNotNull();

      // Verify original schema fields are NOT present
      assertThat(currentLoadResponse.tableMetadata().schema().findField("original_id")).isNull();
      assertThat(currentLoadResponse.tableMetadata().schema().findField("original_name")).isNull();
    }

    // Test with current recreated ETag
    Invocation currentEtagInvocation =
        catalogApi
            .request(
                "v1/"
                    + currentCatalogName
                    + "/namespaces/ns1/tables/test_drop_recreate_behavior_table")
            .header(HttpHeaders.IF_NONE_MATCH, recreatedETag)
            .build("GET");

    try (Response currentEtagResponse = currentEtagInvocation.invoke()) {
      // Should return 304 Not Modified because ETag matches current recreated table
      assertThat(currentEtagResponse.getStatus())
          .isEqualTo(Response.Status.NOT_MODIFIED.getStatusCode());
      assertThat(currentEtagResponse.hasEntity()).isFalse();
    }
  }

  @Test
  public void testETagChangeAfterDMLOperations() {
    // Test that ETags change after DML operations (INSERT, UPDATE, DELETE)
    Namespace ns1 = Namespace.of("ns1");
    restCatalog.createNamespace(ns1);
    TableIdentifier tableId = TableIdentifier.of(ns1, "test_dml_etag_table");

    // Create table with initial schema
    Schema schema =
        new Schema(
            List.of(
                Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "name", Types.StringType.get()),
                Types.NestedField.optional(3, "value", Types.IntegerType.get())));
    restCatalog.buildTable(tableId, schema).create();

    // Load table and get initial ETag (before any data)
    Invocation initialInvocation =
        catalogApi
            .request("v1/" + currentCatalogName + "/namespaces/ns1/tables/test_dml_etag_table")
            .build("GET");

    String initialETag;
    String initialMetadataLocation;
    try (Response initialResponse = initialInvocation.invoke()) {
      assertThat(initialResponse.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
      assertThat(initialResponse.getHeaders()).containsKey(HttpHeaders.ETAG);
      initialETag = initialResponse.getHeaders().getFirst(HttpHeaders.ETAG).toString();

      LoadTableResponse initialLoadResponse = initialResponse.readEntity(LoadTableResponse.class);
      initialMetadataLocation = initialLoadResponse.metadataLocation();
    }

    // Simulate DML operation by creating a new snapshot (append operation)
    Table table = restCatalog.loadTable(tableId);

    // Create a data file and append it (simulating INSERT operation)
    AppendFiles append = table.newAppend();

    // Create a mock data file entry
    DataFile dataFile =
        DataFiles.builder(table.spec())
            .withPath(table.locationProvider().newDataLocation("file1.parquet"))
            .withFileSizeInBytes(1024)
            .withRecordCount(100)
            .build();

    append.appendFile(dataFile);
    append.commit(); // This creates a new snapshot and should change the ETag

    // Load table after DML operation and get new ETag
    Invocation afterDMLInvocation =
        catalogApi
            .request("v1/" + currentCatalogName + "/namespaces/ns1/tables/test_dml_etag_table")
            .build("GET");

    String afterDMLETag;
    String afterDMLMetadataLocation;
    try (Response afterDMLResponse = afterDMLInvocation.invoke()) {
      assertThat(afterDMLResponse.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
      assertThat(afterDMLResponse.getHeaders()).containsKey(HttpHeaders.ETAG);
      afterDMLETag = afterDMLResponse.getHeaders().getFirst(HttpHeaders.ETAG).toString();

      LoadTableResponse afterDMLLoadResponse = afterDMLResponse.readEntity(LoadTableResponse.class);
      afterDMLMetadataLocation = afterDMLLoadResponse.metadataLocation();
    }

    // Verify ETag and metadata location changed after DML operation
    assertThat(initialETag).isNotEqualTo(afterDMLETag);
    assertThat(initialMetadataLocation).isNotEqualTo(afterDMLMetadataLocation);

    // Test If-None-Match with initial ETag after DML operation
    Invocation initialEtagTestInvocation =
        catalogApi
            .request("v1/" + currentCatalogName + "/namespaces/ns1/tables/test_dml_etag_table")
            .header(HttpHeaders.IF_NONE_MATCH, initialETag)
            .build("GET");

    try (Response initialEtagTestResponse = initialEtagTestInvocation.invoke()) {
      // Should return 200 OK because table has new snapshot after DML
      assertThat(initialEtagTestResponse.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
      assertThat(initialEtagTestResponse.getHeaders()).containsKey(HttpHeaders.ETAG);

      String currentETag =
          initialEtagTestResponse.getHeaders().getFirst(HttpHeaders.ETAG).toString();
      assertThat(currentETag).isEqualTo(afterDMLETag); // Should match post-DML ETag
    }
  }

  @Test
  public void testPaginatedListNamespaces() {
    String prefix = "testPaginatedListNamespaces";
    for (int i = 0; i < 20; i++) {
      Namespace namespace = Namespace.of(prefix + i);
      restCatalog.createNamespace(namespace);
    }

    try {
      assertThat(catalogApi.listNamespaces(currentCatalogName, Namespace.empty())).hasSize(20);
      for (var pageSize : List.of(1, 2, 3, 9, 10, 11, 19, 20, 21, 2000)) {
        int total = 0;
        String pageToken = null;
        do {
          ListNamespacesResponse response =
              catalogApi.listNamespaces(
                  currentCatalogName, Namespace.empty(), pageToken, String.valueOf(pageSize));
          assertThat(response.namespaces().size()).isLessThanOrEqualTo(pageSize);
          total += response.namespaces().size();
          pageToken = response.nextPageToken();
        } while (pageToken != null);
        assertThat(total).as("Total paginated results for pageSize = " + pageSize).isEqualTo(20);
      }
    } finally {
      for (int i = 0; i < 20; i++) {
        Namespace namespace = Namespace.of(prefix + i);
        restCatalog.dropNamespace(namespace);
      }
    }
  }

  // Valid url-safe base64 that is not a serialized page token, plain text, and not base64 at all.
  // Client input, so the server must answer 400, not 500.
  @ParameterizedTest
  @ValueSource(strings = {"AAAA", "aGVsbG8gd29ybGQ=", "%%%not-base64%%%"})
  public void testMalformedPageTokenIsBadRequest(String badToken) {
    try (Response response =
        catalogApi
            .request(
                "v1/{cat}/namespaces",
                Map.of("cat", currentCatalogName),
                Map.of("pageToken", badToken, "pageSize", "5"))
            .get()) {
      assertThat(response)
          .returns(Response.Status.BAD_REQUEST.getStatusCode(), Response::getStatus)
          .extracting(r -> r.readEntity(ErrorResponse.class))
          .returns("Invalid page token", ErrorResponse::message);
    }
  }

  @Test
  public void testPaginatedListTables() {
    String prefix = "testPaginatedListTables";
    Namespace namespace = Namespace.of(prefix);
    restCatalog.createNamespace(namespace);
    for (int i = 0; i < 30; i++) {
      restCatalog.createTable(TableIdentifier.of(namespace, prefix + i), SCHEMA);
    }

    try {
      assertThat(catalogApi.listTables(currentCatalogName, namespace)).hasSize(30);
      for (var pageSize : List.of(1, 2, 3, 9, 10, 11, 19, 20, 21, 25, 2000)) {
        int total = 0;
        String pageToken = null;
        do {
          ListTablesResponse response =
              catalogApi.listTables(
                  currentCatalogName, namespace, pageToken, String.valueOf(pageSize));
          assertThat(response.identifiers().size()).isLessThanOrEqualTo(pageSize);
          total += response.identifiers().size();
          pageToken = response.nextPageToken();
        } while (pageToken != null);
        assertThat(total).as("Total paginated results for pageSize = " + pageSize).isEqualTo(30);
      }
    } finally {
      for (int i = 0; i < 30; i++) {
        restCatalog.dropTable(TableIdentifier.of(namespace, prefix + i));
      }
      restCatalog.dropNamespace(namespace);
    }
  }

  @Test
  public void testNonPaginatedListTablesViewNamespaces() {
    Catalog catalog = managementApi.getCatalog(currentCatalogName);
    Map<String, String> catalogProps = new HashMap<>(catalog.getProperties().toMap());
    catalogProps.put(FeatureConfiguration.LIST_PAGINATION_ENABLED.catalogConfig(), "false");
    managementApi.updateCatalog(catalog, catalogProps);

    String prefix = "testNonPaginatedListTablesViewNamespaces";
    Namespace namespace = Namespace.of(prefix);
    restCatalog.createNamespace(namespace);
    for (int i = 0; i < 5; i++) {
      restCatalog.createNamespace(Namespace.of(prefix, "nested-ns" + i));
      restCatalog.createTable(TableIdentifier.of(namespace, "table" + i), SCHEMA);
      restCatalog
          .buildView(TableIdentifier.of(namespace, "view" + i))
          .withSchema(SCHEMA)
          .withDefaultNamespace(namespace)
          .withQuery("spark", VIEW_QUERY)
          .create();
    }

    assertThat(catalogApi.listTables(currentCatalogName, namespace)).hasSize(5);
    // Note: no pagination per feature config
    ListTablesResponse response = catalogApi.listTables(currentCatalogName, namespace, null, "2");
    assertThat(response.identifiers()).hasSize(5);
    assertThat(response.nextPageToken()).isNull();
    response = catalogApi.listTables(currentCatalogName, namespace, "fake-token", null);
    assertThat(response.identifiers()).hasSize(5);
    assertThat(response.nextPageToken()).isNull();

    assertThat(catalogApi.listViews(currentCatalogName, namespace)).hasSize(5);
    response = catalogApi.listViews(currentCatalogName, namespace, null, "2");
    assertThat(response.identifiers()).hasSize(5);
    assertThat(response.nextPageToken()).isNull();
    response = catalogApi.listViews(currentCatalogName, namespace, "fake-token", null);
    assertThat(response.identifiers()).hasSize(5);
    assertThat(response.nextPageToken()).isNull();

    assertThat(catalogApi.listNamespaces(currentCatalogName, namespace)).hasSize(5);
    ListNamespacesResponse nsResponse =
        catalogApi.listNamespaces(currentCatalogName, namespace, null, "2");
    assertThat(nsResponse.namespaces()).hasSize(5);
    assertThat(nsResponse.nextPageToken()).isNull();
    nsResponse = catalogApi.listNamespaces(currentCatalogName, namespace, "fake-token", null);
    assertThat(nsResponse.namespaces()).hasSize(5);
    assertThat(nsResponse.nextPageToken()).isNull();
  }

  @Test
  public void testPaginatedListGenericTables() {
    String prefix = "testPaginatedListGenericTables";
    Namespace namespace = Namespace.of(prefix);
    restCatalog.createNamespace(namespace);
    for (int i = 0; i < 30; i++) {
      genericTableApi.createGenericTable(
          currentCatalogName, TableIdentifier.of(namespace, prefix + i), "format", Map.of());
    }

    try {
      assertThat(genericTableApi.listGenericTables(currentCatalogName, namespace)).hasSize(30);
      for (var pageSize : List.of(1, 2, 3, 9, 10, 11, 19, 20, 21, 25, 2000)) {
        int total = 0;
        String pageToken = null;
        do {
          ListGenericTablesResponse response =
              genericTableApi.listGenericTables(
                  currentCatalogName, namespace, pageToken, String.valueOf(pageSize));
          assertThat(response.getIdentifiers().size()).isLessThanOrEqualTo(pageSize);
          total += response.getIdentifiers().size();
          pageToken = response.getNextPageToken();
        } while (pageToken != null);
        assertThat(total).as("Total paginated results for pageSize = " + pageSize).isEqualTo(30);
      }
    } finally {
      genericTableApi.purge(currentCatalogName, namespace);
    }
  }

  @ParameterizedTest
  @MethodSource("invalidEntityNames")
  public void testCreateNamespaceRejectsInvalidName(String badName) {
    try (Response res =
        catalogApi
            .request("v1/{cat}/namespaces", Map.of("cat", currentCatalogName))
            .post(Entity.json(Map.of("namespace", List.of(badName))))) {
      assertThat(res.getStatus()).isEqualTo(Response.Status.BAD_REQUEST.getStatusCode());
      assertThat(res.readEntity(String.class)).contains("Entity name");
    }
  }

  @ParameterizedTest
  @MethodSource("invalidEntityNames")
  public void testCreateTableRejectsInvalidName(String badName) {
    Namespace ns = Namespace.of("ns_create_table_bad");
    restCatalog.createNamespace(ns);
    try {
      String nsJoined =
          NamespaceUtils.joinNamespace(ns, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
      try (Response res =
          catalogApi
              .request(
                  "v1/{cat}/namespaces/{ns}/tables",
                  Map.of("cat", currentCatalogName, "ns", nsJoined))
              .post(Entity.json(Map.of("name", badName, "schema", SCHEMA)))) {
        assertThat(res.getStatus()).isEqualTo(Response.Status.BAD_REQUEST.getStatusCode());
        assertThat(res.readEntity(String.class)).contains("Entity name");
      }
    } finally {
      catalogApi.purge(currentCatalogName, ns);
    }
  }

  @ParameterizedTest
  @MethodSource("invalidEntityNames")
  public void testRegisterTableRejectsInvalidName(String badName) {
    Namespace ns = Namespace.of("ns_register_bad");
    restCatalog.createNamespace(ns);
    try {
      String nsJoined =
          NamespaceUtils.joinNamespace(ns, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
      try (Response res =
          catalogApi
              .request(
                  "v1/{cat}/namespaces/{ns}/register",
                  Map.of("cat", currentCatalogName, "ns", nsJoined))
              .post(
                  Entity.json(
                      Map.of("name", badName, "metadata-location", "file:/tmp/nowhere.json")))) {
        assertThat(res.getStatus()).isEqualTo(Response.Status.BAD_REQUEST.getStatusCode());
        assertThat(res.readEntity(String.class)).contains("Entity name");
      }
    } finally {
      catalogApi.purge(currentCatalogName, ns);
    }
  }

  @ParameterizedTest
  @MethodSource("invalidEntityNames")
  public void testCreateViewRejectsInvalidName(String badName) {
    Namespace ns = Namespace.of("ns_create_view_bad");
    restCatalog.createNamespace(ns);
    try {
      String nsJoined =
          NamespaceUtils.joinNamespace(ns, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
      Map<String, Object> viewVersion =
          Map.of(
              "version-id",
              1,
              "timestamp-ms",
              0,
              "schema-id",
              0,
              "summary",
              Map.of(),
              "representations",
              List.of(Map.of("type", "sql", "sql", VIEW_QUERY, "dialect", "spark")),
              "default-namespace",
              List.of("ns_create_view_bad"));
      try (Response res =
          catalogApi
              .request(
                  "v1/{cat}/namespaces/{ns}/views",
                  Map.of("cat", currentCatalogName, "ns", nsJoined))
              .post(
                  Entity.json(
                      Map.of("name", badName, "schema", SCHEMA, "view-version", viewVersion)))) {
        assertThat(res.getStatus()).isEqualTo(Response.Status.BAD_REQUEST.getStatusCode());
        assertThat(res.readEntity(String.class)).contains("Entity name");
      }
    } finally {
      catalogApi.purge(currentCatalogName, ns);
    }
  }

  @ParameterizedTest
  @MethodSource("invalidEntityNames")
  public void testRenameTableRejectsInvalidDestinationName(String badName) {
    Namespace ns = Namespace.of("ns_rename_table_bad");
    restCatalog.createNamespace(ns);
    try {
      restCatalog.buildTable(TableIdentifier.of(ns, "src_tbl"), SCHEMA).create();
      try (Response res =
          catalogApi
              .request("v1/{cat}/tables/rename", Map.of("cat", currentCatalogName))
              .post(
                  Entity.json(
                      Map.of(
                          "source", Map.of("namespace", List.of(ns.level(0)), "name", "src_tbl"),
                          "destination",
                              Map.of("namespace", List.of(ns.level(0)), "name", badName))))) {
        assertThat(res.getStatus()).isEqualTo(Response.Status.BAD_REQUEST.getStatusCode());
        assertThat(res.readEntity(String.class)).contains("Entity name");
      }
    } finally {
      catalogApi.purge(currentCatalogName, ns);
    }
  }

  @ParameterizedTest
  @MethodSource("invalidEntityNames")
  public void testRenameViewRejectsInvalidDestinationName(String badName) {
    Namespace ns = Namespace.of("ns_rename_view_bad");
    restCatalog.createNamespace(ns);
    try {
      restCatalog
          .buildView(TableIdentifier.of(ns, "src_view"))
          .withSchema(SCHEMA)
          .withDefaultNamespace(ns)
          .withQuery("spark", VIEW_QUERY)
          .create();
      try (Response res =
          catalogApi
              .request("v1/{cat}/views/rename", Map.of("cat", currentCatalogName))
              .post(
                  Entity.json(
                      Map.of(
                          "source", Map.of("namespace", List.of(ns.level(0)), "name", "src_view"),
                          "destination",
                              Map.of("namespace", List.of(ns.level(0)), "name", badName))))) {
        assertThat(res.getStatus()).isEqualTo(Response.Status.BAD_REQUEST.getStatusCode());
        assertThat(res.readEntity(String.class)).contains("Entity name");
      }
    } finally {
      catalogApi.purge(currentCatalogName, ns);
    }
  }

  @ParameterizedTest
  @MethodSource("invalidEntityNames")
  public void testCreateGenericTableRejectsInvalidName(String badName) {
    Namespace ns = Namespace.of("ns_generic_bad");
    restCatalog.createNamespace(ns);
    try {
      String nsJoined =
          NamespaceUtils.joinNamespace(ns, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
      try (Response res =
          genericTableApi
              .request(
                  "polaris/v1/{cat}/namespaces/{ns}/generic-tables",
                  Map.of("cat", currentCatalogName, "ns", nsJoined))
              .post(
                  Entity.json(
                      CreateGenericTableRequest.builder()
                          .setName(badName)
                          .setFormat("format")
                          .build()))) {
        assertThat(res.getStatus()).isEqualTo(Response.Status.BAD_REQUEST.getStatusCode());
        assertThat(res.readEntity(String.class)).contains("Entity name");
      }
    } finally {
      genericTableApi.purge(currentCatalogName, ns);
    }
  }

  static Stream<String> invalidEntityNames() {
    return Stream.of(
        "bad/name",
        "bad\\name",
        "bad:name",
        "bad*name",
        "bad?name",
        "bad\"name",
        "bad<name",
        "bad>name",
        "bad|name",
        "bad#name",
        "bad\tname",
        "bad\nname",
        "bad\rname",
        "bad\u0001name",
        "bad\u001fname",
        "bad\u007fname",
        "bad\u009fname",
        ".",
        "..",
        " leading",
        "trailing ");
  }

  @Test
  @Disabled("Test is not compatible with REST catalogs")
  @Override
  public void testLoadTableWithMissingMetadataFile(@TempDir Path tempDir) {}

  @Test
  @Disabled("Feature is not implemented yet")
  @Override
  public void createTableInUniqueLocation() {}

  @Test
  @Disabled(
      "Test is not compatible with Polaris: rename-table op does not change the table location")
  @Override
  public void dropAfterRenameDoesntCorruptTable() {}
}
