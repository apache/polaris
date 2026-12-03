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
package org.apache.polaris.service.admin;

import static org.apache.polaris.core.config.FeatureConfiguration.ALLOW_UNSTRUCTURED_TABLE_LOCATION;
import static org.apache.polaris.service.admin.PolarisAuthzTestBase.SCHEMA;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import jakarta.ws.rs.core.Response;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.requests.CreateNamespaceRequest;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.ImmutableCreateViewRequest;
import org.apache.iceberg.rest.requests.RenameTableRequest;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.view.ImmutableSQLViewRepresentation;
import org.apache.iceberg.view.ImmutableViewVersion;
import org.apache.polaris.core.admin.model.Catalog;
import org.apache.polaris.core.admin.model.CatalogProperties;
import org.apache.polaris.core.admin.model.CheckEntityLocationsResponse;
import org.apache.polaris.core.admin.model.CreateCatalogRequest;
import org.apache.polaris.core.admin.model.EntityLocationCheckMode;
import org.apache.polaris.core.admin.model.EntityLocationFinding;
import org.apache.polaris.core.admin.model.EntityLocationFindingReason;
import org.apache.polaris.core.admin.model.FileStorageConfigInfo;
import org.apache.polaris.core.admin.model.StorageConfigInfo;
import org.apache.polaris.core.admin.model.UpdateCatalogRequest;
import org.apache.polaris.core.entity.table.IcebergTableLikeEntity;
import org.apache.polaris.core.rest.NamespaceUtils;
import org.apache.polaris.service.TestServices;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

public class EntityLocationCheckTest {
  private static final String CATALOG = "test-catalog";
  private static final UUID IDEMPOTENCY_KEY = new UUID(116617318654508422L, -7820829973016961092L);
  private static final ImmutableViewVersion VIEW_VERSION =
      ImmutableViewVersion.builder()
          .versionId(1)
          .timestampMillis(System.currentTimeMillis())
          .schemaId(1)
          .defaultNamespace(Namespace.of("src"))
          .addRepresentations(
              ImmutableSQLViewRepresentation.builder()
                  .sql("select * from src.t")
                  .dialect("spark")
                  .build())
          .build();

  @TempDir Path tmpDir;

  private TestServices services;

  @BeforeEach
  void setUp() {
    services = newServices(Map.of());
  }

  /** Creates services with a catalog that allows unstructured locations, and two namespaces. */
  private TestServices newServices(Map<String, Object> extraConfig) {
    Map<String, Object> config = new HashMap<>(extraConfig);
    config.put("ALLOW_INSECURE_STORAGE_TYPES", "true");
    config.put("SUPPORTED_CATALOG_STORAGE_TYPES", List.of("FILE"));
    services = TestServices.builder().config(config).build();
    String catalogLocation = tmpDir.toAbsolutePath().toUri().toString();
    CatalogProperties.Builder properties =
        CatalogProperties.builder()
            .setDefaultBaseLocation(catalogLocation + "/" + CATALOG)
            .putAll(Map.of(ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "true"));
    FileStorageConfigInfo storage =
        FileStorageConfigInfo.builder()
            .setStorageType(StorageConfigInfo.StorageTypeEnum.FILE)
            .setAllowedLocations(List.of(catalogLocation))
            .build();
    Catalog catalog =
        new Catalog(
            Catalog.TypeEnum.INTERNAL,
            CATALOG,
            properties.build(),
            1725487592064L,
            1725487592064L,
            1,
            storage);
    try (Response response =
        services
            .catalogsApi()
            .createCatalog(
                new CreateCatalogRequest(catalog),
                services.realmContext(),
                services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.CREATED.getStatusCode());
    }
    createNamespace(Namespace.of("src"));
    createNamespace(Namespace.of("dst"));
    return services;
  }

  @Test
  void testCompliantEntitiesAreNotReported() {
    createTable("src", "t");

    CheckEntityLocationsResponse response = check(EntityLocationCheckMode.STRUCTURED, null, null);

    assertThat(response.getFindings()).isEmpty();
    assertThat(response.getCheckedEntities()).isEqualTo(1);
    assertThat(response.getEvaluatedAs())
        .isEqualTo(CheckEntityLocationsResponse.EvaluatedAsEnum.STRUCTURED);
    assertThat(response.getNextPageToken()).isNull();
  }

  @Test
  void testTableRenamedAcrossNamespacesIsReportedOnlyAsStructured() {
    createTable("src", "t");
    renameTable(TableIdentifier.of("src", "t"), TableIdentifier.of("dst", "t"));

    // The catalog still allows unstructured locations, so nothing is wrong yet.
    CheckEntityLocationsResponse effective = check(EntityLocationCheckMode.EFFECTIVE, null, null);
    assertThat(effective.getFindings()).isEmpty();
    assertThat(effective.getAllowUnstructuredTableLocation()).isTrue();
    assertThat(effective.getEvaluatedAs())
        .isEqualTo(CheckEntityLocationsResponse.EvaluatedAsEnum.UNSTRUCTURED);

    // Checking as structured shows what would break if the setting were turned off.
    CheckEntityLocationsResponse structured = check(EntityLocationCheckMode.STRUCTURED, null, null);
    assertThat(structured.getAllowUnstructuredTableLocation()).isTrue();
    assertThat(structured.getFindings()).hasSize(1);
    EntityLocationFinding finding = structured.getFindings().get(0);
    assertThat(finding.getNamespace()).containsExactly("dst");
    assertThat(finding.getName()).isEqualTo("t");
    assertThat(finding.getType()).isEqualTo(EntityLocationFinding.TypeEnum.ICEBERG_TABLE);
    assertThat(finding.getReason())
        .isEqualTo(EntityLocationFindingReason.OUTSIDE_NAMESPACE_LOCATION);
    assertThat(finding.getLocations()).hasSize(1);
    assertThat(finding.getLocations().get(0)).contains("/src/t");
    assertThat(finding.getNamespaceLocation()).contains("/dst");

    // Once the setting is off, the effective check reports the same entity.
    setUnstructuredLocations(false);
    CheckEntityLocationsResponse after = check(EntityLocationCheckMode.EFFECTIVE, null, null);
    assertThat(after.getAllowUnstructuredTableLocation()).isFalse();
    assertThat(after.getEvaluatedAs())
        .isEqualTo(CheckEntityLocationsResponse.EvaluatedAsEnum.STRUCTURED);
    assertThat(after.getFindings()).hasSize(1);
    assertThat(after.getFindings().get(0).getName()).isEqualTo("t");
  }

  @Test
  void testWritePathOutsideTableLocationIsReported() {
    String tableLocation = createTable(Namespace.of("src"), "probe", Map.of());
    String namespaceLocation = tableLocation.substring(0, tableLocation.lastIndexOf('/'));
    createTable(
        Namespace.of("src"),
        "t",
        Map.of(
            IcebergTableLikeEntity.USER_SPECIFIED_WRITE_DATA_LOCATION_KEY,
            namespaceLocation + "/elsewhere"));

    List<EntityLocationFinding> findings =
        checkAll(EntityLocationCheckMode.STRUCTURED, null).findings();

    assertThat(findings).hasSize(1);
    assertThat(findings.get(0).getName()).isEqualTo("t");
    assertThat(findings.get(0).getReason())
        .isEqualTo(EntityLocationFindingReason.OUTSIDE_TABLE_LOCATION);
  }

  @Test
  void testViewRenamedAcrossNamespacesIsReported() {
    createView("src", "v");
    renameView(TableIdentifier.of("src", "v"), TableIdentifier.of("dst", "v"));

    List<EntityLocationFinding> findings =
        checkAll(EntityLocationCheckMode.STRUCTURED, null).findings();

    assertThat(findings).hasSize(1);
    assertThat(findings.get(0).getType()).isEqualTo(EntityLocationFinding.TypeEnum.ICEBERG_VIEW);
    assertThat(findings.get(0).getName()).isEqualTo("v");
  }

  @ParameterizedTest
  @CsvSource({"1", "2", "3", "100"})
  void testPagesCoverEveryEntityExactlyOnce(int pageSize) {
    createNamespace(Namespace.of("dst", "child"));
    createNamespace(Namespace.of("empty"));
    createTable("src", "a");
    createTable("src", "b");
    createTable("dst", "c");
    createTable("dst.child", "d");
    renameTable(TableIdentifier.of("src", "a"), TableIdentifier.of("dst", "a"));
    renameTable(TableIdentifier.of("dst", "c"), TableIdentifier.of("src", "c"));

    Walk walk = checkAll(EntityLocationCheckMode.STRUCTURED, pageSize);

    assertThat(walk.checkedEntities()).isEqualTo(4);
    assertThat(walk.findings())
        .extracting(f -> String.join(".", f.getNamespace()) + "." + f.getName())
        .containsExactlyInAnyOrder("dst.a", "src.c");
    if (pageSize < 100) {
      assertThat(walk.pages()).isGreaterThan(1);
    }
  }

  @Test
  void testPageWithoutFindingsStillCarriesProgress() {
    createTable("src", "a");
    createTable("src", "b");

    CheckEntityLocationsResponse first = check(EntityLocationCheckMode.STRUCTURED, null, 1);

    // Entering a namespace uses up the page, so nothing was examined and nothing was found, yet the
    // check is not complete.
    assertThat(first.getFindings()).isEmpty();
    assertThat(first.getNextPageToken()).isNotNull();
  }

  @Test
  void testPageSizeIsBoundedByConfiguration() {
    services = newServices(Map.of("ENTITY_LOCATION_CHECK_MAX_PAGE_SIZE", 2));
    for (String name : List.of("a", "b", "c", "d", "e")) {
      createTable("src", name);
    }

    CheckEntityLocationsResponse page = check(EntityLocationCheckMode.STRUCTURED, null, 1000);

    assertThat(page.getCheckedEntities()).isLessThanOrEqualTo(2);
    assertThat(page.getNextPageToken()).isNotNull();
  }

  @Test
  void testTokenOfAnotherModeIsRejected() {
    createTable("src", "a");
    createTable("src", "b");
    String token = check(EntityLocationCheckMode.STRUCTURED, null, 1).getNextPageToken();
    assertThat(token).isNotNull();

    assertThatThrownBy(() -> check(EntityLocationCheckMode.EFFECTIVE, token, 1))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @ParameterizedTest
  @CsvSource({"not-a-token", "AAAA", "MXxTVFJVQ1R1UkVEfDF-WA"})
  void testInvalidTokenIsRejected(String token) {
    assertThatThrownBy(() -> check(EntityLocationCheckMode.STRUCTURED, token, 1))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void testEmptyTokenStartsTheCheck() {
    createTable("src", "a");

    CheckEntityLocationsResponse response = check(EntityLocationCheckMode.STRUCTURED, "", null);

    assertThat(response.getCheckedEntities()).isEqualTo(1);
  }

  @Test
  void testDroppedNamespaceBetweenPagesDoesNotFailTheCheck() {
    String token = check(EntityLocationCheckMode.STRUCTURED, null, 1).getNextPageToken();
    assertThat(token).isNotNull();
    dropNamespace(Namespace.of("src"));
    dropNamespace(Namespace.of("dst"));

    assertThat(checkAllFrom(EntityLocationCheckMode.STRUCTURED, token, 1).findings()).isEmpty();
  }

  /** The findings of every page of a check, and how many entities and pages it took. */
  private record Walk(List<EntityLocationFinding> findings, int checkedEntities, int pages) {}

  private Walk checkAll(EntityLocationCheckMode mode, Integer pageSize) {
    return checkAllFrom(mode, null, pageSize);
  }

  private Walk checkAllFrom(EntityLocationCheckMode mode, String token, Integer pageSize) {
    List<EntityLocationFinding> findings = new ArrayList<>();
    int checked = 0;
    int pages = 0;
    String next = token;
    do {
      CheckEntityLocationsResponse page = check(mode, next, pageSize);
      findings.addAll(page.getFindings());
      checked += page.getCheckedEntities();
      pages++;
      next = page.getNextPageToken();
      assertThat(pages).as("the check must terminate").isLessThan(100);
    } while (next != null);
    return new Walk(findings, checked, pages);
  }

  private CheckEntityLocationsResponse check(
      EntityLocationCheckMode mode, String pageToken, Integer pageSize) {
    try (Response response =
        services
            .catalogsApi()
            .checkEntityLocations(
                CATALOG,
                mode,
                pageToken,
                pageSize,
                services.realmContext(),
                services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
      return (CheckEntityLocationsResponse) response.getEntity();
    }
  }

  private static RenameTableRequest rename(TableIdentifier from, TableIdentifier to) {
    return RenameTableRequest.builder().withSource(from).withDestination(to).build();
  }

  private static String joined(Namespace namespace) {
    return NamespaceUtils.joinNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
  }

  private void createNamespace(Namespace namespace) {
    assertOk(
        services
            .restApi()
            .createNamespace(
                CATALOG,
                CreateNamespaceRequest.builder()
                    .withNamespace(namespace)
                    .setProperties(new HashMap<>())
                    .build(),
                IDEMPOTENCY_KEY,
                services.realmContext(),
                services.securityContext()));
  }

  private void dropNamespace(Namespace namespace) {
    try (Response response =
        services
            .restApi()
            .dropNamespace(
                CATALOG,
                joined(namespace),
                IDEMPOTENCY_KEY,
                services.realmContext(),
                services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.NO_CONTENT.getStatusCode());
    }
  }

  private void renameTable(TableIdentifier from, TableIdentifier to) {
    try (Response response =
        services
            .restApi()
            .renameTable(
                CATALOG,
                rename(from, to),
                IDEMPOTENCY_KEY,
                services.realmContext(),
                services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.NO_CONTENT.getStatusCode());
    }
  }

  private void renameView(TableIdentifier from, TableIdentifier to) {
    try (Response response =
        services
            .restApi()
            .renameView(
                CATALOG,
                rename(from, to),
                IDEMPOTENCY_KEY,
                services.realmContext(),
                services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.NO_CONTENT.getStatusCode());
    }
  }

  private void createView(String namespace, String name) {
    assertOk(
        services
            .restApi()
            .createView(
                CATALOG,
                namespace,
                ImmutableCreateViewRequest.builder()
                    .name(name)
                    .schema(SCHEMA)
                    .viewVersion(VIEW_VERSION)
                    .build(),
                services.realmContext(),
                services.securityContext()));
  }

  private static void assertOk(Response response) {
    try (response) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
    }
  }

  private void createTable(String namespace, String name) {
    createTable(Namespace.of(namespace.split("\\.")), name, Map.of());
  }

  /** Creates a table and returns its location. */
  private String createTable(Namespace namespace, String name, Map<String, String> properties) {
    try (Response response =
        services
            .restApi()
            .createTable(
                CATALOG,
                joined(namespace),
                CreateTableRequest.builder()
                    .withName(name)
                    .withSchema(SCHEMA)
                    .setProperties(new HashMap<>(properties))
                    .build(),
                null,
                IDEMPOTENCY_KEY,
                services.realmContext(),
                services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
      return ((LoadTableResponse) response.getEntity()).tableMetadata().location();
    }
  }

  private void setUnstructuredLocations(boolean allowed) {
    Catalog fetched;
    try (Response response =
        services
            .catalogsApi()
            .getCatalog(CATALOG, services.realmContext(), services.securityContext())) {
      fetched = response.readEntity(Catalog.class);
    }
    Map<String, String> properties = new HashMap<>(fetched.getProperties().toMap());
    properties.put(ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), String.valueOf(allowed));
    try (Response response =
        services
            .catalogsApi()
            .updateCatalog(
                CATALOG,
                UpdateCatalogRequest.builder()
                    .setCurrentEntityVersion(fetched.getEntityVersion())
                    .setProperties(properties)
                    .build(),
                services.realmContext(),
                services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
    }
  }
}
