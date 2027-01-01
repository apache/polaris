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
import static org.apache.polaris.core.config.FeatureConfiguration.ENABLE_SERVER_SIDE_SCAN_PLANNING;
import static org.apache.polaris.core.config.FeatureConfiguration.SCAN_PLANNING_MAX_FILES;
import static org.apache.polaris.core.config.FeatureConfiguration.STORAGE_CREDENTIAL_CACHE_DURATION_SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import jakarta.enterprise.inject.Instance;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.core.Response;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestWriter;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.rest.PlanStatus;
import org.apache.iceberg.rest.requests.PlanTableScanRequest;
import org.apache.iceberg.rest.responses.PlanTableScanResponse;
import org.apache.iceberg.rest.responses.PlanTableScanResponseParser;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.JsonUtil;
import org.apache.polaris.core.admin.model.AwsStorageConfigInfo;
import org.apache.polaris.core.admin.model.Catalog;
import org.apache.polaris.core.admin.model.CatalogProperties;
import org.apache.polaris.core.admin.model.CreateCatalogRequest;
import org.apache.polaris.core.admin.model.ExternalCatalog;
import org.apache.polaris.core.admin.model.PolarisCatalog;
import org.apache.polaris.core.admin.model.StorageConfigInfo;
import org.apache.polaris.core.admin.model.UpdateCatalogRequest;
import org.apache.polaris.extension.scanplanning.spi.ScanPlanner;
import org.apache.polaris.service.TestServices;
import org.apache.polaris.service.catalog.PolarisPassthroughResolutionView;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;
import software.amazon.awssdk.services.sts.model.AssumeRoleResponse;
import software.amazon.awssdk.services.sts.model.Credentials;

public class IcebergCatalogHandlerScanPlanningTest {

  private static final String CATALOG = "test-catalog";
  private static final Namespace NAMESPACE = Namespace.of("ns");
  private static final TableIdentifier TABLE = TableIdentifier.of(NAMESPACE, "tbl");
  private static final Schema SCHEMA =
      new Schema(
          Types.NestedField.optional(1, "id", Types.IntegerType.get()),
          Types.NestedField.optional(2, "category", Types.StringType.get()));

  // The files of InMemoryFileIO are shared by all its instances, so each test needs its own bucket.
  private final String bucket = "s3://bucket-" + UUID.randomUUID();
  private final String catalogLocation = bucket + "/catalog";
  private final StsClient stsClient = mock(StsClient.class);

  private TestServices services;

  @BeforeEach
  void setUp() {
    when(stsClient.assumeRole(any(AssumeRoleRequest.class)))
        .thenReturn(
            AssumeRoleResponse.builder()
                .credentials(
                    Credentials.builder()
                        .accessKeyId("access-key")
                        .secretAccessKey("secret-key")
                        .sessionToken("session-token")
                        .build())
                .build());
  }

  private void createServices(Map<String, Object> config) {
    Map<String, Object> allConfig = new HashMap<>();
    allConfig.put("SUPPORTED_CATALOG_STORAGE_TYPES", List.of("S3"));
    allConfig.put(ENABLE_SERVER_SIDE_SCAN_PLANNING.key(), true);
    allConfig.putAll(config);
    services =
        TestServices.builder()
            .config(allConfig)
            .stsClient(stsClient)
            .fileIOFactorySupplier(() -> (accessConfig, ioImpl, properties) -> new InMemoryFileIO())
            .build();
  }

  private void createCatalog(Catalog.TypeEnum type, Map<String, String> properties) {
    CatalogProperties catalogProperties =
        CatalogProperties.builder()
            .setDefaultBaseLocation(catalogLocation)
            .putAll(properties)
            .build();
    Catalog catalog =
        type == Catalog.TypeEnum.INTERNAL
            ? PolarisCatalog.builder()
                .setType(type)
                .setName(CATALOG)
                .setProperties(catalogProperties)
                .setStorageConfigInfo(storageConfig(catalogLocation))
                .build()
            : ExternalCatalog.builder()
                .setType(type)
                .setName(CATALOG)
                .setProperties(catalogProperties)
                .setStorageConfigInfo(storageConfig(catalogLocation))
                .build();
    try (Response response =
        services
            .catalogsApi()
            .createCatalog(
                new CreateCatalogRequest(catalog),
                services.realmContext(),
                services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.CREATED.getStatusCode());
    }
  }

  private static AwsStorageConfigInfo storageConfig(String allowedLocation) {
    return AwsStorageConfigInfo.builder()
        .setStorageType(StorageConfigInfo.StorageTypeEnum.S3)
        .setAllowedLocations(List.of(allowedLocation))
        .setRoleArn("arn:aws:iam::012345678901:role/test")
        .build();
  }

  private void updateCatalog(String allowedLocation, Map<String, String> properties) {
    Catalog fetched;
    try (Response response =
        services
            .catalogsApi()
            .getCatalog(CATALOG, services.realmContext(), services.securityContext())) {
      fetched = response.readEntity(Catalog.class);
    }
    Map<String, String> newProperties = new HashMap<>(properties);
    newProperties.put("default-base-location", allowedLocation);
    UpdateCatalogRequest request =
        UpdateCatalogRequest.builder()
            .setCurrentEntityVersion(fetched.getEntityVersion())
            .setProperties(newProperties)
            .setStorageConfigInfo(storageConfig(allowedLocation))
            .build();
    try (Response response =
        services
            .catalogsApi()
            .updateCatalog(CATALOG, request, services.realmContext(), services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
    }
  }

  /** The catalog that commits the test data: the REST API has no way to write manifests. */
  private LocalIcebergCatalog localCatalog() {
    LocalIcebergCatalog catalog =
        new LocalIcebergCatalog(
            services.polarisDiagnostics(),
            services.resolverFactory(),
            services.metaStoreManager(),
            services.newCallContext(),
            new PolarisPassthroughResolutionView(
                services.resolutionManifestFactory(), services.principal(), CATALOG),
            services.principal(),
            services.taskExecutor(),
            services.storageAccessConfigProvider(),
            services.fileIOFactory(),
            services.polarisEventDispatcher(),
            services.eventMetadataFactory());
    catalog.initialize(CATALOG, Map.of());
    return catalog;
  }

  private Table createTable() {
    return createTable(Map.of(), PartitionSpec.unpartitioned(), Map.of());
  }

  private Table createTable(
      Map<String, Object> config, PartitionSpec spec, Map<String, String> tableProperties) {
    createServices(config);
    createCatalog(Catalog.TypeEnum.INTERNAL, Map.of());
    LocalIcebergCatalog catalog = localCatalog();
    catalog.createNamespace(NAMESPACE);
    return catalog.createTable(TABLE, SCHEMA, spec, tableProperties);
  }

  private static DataFile dataFile(Table table, String name) {
    DataFiles.Builder builder =
        DataFiles.builder(table.spec())
            .withPath(table.location() + "/data/" + name)
            .withFormat(FileFormat.PARQUET)
            .withFileSizeInBytes(10)
            .withRecordCount(1);
    if (table.spec().isPartitioned()) {
      PartitionData partition = new PartitionData(table.spec().partitionType());
      partition.set(0, "a");
      builder.withPartition(partition);
    }
    return builder.build();
  }

  private static DeleteFile deleteFile(Table table, String name) {
    return FileMetadata.deleteFileBuilder(table.spec())
        .ofPositionDeletes()
        .withPath(table.location() + "/data/" + name)
        .withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(10)
        .withRecordCount(1)
        .build();
  }

  private IcebergCatalogHandler handler() {
    return services.catalogAdapter().newHandler(services.securityContext(), CATALOG);
  }

  private static PlanTableScanRequest.Builder request() {
    return PlanTableScanRequest.builder();
  }

  private PlanTableScanResponse plan() {
    return handler().planTableScan(TABLE, request().build());
  }

  private static List<String> plannedFiles(PlanTableScanResponse response) {
    return response.fileScanTasks().stream()
        .map(task -> task.file().location())
        .map(location -> location.substring(location.lastIndexOf('/') + 1))
        .toList();
  }

  @Test
  void plansScanInOneResponse() throws IOException {
    Table table = createTable();
    table.newAppend().appendFile(dataFile(table, "f1")).commit();
    table.newAppend().appendFile(dataFile(table, "f2")).commit();
    table.newRowDelta().addDeletes(deleteFile(table, "d1")).commit();

    PlanTableScanResponse planned;
    try (Response response =
        services
            .restApi()
            .planTableScan(
                CATALOG,
                "ns",
                "tbl",
                null,
                List.of(),
                request().build(),
                services.realmContext(),
                services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
      planned = (PlanTableScanResponse) response.getEntity();
    }

    assertThat(planned.planStatus()).isEqualTo(PlanStatus.COMPLETED);
    assertThat(planned.planId()).isNotEmpty();
    assertThat(planned.planTasks()).isNullOrEmpty();
    assertThat(plannedFiles(planned)).containsExactlyInAnyOrder("f1", "f2");
    assertThat(planned.fileScanTasks())
        .allSatisfy(task ->
            assertThat(task.deletes())
                .extracting(ContentFile::location)
                .containsExactly(table.location() + "/data/d1"));
    PlanTableScanResponse parsed =
        PlanTableScanResponseParser.fromJson(
            JsonUtil.mapper().readTree(PlanTableScanResponseParser.toJson(planned)),
            table.specs(),
            false);
    assertThat(plannedFiles(parsed)).containsExactlyInAnyOrder("f1", "f2");
  }

  @Test
  void plansCurrentSnapshotWithoutRequestBody() {
    Table table = createTable();
    table.newAppend().appendFile(dataFile(table, "f1")).commit();

    assertThat(handler().planTableScan(TABLE, null).fileScanTasks()).hasSize(1);
  }

  @Test
  void plansTableWithoutSnapshots() {
    createTable();

    assertThat(plannedFiles(plan())).isEmpty();
  }

  @ParameterizedTest
  @CsvSource({"false, , false", "false, true, true", "true, false, false", "true, , true"})
  void catalogPropertyOverridesFlag(boolean realmFlag, String catalogFlag, boolean enabled) {
    createServices(Map.of(ENABLE_SERVER_SIDE_SCAN_PLANNING.key(), realmFlag));
    createCatalog(
        Catalog.TypeEnum.INTERNAL,
        catalogFlag == null
            ? Map.of()
            : Map.of(ENABLE_SERVER_SIDE_SCAN_PLANNING.catalogConfig(), catalogFlag));
    LocalIcebergCatalog catalog = localCatalog();
    catalog.createNamespace(NAMESPACE);
    catalog.createTable(TABLE, SCHEMA);

    if (enabled) {
      assertThat(plan().planStatus()).isEqualTo(PlanStatus.COMPLETED);
    } else {
      assertThatThrownBy(this::plan)
          .isInstanceOf(UnsupportedOperationException.class)
          .hasMessageContaining(ENABLE_SERVER_SIDE_SCAN_PLANNING.key());
    }
  }

  @Test
  void rejectsExternalCatalog() {
    createServices(Map.of());
    createCatalog(Catalog.TypeEnum.EXTERNAL, Map.of());
    LocalIcebergCatalog catalog = localCatalog();
    catalog.createNamespace(NAMESPACE);
    catalog.createTable(TABLE, SCHEMA);

    assertThatThrownBy(this::plan)
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("external catalogs");
  }

  @Test
  void rejectsScanWithoutPlanner() {
    createTable();
    @SuppressWarnings("unchecked")
    Instance<ScanPlanner> noPlanner = mock(Instance.class);
    when(noPlanner.isUnsatisfied()).thenReturn(true);
    IcebergCatalogHandler handler =
        ImmutableIcebergCatalogHandler.builder().from(handler()).scanPlanners(noPlanner).build();

    assertThatThrownBy(() -> handler.planTableScan(TABLE, request().build()))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("No scan planner");
  }

  @Test
  void failsWithMoreThanOnePlanner() {
    createTable();
    @SuppressWarnings("unchecked")
    Instance<ScanPlanner> twoPlanners = mock(Instance.class);
    when(twoPlanners.isAmbiguous()).thenReturn(true);
    IcebergCatalogHandler handler =
        ImmutableIcebergCatalogHandler.builder().from(handler()).scanPlanners(twoPlanners).build();

    assertThatThrownBy(() -> handler.planTableScan(TABLE, request().build()))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("More than one scan planner");
  }

  @Test
  void rejectsIncrementalScan() {
    Table table = createTable();
    table.newAppend().appendFile(dataFile(table, "f1")).commit();
    long first = table.currentSnapshot().snapshotId();
    table.newAppend().appendFile(dataFile(table, "f2")).commit();
    long second = table.currentSnapshot().snapshotId();

    assertNotImplemented(
        request().withStartSnapshotId(first).withEndSnapshotId(second).build(), "incremental");
  }

  private void assertNotImplemented(PlanTableScanRequest request, String message) {
    assertThatThrownBy(() -> handler().planTableScan(TABLE, request))
        .hasMessageContaining(message)
        .isInstanceOfSatisfying(
            WebApplicationException.class,
            e ->
                assertThat(e.getResponse().getStatus())
                    .isEqualTo(Response.Status.NOT_IMPLEMENTED.getStatusCode()));
  }

  @Test
  void limitsNumberOfDataFiles() {
    Table table =
        createTable(
            Map.of(SCAN_PLANNING_MAX_FILES.key(), 2), PartitionSpec.unpartitioned(), Map.of());
    table.newAppend().appendFile(dataFile(table, "f1")).appendFile(dataFile(table, "f2")).commit();
    assertThat(plannedFiles(plan())).hasSize(2);

    table.newAppend().appendFile(dataFile(table, "f3")).commit();
    assertThatThrownBy(this::plan)
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("more than 2 files");
  }

  @Test
  void countsDeleteFilesForEachDataFile() {
    Table table =
        createTable(
            Map.of(SCAN_PLANNING_MAX_FILES.key(), 4), PartitionSpec.unpartitioned(), Map.of());
    table.newAppend().appendFile(dataFile(table, "f1")).appendFile(dataFile(table, "f2")).commit();
    table.newRowDelta().addDeletes(deleteFile(table, "d1")).commit();
    assertThat(plannedFiles(plan())).hasSize(2);

    table.newRowDelta().addDeletes(deleteFile(table, "d2")).commit();
    assertThatThrownBy(this::plan)
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("more than 4 files");
  }

  @ParameterizedTest
  @ValueSource(strings = {"%s2/metadata/m1.avro", "%s/../tbl2/m1.avro"})
  void rejectsManifestOutsideOfTableLocations(String path) throws IOException {
    Table table = createTable();
    String manifestPath = path.formatted(table.location());
    ManifestWriter<DataFile> writer =
        ManifestFiles.write(
            2, table.spec(), new InMemoryFileIO().newOutputFile(manifestPath), null);
    try (writer) {
      writer.add(dataFile(table, "f1"));
    }
    ManifestFile manifest = writer.toManifestFile();
    // The manifest is not rewritten on commit, so the snapshot refers to its original path.
    table.newAppend().appendManifest(manifest).commit();

    assertThatThrownBy(this::plan)
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining(manifestPath);
  }

  @Test
  void rejectsTableOutsideOfAllowedLocations() {
    Table table = createTable();
    table.newAppend().appendFile(dataFile(table, "f1")).commit();
    updateCatalog(bucket + "/elsewhere", Map.of());

    assertThatThrownBy(this::plan)
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("outside the catalog's current allowed locations");
  }

  @Test
  void rejectsTableOverlappingAnotherTable() {
    createServices(
        Map.of(
            ALLOW_UNSTRUCTURED_TABLE_LOCATION.key(),
            true,
            ALLOW_TABLE_LOCATION_OVERLAP.key(),
            true));
    createCatalog(Catalog.TypeEnum.INTERNAL, Map.of());
    LocalIcebergCatalog catalog = localCatalog();
    catalog.createNamespace(NAMESPACE);
    catalog.createTable(
        TABLE,
        SCHEMA,
        PartitionSpec.unpartitioned(),
        Map.of(TableProperties.WRITE_DATA_LOCATION, catalogLocation + "/ns/other"));
    catalog.createTable(TableIdentifier.of(NAMESPACE, "other"), SCHEMA);
    updateCatalog(catalogLocation, Map.of(ALLOW_TABLE_LOCATION_OVERLAP.catalogConfig(), "false"));

    assertThatThrownBy(this::plan)
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("overlaps another table or namespace");
  }

  @Test
  void rejectsMetadataTable() {
    createTable();
    TableIdentifier snapshots = TableIdentifier.of("ns", "tbl", "snapshots");

    assertThatThrownBy(() -> handler().planTableScan(snapshots, request().build()))
        .isInstanceOf(NoSuchTableException.class)
        .hasMessageContaining("ns.tbl.snapshots");
  }

  @ParameterizedTest
  @ValueSource(strings = {"1", "2"})
  void rejectsFilesPartitionedByDroppedColumn(String formatVersion) {
    Table table =
        createTable(
            Map.of(),
            PartitionSpec.builderFor(SCHEMA).identity("category").build(),
            Map.of(TableProperties.FORMAT_VERSION, formatVersion));
    table.newAppend().appendFile(dataFile(table, "f1")).commit();
    table.updateSpec().removeField("category").commit();
    table.updateSchema().deleteColumn("category").commit();

    assertNotImplemented(request().build(), "partitioned by a dropped column");

    // The old spec doesn't matter when no planned file uses it.
    table.newDelete().deleteFile(table.location() + "/data/f1").commit();
    table.refresh();
    if (formatVersion.equals("2")) {
      table.newAppend().appendFile(dataFile(table, "f2")).commit();
      assertThat(plannedFiles(plan())).containsExactly("f2");
    }
  }

  /** Clients read the partition values with the table's specs, not with the snapshot's schema. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void rejectsOldSnapshotPartitionedByDroppedColumn(boolean useSnapshotSchema) {
    Table table =
        createTable(
            Map.of(), PartitionSpec.builderFor(SCHEMA).identity("category").build(), Map.of());
    table.newAppend().appendFile(dataFile(table, "f1")).commit();
    long snapshot = table.currentSnapshot().snapshotId();
    table.updateSpec().removeField("category").commit();
    table.updateSchema().deleteColumn("category").commit();
    table.newDelete().deleteFile(table.location() + "/data/f1").commit();

    assertNotImplemented(
        request().withSnapshotId(snapshot).withUseSnapshotSchema(useSnapshotSchema).build(),
        "partitioned by a dropped column");
  }

  /** Format version 1 keeps a removed partition field, with null values. */
  @Test
  void rejectsFilesWhenAllPartitionFieldsWereRemoved() {
    Table table =
        createTable(
            Map.of(),
            PartitionSpec.builderFor(SCHEMA).identity("category").build(),
            Map.of(TableProperties.FORMAT_VERSION, "1"));
    table.updateSpec().removeField("category").commit();
    table.newAppend().appendFile(dataFile(table, "f1")).commit();

    assertNotImplemented(request().build(), "removed partition fields");
  }

  /** Iceberg writes these values to the response as strings, and then fails to read them. */
  @ParameterizedTest
  @CsvSource({"double, NaN", "double, Infinity", "float, NaN", "float, -Infinity"})
  void rejectsFilesWithNonFinitePartitionValue(String type, String value) {
    Type.PrimitiveType columnType = Types.fromPrimitiveString(type);
    Table table = createTable();
    table.updateSchema().addColumn("score", columnType).commit();
    table.updateSpec().addField("score").commit();
    table.newAppend().appendFile(scoreFile(table, "f1", columnType, "1.5")).commit();
    assertThat(plannedFiles(plan())).containsExactly("f1");

    table.newAppend().appendFile(scoreFile(table, "f2", columnType, value)).commit();

    assertNotImplemented(request().build(), "NaN or infinite partition values");
  }

  private static DataFile scoreFile(Table table, String name, Type type, String value) {
    PartitionData partition = new PartitionData(table.spec().partitionType());
    partition.set(0, Conversions.fromPartitionString(type, value));
    return DataFiles.builder(table.spec())
        .withPath(table.location() + "/data/" + name)
        .withFormat(FileFormat.PARQUET)
        .withFileSizeInBytes(10)
        .withRecordCount(1)
        .withPartition(partition)
        .build();
  }

  @Test
  void plansFilesWithoutValueForDroppedColumn() {
    Table table =
        createTable(
            Map.of(),
            PartitionSpec.builderFor(SCHEMA).identity("category").identity("id").build(),
            Map.of(TableProperties.FORMAT_VERSION, "1"));
    table.updateSpec().removeField("id").commit();
    table.updateSchema().deleteColumn("id").commit();
    table.newAppend().appendFile(dataFile(table, "f1")).commit();

    PlanTableScanResponse planned = plan();

    assertThat(plannedFiles(planned)).containsExactly("f1");
    assertThat(PlanTableScanResponseParser.toJson(planned)).contains("\"partition\":[\"a\",null]");
  }

  @Test
  void rejectsUnknownFieldsAndSnapshot() {
    Table table = createTable();
    table.newAppend().appendFile(dataFile(table, "f1")).commit();

    assertThatThrownBy(() ->
            handler()
                .planTableScan(
                    TABLE, request().withFilter(Expressions.equal("missing", 1)).build()))
        .isInstanceOf(ValidationException.class);
    assertThatThrownBy(() ->
            handler().planTableScan(TABLE, request().withStatsFields(List.of("missing")).build()))
        .isInstanceOf(ValidationException.class);
    assertThatThrownBy(() -> handler().planTableScan(TABLE, request().withSnapshotId(123L).build()))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void readsManifestsWithReadOnlyCredentials() {
    // Without caching, so that credentials requested by the commits below can't be reused.
    Table table =
        createTable(
            Map.of(STORAGE_CREDENTIAL_CACHE_DURATION_SECONDS.key(), 0),
            PartitionSpec.unpartitioned(),
            Map.of());
    table.newAppend().appendFile(dataFile(table, "f1")).commit();
    clearInvocations(stsClient);

    plan();

    ArgumentCaptor<AssumeRoleRequest> assumeRole = ArgumentCaptor.forClass(AssumeRoleRequest.class);
    verify(stsClient, atLeastOnce()).assumeRole(assumeRole.capture());
    assertThat(assumeRole.getAllValues())
        .extracting(AssumeRoleRequest::policy)
        .allSatisfy(policy ->
            assertThat(policy)
                .contains("s3:GetObject")
                .contains("/catalog/ns/tbl")
                .doesNotContain("s3:PutObject")
                .doesNotContain("s3:DeleteObject"));
  }
}
