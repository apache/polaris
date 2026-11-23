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
package org.apache.polaris.spark;

import static org.apache.iceberg.CatalogProperties.CATALOG_IMPL;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.common.collect.Maps;
import java.util.Arrays;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DistributionMode;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.actions.DeleteReachableFiles;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.spark.SparkUtil;
import org.apache.iceberg.spark.SparkWriteRequirements;
import org.apache.iceberg.spark.SparkWriteUtil;
import org.apache.iceberg.spark.actions.DeleteReachableFilesSparkAction;
import org.apache.iceberg.spark.actions.SparkActions;
import org.apache.iceberg.spark.source.SparkTable;
import org.apache.polaris.spark.utils.DeltaHelper;
import org.apache.polaris.spark.utils.HudiHelper;
import org.apache.polaris.spark.utils.PaimonHelper;
import org.apache.polaris.spark.utils.PolarisCatalogUtils;
import org.apache.spark.SparkContext;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.analysis.NoSuchFunctionException;
import org.apache.spark.sql.catalyst.analysis.NoSuchNamespaceException;
import org.apache.spark.sql.catalyst.analysis.NoSuchProcedureException;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.catalyst.analysis.NoSuchViewException;
import org.apache.spark.sql.catalyst.analysis.TableAlreadyExistsException;
import org.apache.spark.sql.catalyst.expressions.TransformExpression;
import org.apache.spark.sql.catalyst.expressions.V2ExpressionUtils;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.NamespaceChange;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.TableChange;
import org.apache.spark.sql.connector.catalog.TableProvider;
import org.apache.spark.sql.connector.catalog.V1Table;
import org.apache.spark.sql.connector.catalog.View;
import org.apache.spark.sql.connector.catalog.ViewChange;
import org.apache.spark.sql.connector.distributions.ClusteredDistribution;
import org.apache.spark.sql.connector.expressions.Expression;
import org.apache.spark.sql.connector.expressions.Expressions;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.connector.iceberg.catalog.Procedure;
import org.apache.spark.sql.execution.datasources.DataSource;
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation;
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Utils;
import org.apache.spark.sql.internal.SQLConf;
import org.apache.spark.sql.internal.SessionState;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import scala.Option;

public class SparkCatalogTest {
  private static MockedStatic<SparkSession> mockedStaticSparkSession;
  private static SparkSession mockedSession;

  private static class InMemoryIcebergSparkCatalog extends org.apache.iceberg.spark.SparkCatalog {
    private PolarisInMemoryCatalog inMemoryCatalog = null;

    @Override
    protected Catalog buildIcebergCatalog(String name, CaseInsensitiveStringMap options) {
      PolarisInMemoryCatalog inMemoryCatalog = new PolarisInMemoryCatalog();
      inMemoryCatalog.initialize(name, options);

      this.inMemoryCatalog = inMemoryCatalog;

      return inMemoryCatalog;
    }

    public PolarisInMemoryCatalog getInMemoryCatalog() {
      return this.inMemoryCatalog;
    }
  }

  /**
   * And SparkCatalog implementation that uses InMemory catalog implementation for both Iceberg and
   * Polaris
   */
  private static class InMemorySparkCatalog extends SparkCatalog {
    @Override
    public void initialize(String name, CaseInsensitiveStringMap options) {
      this.catalogName = name;
      // initialize the InMemory icebergSparkCatalog
      this.icebergsSparkCatalog = new InMemoryIcebergSparkCatalog();
      this.icebergsSparkCatalog.initialize(name, options);

      // initialize the polarisSparkCatalog with PolarisSparkCatalog
      this.polarisSparkCatalog =
          new PolarisSparkCatalog(
              ((InMemoryIcebergSparkCatalog) this.icebergsSparkCatalog).getInMemoryCatalog(),
              new org.apache.polaris.spark.utils.PolarisCatalogSpark3Utils());
      this.polarisSparkCatalog.initialize(name, options);

      this.deltaHelper = new DeltaHelper(options);
      this.hudiHelper = new HudiHelper(options);
      this.paimonHelper = new PaimonHelper(name, options);
    }
  }

  private InMemorySparkCatalog catalog;
  private String catalogName;

  private static final String[] defaultNS = new String[] {"ns"};
  private static StructType defaultSchema =
      new StructType().add("id", "long").add("name", "string");

  @BeforeEach
  public void setup() throws Exception {
    catalogName = "test_" + UUID.randomUUID();
    Map<String, String> catalogConfig = Maps.newHashMap();
    catalogConfig.put(CATALOG_IMPL, "org.apache.iceberg.inmemory.InMemoryCatalog");
    catalogConfig.put("cache-enabled", "false");
    catalogConfig.put(
        DeltaHelper.DELTA_CATALOG_IMPL_KEY, "org.apache.polaris.spark.NoopDeltaCatalog");
    catalogConfig.put(HudiHelper.HUDI_CATALOG_IMPL_KEY, "org.apache.polaris.spark.NoopHudiCatalog");
    catalogConfig.put(
        PaimonHelper.PAIMON_CATALOG_IMPL_KEY, "org.apache.polaris.spark.NoopPaimonCatalog");
    catalogConfig.put(PaimonHelper.PAIMON_WAREHOUSE_KEY, "/tmp/test-paimon-warehouse");
    catalog = new InMemorySparkCatalog();
    Configuration conf = new Configuration();

    // Setup persistent SparkSession mock
    mockedStaticSparkSession = Mockito.mockStatic(SparkSession.class);
    mockedSession = Mockito.mock(SparkSession.class);
    org.apache.spark.sql.RuntimeConfig mockedConfig =
        Mockito.mock(org.apache.spark.sql.RuntimeConfig.class);
    SparkContext mockedContext = Mockito.mock(SparkContext.class);
    SessionState mockedSessionState = Mockito.mock(SessionState.class);
    SQLConf mockedSQLConf = Mockito.mock(SQLConf.class);

    mockedStaticSparkSession.when(SparkSession::active).thenReturn(mockedSession);
    Mockito.when(mockedSession.conf()).thenReturn(mockedConfig);
    Mockito.when(mockedSession.sessionState()).thenReturn(mockedSessionState);
    Mockito.when(mockedSessionState.conf()).thenReturn(mockedSQLConf);
    Mockito.when(mockedConfig.get("spark.sql.extensions", null))
        .thenReturn(
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
                + "io.delta.sql.DeltaSparkSessionExtension"
                + "org.apache.spark.sql.hudi.HoodieSparkSessionExtension");
    Mockito.when(mockedConfig.get("spark.sql.warehouse.dir", "spark-warehouse"))
        .thenReturn("/tmp/test-warehouse");
    Mockito.when(mockedSession.sparkContext()).thenReturn(mockedContext);
    Mockito.when(mockedContext.applicationId()).thenReturn("appId");
    Mockito.when(mockedContext.appName()).thenReturn("test-app");
    Mockito.when(mockedContext.sparkUser()).thenReturn("test-user");
    Mockito.when(mockedContext.version()).thenReturn("3.5");

    try (MockedStatic<SparkUtil> mockedSparkUtil = Mockito.mockStatic(SparkUtil.class)) {
      mockedSparkUtil
          .when(() -> SparkUtil.hadoopConfCatalogOverrides(mockedSession, catalogName))
          .thenReturn(conf);

      catalog.initialize(catalogName, new CaseInsensitiveStringMap(catalogConfig));
      catalog.createNamespace(defaultNS, Maps.newHashMap());
    }
  }

  @AfterEach
  public void tearDown() {
    if (mockedStaticSparkSession != null) {
      mockedStaticSparkSession.close();
    }
  }

  @Test
  void testCatalogValidation() {
    Map<String, String> catalogConfigWithImpl = Maps.newHashMap();
    catalogConfigWithImpl.put(CATALOG_IMPL, "org.apache.iceberg.inmemory.InMemoryCatalog");
    catalogConfigWithImpl.put("cache-enabled", "false");
    SparkCatalog testCatalog = new SparkCatalog();
    assertThatThrownBy(() ->
            testCatalog.validateAndResolveCatalogOptions(
                new CaseInsensitiveStringMap(catalogConfigWithImpl)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Customized catalog implementation is not supported and not needed");

    Map<String, String> catalogConfigInvalidType = Maps.newHashMap();
    catalogConfigInvalidType.put(CatalogUtil.ICEBERG_CATALOG_TYPE, "hive");
    assertThatThrownBy(() ->
            testCatalog.validateAndResolveCatalogOptions(
                new CaseInsensitiveStringMap(catalogConfigInvalidType)))
        .isInstanceOf(IllegalArgumentException.class);

    CaseInsensitiveStringMap resolvedMap =
        testCatalog.validateAndResolveCatalogOptions(
            new CaseInsensitiveStringMap(Maps.newHashMap()));
    assertThat(resolvedMap.get(CatalogUtil.ICEBERG_CATALOG_TYPE))
        .isEqualTo(CatalogUtil.ICEBERG_CATALOG_TYPE_REST);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testUseNullableQuerySchemaFollowsCatalogOption(boolean useNullableQuerySchema) {
    String testCatalogName = "test_" + UUID.randomUUID();
    Map<String, String> catalogConfig = Maps.newHashMap();
    catalogConfig.put(CATALOG_IMPL, "org.apache.iceberg.inmemory.InMemoryCatalog");
    catalogConfig.put("cache-enabled", "false");
    catalogConfig.put("use-nullable-query-schema", String.valueOf(useNullableQuerySchema));
    InMemorySparkCatalog testCatalog = new InMemorySparkCatalog();
    try (MockedStatic<SparkUtil> mockedSparkUtil = Mockito.mockStatic(SparkUtil.class)) {
      mockedSparkUtil
          .when(() -> SparkUtil.hadoopConfCatalogOverrides(mockedSession, testCatalogName))
          .thenReturn(new Configuration());
      testCatalog.initialize(testCatalogName, new CaseInsensitiveStringMap(catalogConfig));
    }

    // Spark consults the outer catalog for the CTAS/RTAS schema nullability
    assertThat(testCatalog.useNullableQuerySchema()).isEqualTo(useNullableQuerySchema);
  }

  @Test
  void testCreateAndLoadNamespace() throws Exception {
    String[] namespace = new String[] {"ns1"};
    Map<String, String> metadata = Maps.newHashMap();
    metadata.put("key1", "value1");

    // no namespace can be found
    assertThatThrownBy(() -> catalog.loadNamespaceMetadata(namespace))
        .isInstanceOf(NoSuchNamespaceException.class);

    // create the namespace
    catalog.createNamespace(namespace, metadata);

    Map<String, String> nsMetadata = catalog.loadNamespaceMetadata(namespace);
    assertThat(nsMetadata).contains(Map.entry("key1", "value1"));
  }

  @Test
  void testDropAndListNamespaces() throws Exception {
    String[][] lv1ns = new String[][] {{"l1ns1"}, {"l1ns2"}};
    String[][] lv2ns1 = new String[][] {{"l1ns1", "l2ns1"}, {"l1ns1", "l2ns2"}};
    String[][] lv2ns2 = new String[][] {{"l1ns2", "l2ns3"}};

    // create the namespaces
    for (String[] namespace : lv1ns) {
      catalog.createNamespace(namespace, Maps.newHashMap());
    }
    for (String[] namespace : lv2ns1) {
      catalog.createNamespace(namespace, Maps.newHashMap());
    }
    for (String[] namespace : lv2ns2) {
      catalog.createNamespace(namespace, Maps.newHashMap());
    }

    // list namespaces under root
    String[][] lv1nsResult = catalog.listNamespaces();
    assertThat(lv1nsResult.length).isEqualTo(lv1ns.length + 1);
    assertThat(Arrays.asList(lv1nsResult)).contains(defaultNS);
    for (String[] namespace : lv1ns) {
      assertThat(Arrays.asList(lv1nsResult)).contains(namespace);
    }
    // list namespace under l1ns1
    String[][] lv2ns1Result = catalog.listNamespaces(lv1ns[0]);
    assertThat(lv2ns1Result.length).isEqualTo(lv2ns1.length);
    for (String[] namespace : lv2ns1) {
      assertThat(Arrays.asList(lv2ns1Result)).contains(namespace);
    }
    // list namespace under l1ns2
    String[][] lv2ns2Result = catalog.listNamespaces(lv1ns[1]);
    assertThat(lv2ns2Result.length).isEqualTo(lv2ns2.length);
    for (String[] namespace : lv2ns2) {
      assertThat(Arrays.asList(lv2ns2Result)).contains(namespace);
    }
    // no namespace under l1ns2.l2ns3
    assertThat(catalog.listNamespaces(lv2ns2[0]).length).isEqualTo(0);

    // drop l1ns2
    catalog.dropNamespace(lv2ns2[0], true);
    assertThat(catalog.listNamespaces(lv1ns[1]).length).isEqualTo(0);

    catalog.dropNamespace(lv1ns[1], true);
    assertThatThrownBy(() -> catalog.listNamespaces(lv1ns[1]))
        .isInstanceOf(NoSuchNamespaceException.class);
  }

  @Test
  void testAlterNamespace() throws Exception {
    String[] namespace = new String[] {"ns1"};
    Map<String, String> metadata = Maps.newHashMap();
    metadata.put("orig_key1", "orig_value1");

    catalog.createNamespace(namespace, metadata);
    assertThat(catalog.loadNamespaceMetadata(namespace))
        .contains(Map.entry("orig_key1", "orig_value1"));

    catalog.alterNamespace(namespace, NamespaceChange.setProperty("new_key", "new_value"));
    assertThat(catalog.loadNamespaceMetadata(namespace))
        .contains(Map.entry("new_key", "new_value"));
  }

  @Test
  void testStageOperations() throws Exception {
    Identifier createId = Identifier.of(defaultNS, "iceberg-table-create");
    Map<String, String> icebergProperties = Maps.newHashMap();
    icebergProperties.put("provider", "iceberg");
    icebergProperties.put(TableCatalog.PROP_LOCATION, "file:///tmp/path/to/iceberg-table/");
    StructType iceberg_schema = new StructType().add("boolType", "boolean");

    catalog.stageCreate(createId, iceberg_schema, new Transform[0], icebergProperties);

    catalog.stageCreateOrReplace(createId, iceberg_schema, new Transform[0], icebergProperties);
  }

  @Test
  void testPaimonStageOperationsAreRejectedWithoutSideEffects() {
    Identifier identifier = Identifier.of(defaultNS, "paimon-staged-table");
    Map<String, String> properties = Maps.newHashMap();
    properties.put(PolarisCatalogUtils.TABLE_PROVIDER_KEY, "paimon");

    assertThatThrownBy(
            () -> catalog.stageCreate(identifier, defaultSchema, new Transform[0], properties))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("CTAS and RTAS");
    assertThatThrownBy(
            () -> catalog.stageReplace(identifier, defaultSchema, new Transform[0], properties))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("CTAS and RTAS");
    assertThatThrownBy(() ->
            catalog.stageCreateOrReplace(identifier, defaultSchema, new Transform[0], properties))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("CTAS and RTAS");

    assertThat(catalog.listTables(defaultNS)).isEmpty();
  }

  @ParameterizedTest
  @ValueSource(strings = {"expire_snapshots", "rollback_to_snapshot", "rewrite_data_files"})
  void testLoadIcebergProcedure(String procedureName) throws Exception {
    Procedure procedure =
        catalog.loadProcedure(Identifier.of(new String[] {"system"}, procedureName));
    assertThat(procedure).isNotNull();
  }

  @Test
  void testLoadUnknownProcedure() {
    assertThatThrownBy(
            () -> catalog.loadProcedure(Identifier.of(new String[] {"system"}, "unknown_proc")))
        .isInstanceOf(NoSuchProcedureException.class);
    assertThatThrownBy(() -> catalog.loadProcedure(Identifier.of(defaultNS, "expire_snapshots")))
        .isInstanceOf(NoSuchProcedureException.class);
  }

  @Test
  void testBasicViewOperations() throws Exception {
    Identifier viewIdentifier = Identifier.of(defaultNS, "test-view");
    String viewSql = "select id from test-table where id < 3";
    StructType schema = new StructType().add("id", "long");
    catalog.createView(
        viewIdentifier,
        viewSql,
        catalogName,
        defaultNS,
        schema,
        new String[0],
        new String[0],
        new String[0],
        Maps.newHashMap());

    // load the view
    View view = catalog.loadView(viewIdentifier);
    assertThat(view.query()).isEqualTo(viewSql);
    assertThat(view.schema()).isEqualTo(schema);

    // alter the view properties
    catalog.alterView(viewIdentifier, ViewChange.setProperty("view_key1", "view_value1"));
    view = catalog.loadView(viewIdentifier);
    assertThat(view.properties()).contains(Map.entry("view_key1", "view_value1"));

    // rename the view
    Identifier newIdentifier = Identifier.of(defaultNS, "new-view");
    catalog.renameView(viewIdentifier, newIdentifier);
    assertThatThrownBy(() -> catalog.loadView(viewIdentifier))
        .isInstanceOf(NoSuchViewException.class);
    view = catalog.loadView(newIdentifier);
    assertThat(view.query()).isEqualTo(viewSql);
    assertThat(view.schema()).isEqualTo(schema);

    // replace the view
    String newSql = "select id from test-table where id == 3";
    Map<String, String> properties = Maps.newHashMap();
    properties.put("key1", "value1");
    catalog.replaceView(
        newIdentifier,
        newSql,
        catalogName,
        defaultNS,
        schema,
        new String[0],
        new String[0],
        new String[0],
        properties);
    view = catalog.loadView(newIdentifier);
    assertThat(view.query()).isEqualTo(newSql);
    assertThat(view.properties()).contains(Map.entry("key1", "value1"));

    // drop the view
    catalog.dropView(newIdentifier);
    assertThatThrownBy(() -> catalog.loadView(newIdentifier))
        .isInstanceOf(NoSuchViewException.class);
  }

  @Test
  void testListViews() throws Exception {
    // create a new namespace under the default NS
    String[] namespace = new String[] {"ns", "nsl2"};
    catalog.createNamespace(namespace, Maps.newHashMap());
    // create  under defaultNS
    String view1Name = "test-view1";
    String view1SQL = "select id from test-table where id >= 3";
    catalog.createView(
        Identifier.of(defaultNS, view1Name),
        view1SQL,
        catalogName,
        defaultNS,
        defaultSchema,
        new String[0],
        new String[0],
        new String[0],
        Maps.newHashMap());
    // create two views under ns.nsl2
    String[] nsl2ViewNames = new String[] {"test-view2", "test-view3"};
    String[] nsl2ViewSQLs =
        new String[] {
          "select id from test-table where id == 3", "select id from test-table where id < 3"
        };
    for (int i = 0; i < nsl2ViewNames.length; i++) {
      catalog.createView(
          Identifier.of(namespace, nsl2ViewNames[i]),
          nsl2ViewSQLs[i],
          catalogName,
          namespace,
          defaultSchema,
          new String[0],
          new String[0],
          new String[0],
          Maps.newHashMap());
    }
    // list views under defaultNS
    Identifier[] l1Views = catalog.listViews(defaultNS);
    assertThat(l1Views.length).isEqualTo(1);
    assertThat(l1Views[0].name()).isEqualTo(view1Name);

    // list views under ns1.nsl2
    Identifier[] l2Views = catalog.listViews(namespace);
    assertThat(l2Views.length).isEqualTo(nsl2ViewSQLs.length);
    for (String name : nsl2ViewNames) {
      assertThat(Arrays.asList(l2Views)).contains(Identifier.of(namespace, name));
    }
  }

  @Test
  void testIcebergTableOperations() throws Exception {
    Identifier identifier = Identifier.of(defaultNS, "iceberg-table");
    createAndValidateGenericTableWithLoad(catalog, identifier, defaultSchema, "iceberg");

    // load the table
    Table table = catalog.loadTable(identifier);
    // verify iceberg SparkTable is loaded
    assertThat(table).isInstanceOf(SparkTable.class);

    Identifier[] icebergTables = catalog.listTables(defaultNS);
    assertThat(icebergTables.length).isEqualTo(1);
    assertThat(icebergTables[0]).isEqualTo(Identifier.of(defaultNS, "iceberg-table"));

    // verify create table with the same identifier fails with spark TableAlreadyExistsException
    Map<String, String> newProperties = Maps.newHashMap();
    newProperties.put(PolarisCatalogUtils.TABLE_PROVIDER_KEY, "iceberg");
    newProperties.put(TableCatalog.PROP_LOCATION, "file:///tmp/path/to/table/");
    assertThatThrownBy(
            () -> catalog.createTable(identifier, defaultSchema, new Transform[0], newProperties))
        .isInstanceOf(TableAlreadyExistsException.class);

    // drop the iceberg table
    catalog.dropTable(identifier);
    assertThatThrownBy(() -> catalog.loadTable(identifier))
        .isInstanceOf(NoSuchTableException.class);
    assertThat(catalog.listTables(defaultNS)).isEmpty();
  }

  @Test
  void testTableExistsForIcebergTable() throws Exception {
    Identifier identifier = Identifier.of(defaultNS, "iceberg-exists-table");
    createAndValidateGenericTableWithLoad(catalog, identifier, defaultSchema, "iceberg");

    assertThat(catalog.tableExists(identifier)).isTrue();
    assertThat(catalog.tableExists(Identifier.of(defaultNS, "missing-table"))).isFalse();
  }

  @Test
  void testIcebergWriteDistributionResolvesPartitionTransforms() throws Exception {
    Identifier identifier = Identifier.of(defaultNS, "iceberg-bucketed-table");
    Map<String, String> properties = Maps.newHashMap();
    properties.put(PolarisCatalogUtils.TABLE_PROVIDER_KEY, "iceberg");
    properties.put(TableCatalog.PROP_LOCATION, "file:///tmp/iceberg/path/to/bucketed-table/");
    Table table =
        catalog.createTable(
            identifier, defaultSchema, new Transform[] {Expressions.bucket(16, "id")}, properties);

    // Spark plans a write by resolving the clustering requested by Iceberg (hash distribution is
    // the default for partitioned tables) through the FunctionCatalog of the table's catalog.
    SparkWriteRequirements requirements =
        SparkWriteUtil.writeRequirements(
            ((SparkTable) table).table(), DistributionMode.HASH, false, 0L);
    Expression[] clustering = ((ClusteredDistribution) requirements.distribution()).clustering();
    assertThat(clustering).isNotEmpty();
    DataSourceV2Relation relation =
        DataSourceV2Relation.create(table, Option.apply(catalog), Option.apply(identifier));
    for (Expression expression : clustering) {
      assertThat(V2ExpressionUtils.toCatalyst(expression, relation, relation.funCatalog()))
          .isInstanceOf(TransformExpression.class);
    }
  }

  @Test
  void testFunctionCatalogForwardsIcebergTransforms() throws Exception {
    Identifier[] functions = catalog.listFunctions(new String[0]);
    assertThat(functions).extracting(Identifier::name).contains("bucket", "days", "truncate");

    Identifier bucket = Identifier.of(new String[0], "bucket");
    assertThat(catalog.loadFunction(bucket)).isNotNull();
    assertThat(catalog.functionExists(bucket)).isTrue();

    Identifier unknown = Identifier.of(new String[] {"system"}, "undefined_function");
    assertThatThrownBy(() -> catalog.loadFunction(unknown))
        .isInstanceOf(NoSuchFunctionException.class);
    assertThat(catalog.functionExists(unknown)).isFalse();
  }

  @Test
  void testLoadIcebergTableWithVersionAndTimestamp() throws Exception {
    Identifier identifier = Identifier.of(defaultNS, "iceberg-time-travel-table");
    createAndValidateGenericTableWithLoad(catalog, identifier, defaultSchema, "iceberg");

    TableIdentifier tableIdentifier =
        TableIdentifier.of(Namespace.of(defaultNS), identifier.name());
    Catalog icebergCatalog = catalog.icebergsSparkCatalog.icebergCatalog();
    icebergCatalog
        .loadTable(tableIdentifier)
        .newFastAppend()
        .appendFile(
            DataFiles.builder(PartitionSpec.unpartitioned())
                .withPath("file:///tmp/iceberg/path/to/table/data/file-1.parquet")
                .withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(10)
                .withRecordCount(1)
                .build())
        .commit();
    Snapshot snapshot = icebergCatalog.loadTable(tableIdentifier).currentSnapshot();

    // VERSION AS OF <snapshot-id>
    Table tableAtVersion = catalog.loadTable(identifier, String.valueOf(snapshot.snapshotId()));
    assertThat(tableAtVersion).isInstanceOf(SparkTable.class);
    assertThat(((SparkTable) tableAtVersion).snapshotId()).isEqualTo(snapshot.snapshotId());

    // TIMESTAMP AS OF <timestamp>, Spark passes the timestamp in microseconds
    Table tableAtTimestamp =
        catalog.loadTable(identifier, TimeUnit.MILLISECONDS.toMicros(snapshot.timestampMillis()));
    assertThat(tableAtTimestamp).isInstanceOf(SparkTable.class);
    assertThat(((SparkTable) tableAtTimestamp).snapshotId()).isEqualTo(snapshot.snapshotId());
  }

  @Test
  void testLoadTableWithVersionThrowsWhenTableIsMissing() {
    Identifier missing = Identifier.of(defaultNS, "missing-time-travel-table");
    assertThatThrownBy(() -> catalog.loadTable(missing, "1"))
        .isInstanceOf(NoSuchTableException.class);
    assertThatThrownBy(() -> catalog.loadTable(missing, 1L))
        .isInstanceOf(NoSuchTableException.class);
  }

  @ParameterizedTest
  @ValueSource(strings = {"delta", "hudi", "csv", "paimon"})
  void testCreateAndLoadGenericTable(String format) throws Exception {
    Identifier identifier = Identifier.of(defaultNS, "generic-test-table");
    createAndValidateGenericTableWithLoad(catalog, identifier, defaultSchema, format);

    Identifier[] icebergTables = catalog.listTables(defaultNS);
    assertThat(icebergTables.length).isEqualTo(1);
    assertThat(icebergTables[0]).isEqualTo(Identifier.of(defaultNS, "generic-test-table"));

    Map<String, String> newProperties = Maps.newHashMap();
    newProperties.put(PolarisCatalogUtils.TABLE_PROVIDER_KEY, "parquet");
    newProperties.put(TableCatalog.PROP_LOCATION, "file:///tmp/path/to/table/");
    assertThatThrownBy(
            () -> catalog.createTable(identifier, defaultSchema, new Transform[0], newProperties))
        .isInstanceOf(TableAlreadyExistsException.class);

    catalog.dropTable(identifier);
    assertThatThrownBy(() -> catalog.loadTable(identifier))
        .isInstanceOf(NoSuchTableException.class);
    assertThat(catalog.listTables(defaultNS)).isEmpty();
  }

  @Test
  void testFailedDeltaCreateClearsDelegatedCreateProperties() throws Exception {
    Identifier deltaIdent = Identifier.of(defaultNS, "delta-table");
    createAndValidateGenericTableWithLoad(catalog, deltaIdent, defaultSchema, "delta");

    // Creating the same Delta table again fails inside the delegated Delta create.
    Map<String, String> deltaProperties = Maps.newHashMap();
    deltaProperties.put(PolarisCatalogUtils.TABLE_PROVIDER_KEY, "delta");
    deltaProperties.put(TableCatalog.PROP_LOCATION, "file:///tmp/delta/path/to/table/delta-table/");
    deltaProperties.put("failed-create-key", "failed-create-value");
    assertThatThrownBy(
            () -> catalog.createTable(deltaIdent, defaultSchema, new Transform[0], deltaProperties))
        .isInstanceOf(TableAlreadyExistsException.class);

    // A later create on the same thread must not pick up the properties of the failed one.
    Map<String, String> csvProperties = Maps.newHashMap();
    csvProperties.put(PolarisCatalogUtils.TABLE_PROVIDER_KEY, "csv");
    csvProperties.put(TableCatalog.PROP_LOCATION, "file:///tmp/csv/path/to/table/csv-table/");
    try (MockedStatic<PolarisCatalogUtils> ignored =
        Mockito.mockStatic(PolarisCatalogUtils.class)) {
      catalog.polarisSparkCatalog.createTable(
          Identifier.of(defaultNS, "csv-table"), defaultSchema, new Transform[0], csvProperties);
    }
    PolarisInMemoryCatalog polarisCatalog =
        ((InMemoryIcebergSparkCatalog) catalog.icebergsSparkCatalog).getInMemoryCatalog();
    assertThat(polarisCatalog.loadGenericTable(TableIdentifier.of("ns", "csv-table")).properties())
        .containsExactlyInAnyOrderEntriesOf(csvProperties);
  }

  @Test
  void testPaimonCreateRollsBackWhenCreatedTableHasNoLocation() throws Exception {
    Identifier identifier = Identifier.of(defaultNS, "paimon-missing-location");
    Map<String, String> properties = Maps.newHashMap();
    properties.put(PolarisCatalogUtils.TABLE_PROVIDER_KEY, "paimon");

    PaimonHelper originalHelper = catalog.paimonHelper;
    originalHelper.ensureNamespaceExists(defaultNS);
    TableCatalog paimonCatalog = Mockito.spy(originalHelper.loadPaimonCatalog());
    PaimonHelper testHelper = Mockito.mock(PaimonHelper.class);
    Mockito.when(testHelper.loadPaimonCatalog()).thenReturn(paimonCatalog);
    PolarisSparkCatalog originalPolarisCatalog = catalog.polarisSparkCatalog;
    PolarisSparkCatalog polarisCatalog = Mockito.spy(originalPolarisCatalog);
    catalog.paimonHelper = testHelper;
    catalog.polarisSparkCatalog = polarisCatalog;

    try {
      assertThatThrownBy(
              () -> catalog.createTable(identifier, defaultSchema, new Transform[0], properties))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("do not contain a location");
      Mockito.verify(paimonCatalog).dropTable(identifier);
      Mockito.verify(polarisCatalog, Mockito.never())
          .registerGenericTable(
              Mockito.any(), Mockito.anyString(), Mockito.anyString(), Mockito.anyMap());
      assertThat(paimonCatalog.tableExists(identifier)).isFalse();
    } finally {
      catalog.paimonHelper = originalHelper;
      catalog.polarisSparkCatalog = originalPolarisCatalog;
    }
  }

  @ParameterizedTest
  @ValueSource(classes = {TableAlreadyExistsException.class, NoSuchNamespaceException.class})
  void testPaimonRegistrationDoesNotRetryNonRetryableFailures(
      Class<? extends Exception> failureType) throws Exception {
    Identifier identifier =
        Identifier.of(defaultNS, "paimon-registration-" + failureType.getSimpleName());
    Map<String, String> properties = Maps.newHashMap();
    properties.put(PolarisCatalogUtils.TABLE_PROVIDER_KEY, "paimon");
    properties.put(TableCatalog.PROP_LOCATION, "file:///tmp/paimon-registration/");

    PaimonHelper originalHelper = catalog.paimonHelper;
    originalHelper.ensureNamespaceExists(defaultNS);
    TableCatalog paimonCatalog = Mockito.spy(originalHelper.loadPaimonCatalog());
    PaimonHelper testHelper = Mockito.mock(PaimonHelper.class);
    Mockito.when(testHelper.loadPaimonCatalog()).thenReturn(paimonCatalog);
    PolarisSparkCatalog originalPolarisCatalog = catalog.polarisSparkCatalog;
    PolarisSparkCatalog failingPolarisCatalog = Mockito.spy(originalPolarisCatalog);
    Exception registrationFailure =
        failureType == TableAlreadyExistsException.class
            ? new TableAlreadyExistsException(identifier)
            : new NoSuchNamespaceException(defaultNS);
    Mockito.doThrow(registrationFailure)
        .when(failingPolarisCatalog)
        .registerGenericTable(
            Mockito.eq(identifier), Mockito.eq("paimon"), Mockito.anyString(), Mockito.anyMap());
    catalog.paimonHelper = testHelper;
    catalog.polarisSparkCatalog = failingPolarisCatalog;

    try {
      assertThatThrownBy(
              () -> catalog.createTable(identifier, defaultSchema, new Transform[0], properties))
          .isSameAs(registrationFailure);
      Mockito.verify(failingPolarisCatalog)
          .registerGenericTable(
              Mockito.eq(identifier), Mockito.eq("paimon"), Mockito.anyString(), Mockito.anyMap());
      Mockito.verify(paimonCatalog).dropTable(identifier);
      assertThat(paimonCatalog.tableExists(identifier)).isFalse();
    } finally {
      catalog.paimonHelper = originalHelper;
      catalog.polarisSparkCatalog = originalPolarisCatalog;
    }
  }

  @Test
  void testPaimonRegistrationRetriesThreeTimesAndRollsBackOnce() throws Exception {
    Identifier identifier = Identifier.of(defaultNS, "paimon-registration-retry");
    Map<String, String> properties = Maps.newHashMap();
    properties.put(PolarisCatalogUtils.TABLE_PROVIDER_KEY, "paimon");
    properties.put(TableCatalog.PROP_LOCATION, "file:///tmp/paimon-registration-retry/");

    PaimonHelper originalHelper = catalog.paimonHelper;
    originalHelper.ensureNamespaceExists(defaultNS);
    TableCatalog paimonCatalog = Mockito.spy(originalHelper.loadPaimonCatalog());
    PaimonHelper testHelper = Mockito.mock(PaimonHelper.class);
    Mockito.when(testHelper.loadPaimonCatalog()).thenReturn(paimonCatalog);
    PolarisSparkCatalog originalPolarisCatalog = catalog.polarisSparkCatalog;
    PolarisSparkCatalog failingPolarisCatalog = Mockito.spy(originalPolarisCatalog);
    Mockito.doThrow(new RuntimeException("transient registration failure"))
        .when(failingPolarisCatalog)
        .registerGenericTable(
            Mockito.eq(identifier), Mockito.eq("paimon"), Mockito.anyString(), Mockito.anyMap());
    catalog.paimonHelper = testHelper;
    catalog.polarisSparkCatalog = failingPolarisCatalog;

    try {
      assertThatThrownBy(
              () -> catalog.createTable(identifier, defaultSchema, new Transform[0], properties))
          .isInstanceOf(RuntimeException.class)
          .hasMessageContaining("after 4 attempts");
      Mockito.verify(failingPolarisCatalog, Mockito.times(4))
          .registerGenericTable(
              Mockito.eq(identifier), Mockito.eq("paimon"), Mockito.anyString(), Mockito.anyMap());
      Mockito.verify(paimonCatalog).dropTable(identifier);
      assertThat(paimonCatalog.tableExists(identifier)).isFalse();
    } finally {
      catalog.paimonHelper = originalHelper;
      catalog.polarisSparkCatalog = originalPolarisCatalog;
    }
  }

  @Test
  void testMixedTables() throws Exception {
    // create two iceberg tables, and three non-iceberg tables
    String[] tableNames =
        new String[] {"iceberg1", "iceberg2", "delta1", "csv1", "delta2", "hudi1", "hudi2"};
    String[] tableFormats = new String[] {"iceberg", null, "delta", "csv", "delta", "hudi", "hudi"};
    for (int i = 0; i < tableNames.length; i++) {
      Identifier identifier = Identifier.of(defaultNS, tableNames[i]);
      createAndValidateGenericTableWithLoad(catalog, identifier, defaultSchema, tableFormats[i]);
    }

    // list all tables
    Identifier[] tableIdents = catalog.listTables(defaultNS);
    assertThat(tableIdents.length).isEqualTo(tableNames.length);
    for (String name : tableNames) {
      assertThat(tableIdents).contains(Identifier.of(defaultNS, name));
    }

    // drop iceberg2 and delta1 table
    catalog.dropTable(Identifier.of(defaultNS, "iceberg2"));
    catalog.dropTable(Identifier.of(defaultNS, "delta2"));
    catalog.dropTable(Identifier.of(defaultNS, "hudi2"));

    String[] remainingTableNames = new String[] {"iceberg1", "delta1", "csv1", "hudi1"};
    Identifier[] remainingTableIndents = catalog.listTables(defaultNS);
    assertThat(remainingTableIndents.length).isEqualTo(remainingTableNames.length);
    for (String name : remainingTableNames) {
      assertThat(tableIdents).contains(Identifier.of(defaultNS, name));
    }

    // drop the remaining tables
    for (String name : remainingTableNames) {
      catalog.dropTable(Identifier.of(defaultNS, name));
    }
    assertThat(catalog.listTables(defaultNS)).isEmpty();
  }

  @Test
  void testAlterAndRenameTable() throws Exception {
    String icebergTableName = "iceberg-table";
    String deltaTableName = "delta-table";
    String csvTableName = "csv-table";
    String hudiTableName = "hudi-table";
    Identifier icebergIdent = Identifier.of(defaultNS, icebergTableName);
    Identifier deltaIdent = Identifier.of(defaultNS, deltaTableName);
    Identifier csvIdent = Identifier.of(defaultNS, csvTableName);
    Identifier hudiIdent = Identifier.of(defaultNS, hudiTableName);
    createAndValidateGenericTableWithLoad(catalog, icebergIdent, defaultSchema, "iceberg");
    createAndValidateGenericTableWithLoad(catalog, deltaIdent, defaultSchema, "delta");
    createAndValidateGenericTableWithLoad(catalog, csvIdent, defaultSchema, "csv");
    createAndValidateGenericTableWithLoad(catalog, hudiIdent, defaultSchema, "hudi");

    // verify alter iceberg table
    Table newIcebergTable =
        catalog.alterTable(icebergIdent, TableChange.setProperty("iceberg_key", "iceberg_value"));
    assertThat(newIcebergTable).isInstanceOf(SparkTable.class);
    assertThat(newIcebergTable.properties()).contains(Map.entry("iceberg_key", "iceberg_value"));

    // verify rename iceberg table works
    Identifier newIcebergIdent = Identifier.of(defaultNS, "new-iceberg-table");
    catalog.renameTable(icebergIdent, newIcebergIdent);
    assertThatThrownBy(() -> catalog.loadTable(icebergIdent))
        .isInstanceOf(NoSuchTableException.class);
    Table icebergTable = catalog.loadTable(newIcebergIdent);
    assertThat(icebergTable).isInstanceOf(SparkTable.class);

    // verify alter delta table is a no-op, and alter csv table throws an exception
    SQLConf conf = new SQLConf();
    try (MockedStatic<DataSource> mockedStaticDS = Mockito.mockStatic(DataSource.class);
        MockedStatic<DataSourceV2Utils> mockedStaticDSV2 =
            Mockito.mockStatic(DataSourceV2Utils.class)) {
      SessionState mockedState = Mockito.mock(SessionState.class);
      Mockito.when(mockedSession.sessionState()).thenReturn(mockedState);
      Mockito.when(mockedState.conf()).thenReturn(conf);

      // Mock SessionCatalog for Hudi support
      org.apache.spark.sql.catalyst.catalog.SessionCatalog mockedSessionCatalog =
          Mockito.mock(org.apache.spark.sql.catalyst.catalog.SessionCatalog.class);
      Mockito.when(mockedState.catalog()).thenReturn(mockedSessionCatalog);

      TableProvider deltaProvider = Mockito.mock(TableProvider.class);
      mockedStaticDS
          .when(() -> DataSource.lookupDataSourceV2(Mockito.eq("delta"), Mockito.any()))
          .thenReturn(Option.apply(deltaProvider));
      V1Table deltaTable = Mockito.mock(V1Table.class);
      Map<String, String> deltaProps = Maps.newHashMap();
      deltaProps.put(PolarisCatalogUtils.TABLE_PROVIDER_KEY, "delta");
      deltaProps.put(TableCatalog.PROP_LOCATION, "file:///tmp/delta/path/to/table/test-delta/");
      Mockito.when(deltaTable.properties()).thenReturn(deltaProps);
      mockedStaticDSV2
          .when(() ->
              DataSourceV2Utils.getTableFromProvider(
                  Mockito.eq(deltaProvider), Mockito.any(), Mockito.any()))
          .thenReturn(deltaTable);

      Table delta =
          catalog.alterTable(deltaIdent, TableChange.setProperty("delta_key", "delta_value"));
      assertThat(delta).isInstanceOf(V1Table.class);

      TableProvider csvProvider = Mockito.mock(TableProvider.class);
      mockedStaticDS
          .when(() -> DataSource.lookupDataSourceV2(Mockito.eq("csv"), Mockito.any()))
          .thenReturn(Option.apply(csvProvider));
      Map<String, String> csvProps = Maps.newHashMap();
      csvProps.put(PolarisCatalogUtils.TABLE_PROVIDER_KEY, "csv");
      V1Table csvTable = Mockito.mock(V1Table.class);
      Mockito.when(csvTable.properties()).thenReturn(csvProps);
      mockedStaticDSV2
          .when(() ->
              DataSourceV2Utils.getTableFromProvider(
                  Mockito.eq(csvProvider), Mockito.any(), Mockito.any()))
          .thenReturn(csvTable);
      assertThatThrownBy(
              () -> catalog.alterTable(csvIdent, TableChange.setProperty("csv_key", "scv_value")))
          .isInstanceOf(UnsupportedOperationException.class);
    }

    // verify rename non-iceberg table is not supported
    assertThatThrownBy(
            () -> catalog.renameTable(deltaIdent, Identifier.of(defaultNS, "new-delta-table")))
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(
            () -> catalog.renameTable(csvIdent, Identifier.of(defaultNS, "new-csv-table")))
        .isInstanceOf(UnsupportedOperationException.class);
  }

  @Test
  void testPurgeInvalidateTable() throws Exception {
    Identifier icebergIdent = Identifier.of(defaultNS, "iceberg-table");
    Identifier deltaIdent = Identifier.of(defaultNS, "delta-table");
    Identifier hudiIdent = Identifier.of(defaultNS, "hudi-table");
    createAndValidateGenericTableWithLoad(catalog, icebergIdent, defaultSchema, "iceberg");
    createAndValidateGenericTableWithLoad(catalog, deltaIdent, defaultSchema, "delta");
    createAndValidateGenericTableWithLoad(catalog, hudiIdent, defaultSchema, "hudi");
    // test invalidate table is a no op today
    catalog.invalidateTable(icebergIdent);
    catalog.invalidateTable(deltaIdent);
    catalog.invalidateTable(hudiIdent);

    Identifier[] tableIdents = catalog.listTables(defaultNS);
    assertThat(tableIdents.length).isEqualTo(3);

    // verify purge tables drops the table
    catalog.purgeTable(deltaIdent);
    catalog.purgeTable(hudiIdent);
    assertThat(catalog.listTables(defaultNS).length).isEqualTo(1);

    // purge iceberg table triggers file deletion
    try (MockedStatic<SparkActions> mockedStaticActions = Mockito.mockStatic(SparkActions.class)) {
      SparkActions actions = Mockito.mock(SparkActions.class);
      DeleteReachableFilesSparkAction deleteAction =
          Mockito.mock(DeleteReachableFilesSparkAction.class);
      mockedStaticActions.when(SparkActions::get).thenReturn(actions);
      Mockito.when(actions.deleteReachableFiles(Mockito.any())).thenReturn(deleteAction);
      Mockito.when(deleteAction.io(Mockito.any())).thenReturn(deleteAction);
      Mockito.when(deleteAction.execute())
          .thenReturn(Mockito.mock(DeleteReachableFiles.Result.class));

      catalog.purgeTable(icebergIdent);
    }
    assertThat(catalog.listTables(defaultNS).length).isEqualTo(0);
  }

  @Test
  void testPurgeIcebergTableWhenGenericTablesDisabled() throws Exception {
    Identifier identifier = Identifier.of(defaultNS, "iceberg-purge-without-generic-tables");
    createAndValidateGenericTableWithLoad(catalog, identifier, defaultSchema, "iceberg");

    PolarisSparkCatalog originalPolarisCatalog = catalog.polarisSparkCatalog;
    PolarisSparkCatalog disabledGenericTablesCatalog = Mockito.spy(originalPolarisCatalog);
    Mockito.doThrow(new UnsupportedOperationException("Generic Table endpoint is disabled"))
        .when(disabledGenericTablesCatalog)
        .getTableFormat(identifier);
    catalog.polarisSparkCatalog = disabledGenericTablesCatalog;

    try (MockedStatic<SparkActions> mockedStaticActions = Mockito.mockStatic(SparkActions.class)) {
      SparkActions actions = Mockito.mock(SparkActions.class);
      DeleteReachableFilesSparkAction deleteAction =
          Mockito.mock(DeleteReachableFilesSparkAction.class);
      mockedStaticActions.when(SparkActions::get).thenReturn(actions);
      Mockito.when(actions.deleteReachableFiles(Mockito.any())).thenReturn(deleteAction);
      Mockito.when(deleteAction.io(Mockito.any())).thenReturn(deleteAction);
      Mockito.when(deleteAction.execute())
          .thenReturn(Mockito.mock(DeleteReachableFiles.Result.class));

      assertThat(catalog.purgeTable(identifier)).isTrue();
      Mockito.verify(disabledGenericTablesCatalog, Mockito.never()).getTableFormat(identifier);
    } finally {
      catalog.polarisSparkCatalog = originalPolarisCatalog;
    }
    assertThat(catalog.icebergsSparkCatalog.tableExists(identifier)).isFalse();
  }

  @Test
  void testPaimonPurgeRemovesBothCatalogEntries() throws Exception {
    Identifier identifier = Identifier.of(defaultNS, "paimon-purge-table");
    createAndValidateGenericTableWithLoad(catalog, identifier, defaultSchema, "paimon");
    TableCatalog paimonCatalog = catalog.paimonHelper.loadPaimonCatalog();

    assertThat(catalog.polarisSparkCatalog.getTableFormat(identifier)).isEqualTo("paimon");
    assertThat(paimonCatalog.tableExists(identifier)).isTrue();
    assertThat(catalog.purgeTable(identifier)).isTrue();
    assertThatThrownBy(() -> catalog.polarisSparkCatalog.getTableFormat(identifier))
        .isInstanceOf(NoSuchTableException.class);
    assertThat(paimonCatalog.tableExists(identifier)).isFalse();
  }

  @Test
  void testPaimonPurgePreservesPolarisMetadataWhenPhysicalPurgeFails() throws Exception {
    Identifier identifier = Identifier.of(defaultNS, "paimon-purge-failure-table");
    createAndValidateGenericTableWithLoad(catalog, identifier, defaultSchema, "paimon");

    PaimonHelper originalHelper = catalog.paimonHelper;
    TableCatalog paimonCatalog = originalHelper.loadPaimonCatalog();
    TableCatalog failingPaimonCatalog = Mockito.mock(TableCatalog.class);
    Mockito.when(failingPaimonCatalog.dropTable(identifier))
        .thenThrow(new RuntimeException("physical purge failed"));
    PaimonHelper failingHelper = Mockito.mock(PaimonHelper.class);
    Mockito.when(failingHelper.loadPaimonCatalog()).thenReturn(failingPaimonCatalog);
    catalog.paimonHelper = failingHelper;

    try {
      assertThatThrownBy(() -> catalog.purgeTable(identifier))
          .isInstanceOf(RuntimeException.class)
          .hasMessageContaining("Failed to purge Paimon table");
      assertThat(catalog.polarisSparkCatalog.getTableFormat(identifier)).isEqualTo("paimon");
      assertThat(paimonCatalog.tableExists(identifier)).isTrue();
    } finally {
      catalog.paimonHelper = originalHelper;
      catalog.dropTable(identifier);
    }
  }

  @Test
  void testPaimonPurgeReportsPolarisCleanupFailure() throws Exception {
    Identifier identifier = Identifier.of(defaultNS, "paimon-purge-polaris-failure-table");
    createAndValidateGenericTableWithLoad(catalog, identifier, defaultSchema, "paimon");

    TableCatalog paimonCatalog = catalog.paimonHelper.loadPaimonCatalog();
    PolarisSparkCatalog originalPolarisCatalog = catalog.polarisSparkCatalog;
    PolarisSparkCatalog failingPolarisCatalog = Mockito.spy(originalPolarisCatalog);
    Mockito.doReturn(false).when(failingPolarisCatalog).purgeTable(identifier);
    catalog.polarisSparkCatalog = failingPolarisCatalog;

    try {
      assertThat(catalog.purgeTable(identifier)).isFalse();
      assertThat(paimonCatalog.tableExists(identifier)).isFalse();
      assertThat(originalPolarisCatalog.getTableFormat(identifier)).isEqualTo("paimon");
    } finally {
      catalog.polarisSparkCatalog = originalPolarisCatalog;
      originalPolarisCatalog.dropTable(identifier);
    }
  }

  @Test
  void testPaimonPurgeRethrowsPolarisCleanupException() throws Exception {
    Identifier identifier = Identifier.of(defaultNS, "paimon-purge-polaris-exception-table");
    createAndValidateGenericTableWithLoad(catalog, identifier, defaultSchema, "paimon");

    TableCatalog paimonCatalog = catalog.paimonHelper.loadPaimonCatalog();
    PolarisSparkCatalog originalPolarisCatalog = catalog.polarisSparkCatalog;
    PolarisSparkCatalog failingPolarisCatalog = Mockito.spy(originalPolarisCatalog);
    RuntimeException cleanupFailure = new RuntimeException("Polaris cleanup failed");
    Mockito.doThrow(cleanupFailure).when(failingPolarisCatalog).purgeTable(identifier);
    catalog.polarisSparkCatalog = failingPolarisCatalog;

    try {
      assertThatThrownBy(() -> catalog.purgeTable(identifier)).isSameAs(cleanupFailure);
      assertThat(paimonCatalog.tableExists(identifier)).isFalse();
      assertThat(originalPolarisCatalog.getTableFormat(identifier)).isEqualTo("paimon");
    } finally {
      catalog.polarisSparkCatalog = originalPolarisCatalog;
      originalPolarisCatalog.dropTable(identifier);
    }
  }

  @Test
  void testInvalidatePaimonTableInvalidatesPaimonCatalog() throws Exception {
    Identifier identifier = Identifier.of(defaultNS, "paimon-invalidate-table");
    createAndValidateGenericTableWithLoad(catalog, identifier, defaultSchema, "paimon");
    NoopPaimonCatalog paimonCatalog = (NoopPaimonCatalog) catalog.paimonHelper.loadPaimonCatalog();

    catalog.invalidateTable(identifier);
    // Paimon only supports single-level namespaces, so nested identifiers are not passed on
    catalog.invalidateTable(Identifier.of(new String[] {"ns", "nested"}, "iceberg-table"));

    assertThat(paimonCatalog.invalidatedTables()).containsExactly(identifier);
  }

  @Test
  void testDropPaimonRegistrationWhosePhysicalTableIsMissing() throws Exception {
    Identifier identifier = Identifier.of(defaultNS, "paimon-stale-registration");
    createAndValidateGenericTableWithLoad(catalog, identifier, defaultSchema, "paimon");
    // Leave only the Polaris registration behind, as a DROP TABLE does when the Paimon table was
    // dropped but removing the Polaris entry failed.
    assertThat(catalog.paimonHelper.loadPaimonCatalog().dropTable(identifier)).isTrue();

    // Spark's DROP TABLE only calls dropTable() when tableExists() returns true.
    assertThat(catalog.tableExists(identifier)).isTrue();
    assertThat(catalog.dropTable(identifier)).isTrue();
    assertThat(catalog.tableExists(identifier)).isFalse();
    assertThat(catalog.listTables(defaultNS)).isEmpty();
  }

  private void createAndValidateGenericTableWithLoad(
      InMemorySparkCatalog sparkCatalog, Identifier identifier, StructType schema, String format)
      throws Exception {
    Map<String, String> properties = Maps.newHashMap();
    properties.put(PolarisCatalogUtils.TABLE_PROVIDER_KEY, format);
    properties.put(
        TableCatalog.PROP_LOCATION,
        String.format("file:///tmp/%s/path/to/table/%s/", format, identifier.name()));

    if (PolarisCatalogUtils.useIceberg(format)) {
      Table createdTable =
          sparkCatalog.createTable(identifier, schema, new Transform[0], properties);
      Table loadedTable = sparkCatalog.loadTable(identifier);

      // verify iceberg SparkTable is returned for iceberg tables
      assertThat(createdTable).isInstanceOf(SparkTable.class);
      assertThat(loadedTable).isInstanceOf(SparkTable.class);
    } else if (PolarisCatalogUtils.usePaimon(format)) {
      Table createdTable =
          sparkCatalog.createTable(identifier, schema, new Transform[0], properties);
      Table loadedTable = sparkCatalog.loadTable(identifier);

      assertThat(createdTable).isNotNull();
      assertThat(loadedTable).isNotNull();
    } else {
      // For other non-Iceberg tables, use mocking
      try (MockedStatic<DataSource> mockedStaticDS = Mockito.mockStatic(DataSource.class);
          MockedStatic<DataSourceV2Utils> mockedStaticDSV2 =
              Mockito.mockStatic(DataSourceV2Utils.class);
          MockedStatic<PolarisCatalogUtils> mockedStaticUtils =
              Mockito.mockStatic(PolarisCatalogUtils.class)) {

        V1Table table = Mockito.mock(V1Table.class);

        // Mock the routing utility methods
        mockedStaticUtils
            .when(() -> PolarisCatalogUtils.useHudi(Mockito.eq(format)))
            .thenCallRealMethod();
        mockedStaticUtils
            .when(() -> PolarisCatalogUtils.usePaimon(Mockito.eq(format)))
            .thenCallRealMethod();

        if ("hudi".equalsIgnoreCase(format)) {
          // For Hudi tables, mock the loadV1SparkTable instance method to return the mock table
          PolarisCatalogUtils utilsMock = Mockito.mock(PolarisCatalogUtils.class);
          Mockito.when(utilsMock.loadV1SparkTable(Mockito.any(), Mockito.any(), Mockito.any()))
              .thenReturn(table);
          sparkCatalog.polarisSparkCatalog.catalogUtils = utilsMock;
        } else {
          TableProvider provider = Mockito.mock(TableProvider.class);
          mockedStaticDS
              .when(() -> DataSource.lookupDataSourceV2(Mockito.eq(format), Mockito.any()))
              .thenReturn(Option.apply(provider));
          mockedStaticDSV2
              .when(() ->
                  DataSourceV2Utils.getTableFromProvider(
                      Mockito.eq(provider), Mockito.any(), Mockito.any()))
              .thenReturn(table);
          mockedStaticUtils
              .when(() -> PolarisCatalogUtils.loadV2SparkTable(Mockito.any()))
              .thenCallRealMethod();
        }

        Table createdTable =
            sparkCatalog.createTable(identifier, schema, new Transform[0], properties);
        Table loadedTable = sparkCatalog.loadTable(identifier);

        // verify Spark V1 table is returned for non-iceberg tables
        assertThat(createdTable).isInstanceOf(V1Table.class);
        assertThat(loadedTable).isInstanceOf(V1Table.class);
      }
    }
  }
}
