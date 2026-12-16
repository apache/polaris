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
package org.apache.polaris.spark.quarkus.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.File;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.commons.io.FileUtils;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.auth.AuthProperties;
import org.apache.iceberg.rest.auth.OAuth2Properties;
import org.apache.polaris.core.admin.model.FileStorageConfigInfo;
import org.apache.polaris.core.admin.model.StorageConfigInfo;
import org.apache.polaris.spark.PolarisRESTCatalog;
import org.apache.polaris.spark.rest.GenericTable;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.delta.DeltaAnalysisException;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Metadata;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class SparkDeltaIT extends SparkIntegrationBase {
  private String defaultNs;
  private String tableRootDir;

  @Override
  protected StorageConfigInfo getStorageConfigInfo() {
    return FileStorageConfigInfo.builder()
        .setStorageType(StorageConfigInfo.StorageTypeEnum.FILE)
        .setAllowedLocations(List.of(warehouseDir.toString()))
        .build();
  }

  private String getTableLocation(String tableName) {
    return String.format("%s/%s", tableRootDir, tableName);
  }

  private String getTableNameWithRandomSuffix() {
    return generateName("deltatb");
  }

  @BeforeEach
  public void createDefaultResources() {
    spark.sparkContext().setLogLevel("WARN");
    defaultNs = generateName("delta");
    // create a default namespace
    sql("CREATE NAMESPACE %s", defaultNs);
    sql("USE NAMESPACE %s", defaultNs);
    tableRootDir = Path.of(warehouseDir).resolve(defaultNs).toString();
  }

  @AfterEach
  public void cleanupDeltaData() {
    // clean up delta data
    File dirToDelete = new File(tableRootDir);
    FileUtils.deleteQuietly(dirToDelete);
    sql("DROP NAMESPACE %s", defaultNs);
  }

  @Test
  public void testBasicTableOperations() {
    // create a regular delta table
    String deltatb1 = "deltatb1";
    sql(
        "CREATE TABLE %s (id INT, name STRING) USING DELTA LOCATION '%s'",
        deltatb1, getTableLocation(deltatb1));
    sql("INSERT INTO %s VALUES (1, 'anna'), (2, 'bob')", deltatb1);
    List<Object[]> results = sql("SELECT * FROM %s WHERE id > 1 ORDER BY id DESC", deltatb1);
    assertThat(results.size()).isEqualTo(1);
    assertThat(results.get(0)).isEqualTo(new Object[] {2, "bob"});

    // create a detla table with partition
    String deltatb2 = "deltatb2";
    sql(
        "CREATE TABLE %s (name String, age INT, country STRING) USING DELTA PARTITIONED BY (country) LOCATION '%s'",
        deltatb2, getTableLocation(deltatb2));
    sql(
        "INSERT INTO %s VALUES ('anna', 10, 'US'), ('james', 32, 'US'), ('yan', 16, 'CHINA')",
        deltatb2);
    results = sql("SELECT name, country FROM %s ORDER BY age", deltatb2);
    assertThat(results.size()).isEqualTo(3);
    assertThat(results.get(0)).isEqualTo(new Object[] {"anna", "US"});
    assertThat(results.get(1)).isEqualTo(new Object[] {"yan", "CHINA"});
    assertThat(results.get(2)).isEqualTo(new Object[] {"james", "US"});

    // verify the partition dir is created
    List<String> subDirs = listDirs(getTableLocation(deltatb2));
    assertThat(subDirs).contains("_delta_log", "country=CHINA", "country=US");

    // test listTables
    List<Object[]> tables = sql("SHOW TABLES");
    assertThat(tables.size()).isEqualTo(2);
    assertThat(tables)
        .contains(
            new Object[] {defaultNs, deltatb1, false}, new Object[] {defaultNs, deltatb2, false});

    sql("DROP TABLE %s", deltatb1);
    sql("DROP TABLE %s", deltatb2);
    tables = sql("SHOW TABLES");
    assertThat(tables.size()).isEqualTo(0);
  }

  @Test
  public void testAlterOperations() {
    String deltatb = getTableNameWithRandomSuffix();
    sql(
        "CREATE TABLE %s (id INT, name STRING) USING DELTA LOCATION '%s'",
        deltatb, getTableLocation(deltatb));
    sql("INSERT INTO %s VALUES (1, 'anna'), (2, 'bob')", deltatb);

    // test alter columns
    // add two new columns to the table
    sql("Alter TABLE %s ADD COLUMNS (city STRING, age INT)", deltatb);
    // add one more row to the table
    sql("INSERT INTO %s VALUES (3, 'john', 'SFO', 20)", deltatb);
    // verify the table now have 4 columns with correct result
    List<Object[]> results = sql("SELECT * FROM %s ORDER BY id", deltatb);
    assertThat(results.size()).isEqualTo(3);
    assertThat(results).contains(new Object[] {1, "anna", null, null});
    assertThat(results).contains(new Object[] {2, "bob", null, null});
    assertThat(results).contains(new Object[] {3, "john", "SFO", 20});

    // drop and rename column require set the delta.columnMapping property
    sql("ALTER TABLE %s SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name')", deltatb);
    // drop column age
    sql("Alter TABLE %s DROP COLUMN age", deltatb);
    // verify the table now have 3 columns with correct result
    results = sql("SELECT * FROM %s ORDER BY id", deltatb);
    assertThat(results.size()).isEqualTo(3);
    assertThat(results).contains(new Object[] {1, "anna", null});
    assertThat(results).contains(new Object[] {2, "bob", null});
    assertThat(results).contains(new Object[] {3, "john", "SFO"});

    // rename column city to address
    sql("Alter TABLE %s RENAME COLUMN city TO address", deltatb);
    // verify column address exists
    results = sql("SELECT id, address FROM %s ORDER BY id", deltatb);
    assertThat(results.size()).isEqualTo(3);
    assertThat(results).contains(new Object[] {1, null});
    assertThat(results).contains(new Object[] {2, null});
    assertThat(results).contains(new Object[] {3, "SFO"});

    // test alter properties
    sql(
        "ALTER TABLE %s SET TBLPROPERTIES ('description' = 'people table', 'test-owner' = 'test-user')",
        deltatb);
    List<Object[]> tableInfo = sql("DESCRIBE TABLE EXTENDED %s", deltatb);
    // find the table properties result
    String properties = null;
    for (Object[] info : tableInfo) {
      if (info[0].equals("Table Properties")) {
        properties = (String) info[1];
        break;
      }
    }
    assertThat(properties).contains("description=people table,test-owner=test-user");
    sql("DROP TABLE %s", deltatb);
  }

  @Test
  public void testCreateTablePropertiesPersistedInPolaris() throws Exception {
    String deltatb = getTableNameWithRandomSuffix();
    sql(
        "CREATE TABLE %s (id INT, name STRING) USING DELTA LOCATION '%s' "
            + "TBLPROPERTIES ('test-owner' = 'test-user', 'enabled-read-table-formats' = 'ICEBERG')",
        deltatb, getTableLocation(deltatb));

    // Read the generic table directly from the Polaris server. DESCRIBE TABLE EXTENDED reads the
    // properties from the Delta log and would not reveal whether Polaris stored them.
    try (PolarisRESTCatalog polarisCatalog = new PolarisRESTCatalog()) {
      polarisCatalog.initialize(
          catalogName,
          Map.of(
              CatalogProperties.URI,
              endpoints.catalogApiEndpoint().toString(),
              CatalogProperties.WAREHOUSE_LOCATION,
              catalogName,
              AuthProperties.AUTH_TYPE,
              AuthProperties.AUTH_TYPE_OAUTH2,
              OAuth2Properties.TOKEN,
              sparkToken,
              OAuth2Properties.OAUTH2_SERVER_URI,
              endpoints.catalogApiEndpoint() + "/v1/oauth/tokens"));
      GenericTable table =
          polarisCatalog.loadGenericTable(TableIdentifier.of(defaultNs, deltatb));

      assertThat(table.format()).isEqualTo("delta");
      assertThat(table.properties())
          .containsEntry("test-owner", "test-user")
          .containsEntry("enabled-read-table-formats", "ICEBERG");
    } finally {
      sql("DROP TABLE %s", deltatb);
    }
  }

  @Test
  public void testDmlOperations() {
    String deltatb = getTableNameWithRandomSuffix();
    sql(
        "CREATE TABLE %s (id INT, name STRING) USING DELTA LOCATION '%s'",
        deltatb, getTableLocation(deltatb));
    sql("INSERT INTO %s VALUES (1, 'anna'), (2, 'bob'), (3, 'carl')", deltatb);

    // UPDATE is not covered: with IcebergSparkSessionExtensions loaded, Iceberg's row lineage
    // rewrite rule fails with a scala.MatchError on any non-Iceberg V2 table, including Delta
    // tables in spark_catalog.
    sql("DELETE FROM %s WHERE id = 3", deltatb);
    assertThat(sql("SELECT * FROM %s ORDER BY id", deltatb))
        .containsExactly(new Object[] {1, "anna"}, new Object[] {2, "bob"});

    sql(
        "MERGE INTO %s t USING (SELECT 2 AS id, 'bobby' AS name UNION ALL SELECT 4, 'dan') s "
            + "ON t.id = s.id "
            + "WHEN MATCHED THEN UPDATE SET t.name = s.name "
            + "WHEN NOT MATCHED THEN INSERT *",
        deltatb);
    assertThat(sql("SELECT * FROM %s ORDER BY id", deltatb))
        .containsExactly(
            new Object[] {1, "anna"}, new Object[] {2, "bobby"}, new Object[] {4, "dan"});

    sql("DROP TABLE %s", deltatb);
  }

  @Test
  public void testUnsupportedAlterTableOperations() {
    String deltatb = getTableNameWithRandomSuffix();
    sql(
        "CREATE TABLE %s (name String, age INT, country STRING) USING DELTA PARTITIONED BY (country) LOCATION '%s'",
        deltatb, getTableLocation(deltatb));

    // ALTER TABLE ... RENAME TO ... fails
    assertThatThrownBy(() -> sql("ALTER TABLE %s RENAME TO new_delta", deltatb))
        .isInstanceOf(UnsupportedOperationException.class);

    // ALTER TABLE ... SET LOCATION ... fails
    assertThatThrownBy(() -> sql("ALTER TABLE %s SET LOCATION '/tmp/new/path'", deltatb))
        .isInstanceOf(DeltaAnalysisException.class);

    sql("DROP TABLE %s", deltatb);
  }

  @Test
  public void testUnsupportedTableCreateOperations() {
    String deltatb = getTableNameWithRandomSuffix();
    // create delta table with no location
    assertThatThrownBy(() -> sql("CREATE TABLE %s (id INT, name STRING) USING DELTA", deltatb))
        .isInstanceOf(UnsupportedOperationException.class);

    // CTAS with no location
    assertThatThrownBy(() -> sql("CREATE TABLE %s USING DELTA AS SELECT 1 AS id", deltatb))
        .isInstanceOf(UnsupportedOperationException.class);
  }

  @Test
  public void testCreateTableAsSelect() throws Exception {
    String deltatb = getTableNameWithRandomSuffix();
    sql("CREATE TABLE %s USING DELTA LOCATION '%s' "
            + "TBLPROPERTIES ('test-owner' = 'test-user') "
                    + "AS SELECT 1 AS id, 'Alice' As name",
            deltatb, getTableLocation(deltatb));

    try (PolarisRESTCatalog polarisCatalog = new PolarisRESTCatalog()) {
      polarisCatalog.initialize(
              catalogName,
              Map.of(
                      CatalogProperties.URI,
                      endpoints.catalogApiEndpoint().toString(),
                      CatalogProperties.WAREHOUSE_LOCATION,
                      catalogName,
                      AuthProperties.AUTH_TYPE,
                      AuthProperties.AUTH_TYPE_OAUTH2,
                      OAuth2Properties.TOKEN,
                      sparkToken,
                      OAuth2Properties.OAUTH2_SERVER_URI,
                      endpoints.catalogApiEndpoint() + "/v1/oauth/tokens"));

      GenericTable table = polarisCatalog.loadGenericTable(TableIdentifier.of(defaultNs, deltatb));

      assertThat(table.format()).isEqualTo("delta");
      assertThat(table.properties())
              .containsEntry("test-owner", "test-user");

      assertThat(sql("SELECT * FROM %s ORDER BY id", deltatb))
              .containsExactly(new Object[] {1, "Alice"});
    } finally {
      sql("DROP TABLE %s", deltatb);
    }
  }

  @Test
  public void testDataframeSaveOperations() {
    List<Row> data = Arrays.asList(RowFactory.create("Alice", 30), RowFactory.create("Bob", 25));
    StructType schema =
        new StructType(
            new StructField[] {
              new StructField("name", DataTypes.StringType, false, Metadata.empty()),
              new StructField("age", DataTypes.IntegerType, false, Metadata.empty())
            });
    Dataset<Row> df = spark.createDataFrame(data, schema);

    String deltatb = getTableNameWithRandomSuffix();
    // verify regular dataframe saving still works
    df.write().format("delta").save(getTableLocation(deltatb));

    // verify the partition dir is created
    List<String> subDirs = listDirs(getTableLocation(deltatb));
    assertThat(subDirs).contains("_delta_log");

    // verify we can create a table out of the existing delta location
    sql("CREATE TABLE %s USING DELTA LOCATION '%s'", deltatb, getTableLocation(deltatb));
    List<Object[]> tables = sql("SHOW TABLES");
    assertThat(tables.size()).isEqualTo(1);
    assertThat(tables).contains(new Object[] {defaultNs, deltatb, false});

    sql("INSERT INTO %s VALUES ('Anna', 11)", deltatb);

    List<Object[]> results = sql("SELECT * FROM %s ORDER BY name", deltatb);
    assertThat(results.size()).isEqualTo(3);
    assertThat(results.get(0)).isEqualTo(new Object[] {"Alice", 30});
    assertThat(results.get(1)).isEqualTo(new Object[] {"Anna", 11});
    assertThat(results.get(2)).isEqualTo(new Object[] {"Bob", 25});

    sql("DROP TABLE %s", deltatb);
  }

  @Test
  public void testDataframeSaveAsTable() {
    String deltatb = getTableNameWithRandomSuffix();

    Dataset<Row> df = spark.sql("SELECT 1 AS id, 'Alice' AS name");

    df.write()
            .format("delta")
            .option("path", getTableLocation(deltatb))
            .saveAsTable(deltatb);

    try {
      assertThat(sql("SELECT id, name FROM %s", deltatb))
              .containsExactly(new Object[] {1, "Alice"});
    } finally {
        sql("DROP TABLE %s", deltatb);
    }
  }
}
