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

import java.nio.file.Path;
import org.apache.polaris.spark.rest.GenericTable;
import org.apache.spark.sql.catalyst.analysis.NoSuchNamespaceException;
import org.junit.jupiter.api.Test;

public class SparkDeltaIT extends SparkDeltaBaseIT {
  @Test
  public void testCreateTableAsSelect() throws Exception {
    String deltatb = getTableNameWithRandomSuffix();
    sql(
        "CREATE TABLE %s USING DELTA LOCATION '%s' "
            + "TBLPROPERTIES ('test-owner' = 'test-user') "
            + "AS SELECT 1 AS id, 'Alice' AS name",
        deltatb, getTableLocation(deltatb));

    try {
      GenericTable table = loadGenericTable(deltatb);
      assertThat(table.format()).isEqualTo("delta");
      assertThat(table.properties()).containsEntry("test-owner", "test-user");
      assertThat(sql("SELECT id, name FROM %s", deltatb))
          .containsExactly(new Object[] {1, "Alice"});
    } finally {
      sql("DROP TABLE %s", deltatb);
    }
  }

  @Test
  public void testDataframeSaveAsTable() throws Exception {
    String deltatb = getTableNameWithRandomSuffix();
    spark
        .sql("SELECT 1 AS id, 'Alice' AS name")
        .write()
        .format("delta")
        .option("path", getTableLocation(deltatb))
        .saveAsTable(deltatb);

    try {
      assertThat(loadGenericTable(deltatb).format()).isEqualTo("delta");
      assertThat(sql("SELECT id, name FROM %s", deltatb))
          .containsExactly(new Object[] {1, "Alice"});
    } finally {
      sql("DROP TABLE %s", deltatb);
    }
  }

  @Test
  public void testCreateTableAsSelectWithoutLocation() {
    String deltatb = getTableNameWithRandomSuffix();
    assertThatThrownBy(() -> sql("CREATE TABLE %s USING DELTA AS SELECT 1 AS id", deltatb))
        .isInstanceOf(UnsupportedOperationException.class);
  }

  @Test
  public void testCreateTableAsSelectWithMissingNamespace() {
    String namespace = generateName("missing");
    String deltatb = getTableNameWithRandomSuffix();
    Path location = Path.of(warehouseDir).resolve(namespace).resolve(deltatb);

    assertThatThrownBy(() ->
            sql(
                "CREATE TABLE %s.%s USING DELTA LOCATION '%s' AS SELECT 1 AS id",
                namespace, deltatb, location))
        .isInstanceOf(NoSuchNamespaceException.class);

    // Delta must not commit any data before namespace validation.
    assertThat(location).doesNotExist();

    sql("CREATE NAMESPACE %s", namespace);
    try {
      sql(
          "CREATE TABLE %s.%s USING DELTA LOCATION '%s' AS SELECT 1 AS id",
          namespace, deltatb, location);

      assertThat(sql("SELECT id FROM %s.%s", namespace, deltatb)).containsExactly(new Object[] {1});
    } finally {
      sql("DROP TABLE IF EXISTS %s.%s", namespace, deltatb);
      sql("DROP NAMESPACE %s", namespace);
    }
  }

  @Test
  public void testDataframeSaveAsTableWithoutPath() {
    String deltatb = getTableNameWithRandomSuffix();
    assertThatThrownBy(
            () -> spark.sql("SELECT 1 AS id").write().format("delta").saveAsTable(deltatb))
        .isInstanceOf(UnsupportedOperationException.class);
  }
}
