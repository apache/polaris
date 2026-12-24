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
package org.apache.polaris.persistence.relational.jdbc;

import static org.apache.polaris.containerspec.ContainerSpecHelper.containerSpecHelper;
import static org.apache.polaris.persistence.relational.jdbc.JdbcMetricsReportsPurger.COMMIT_METRICS_REPORT_TABLE;
import static org.apache.polaris.persistence.relational.jdbc.JdbcMetricsReportsPurger.SCAN_METRICS_REPORT_TABLE;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.InputStream;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import org.apache.polaris.test.commons.PostgresRelationalJdbcLifeCycleManagement;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Covers the behavior of {@link JdbcMetricsReportsPurger} that is specific to PostgreSQL. */
@Testcontainers
class JdbcMetricsReportsPurgerPostgresIT {

  private static final String REALM = "realm1";
  private static final Instant CUTOFF = Instant.ofEpochMilli(100);

  @Container
  private static final PostgreSQLContainer POSTGRES =
      new PostgreSQLContainer(
          containerSpecHelper("postgres", PostgresRelationalJdbcLifeCycleManagement.class)
              .dockerImageName(null)
              .asCompatibleSubstituteFor("postgres"));

  private PGSimpleDataSource dataSource;
  private DatasourceOperations datasourceOperations;

  @BeforeEach
  void setUp() throws Exception {
    dataSource = new PGSimpleDataSource();
    dataSource.setURL(POSTGRES.getJdbcUrl());
    dataSource.setUser(POSTGRES.getUsername());
    dataSource.setPassword(POSTGRES.getPassword());
    execute("DROP SCHEMA IF EXISTS polaris_schema CASCADE");
    execute("CREATE SCHEMA polaris_schema");
    dataSource.setCurrentSchema("polaris_schema");
    datasourceOperations =
        new DatasourceOperations(
            dataSource, SimpleRelationalJdbcConfiguration.forDatabaseType(DatabaseType.POSTGRES));
    try (InputStream schemaStream = DatabaseType.POSTGRES.openInitScriptResource()) {
      datasourceOperations.executeScript(schemaStream);
    }
  }

  /** If overlapping purges locked the same reports in different orders, they could deadlock. */
  @ParameterizedTest
  @ValueSource(strings = {SCAN_METRICS_REPORT_TABLE, COMMIT_METRICS_REPORT_TABLE})
  @Timeout(60)
  void purgeLocksReportsInFixedOrder(String table) throws Exception {
    // The first report in the order (timestamp, ID) is report-2, which comes last in the table.
    writeReport(table, "report-1", 1);
    writeReport(table, "report-3", 0);
    writeReport(table, "report-2", 0);
    try (Connection other = dataSource.getConnection();
        Statement statement = other.createStatement()) {
      other.setAutoCommit(false);
      statement.execute("SELECT 1 FROM " + table + " WHERE report_id = 'report-2' FOR UPDATE");

      var purge = CompletableFuture.supplyAsync(() -> purge(table));
      while (!isDeleteWaitingForLock()) {
        assertThat(purge).isNotDone();
        Thread.sleep(50);
      }

      // The purge waits for the first report, so it must not have locked the others yet.
      statement.execute(
          "SELECT 1 FROM " + table + " WHERE report_id <> 'report-2' FOR UPDATE NOWAIT");
      other.commit();

      assertThat(purge.get()).isEqualTo(3);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {SCAN_METRICS_REPORT_TABLE, COMMIT_METRICS_REPORT_TABLE})
  void batchStaysWithinLimitWithOutdatedStatistics(String table) throws Exception {
    // PostgreSQL does not know the reports of the realm yet, so it plans the query for one row.
    execute("ALTER TABLE " + table + " SET (autovacuum_enabled = false)");
    writeReports(table, "realm2", 5000);
    execute("ANALYZE " + table);
    writeReports(table, REALM, 10);

    int deleted =
        datasourceOperations.executeUpdate(
            QueryGenerator.generateDeleteMetricsReportsBeforeQuery(
                DatabaseType.POSTGRES, table, REALM, CUTOFF.toEpochMilli(), 2));

    assertThat(deleted).isEqualTo(2);
  }

  @ParameterizedTest
  @ValueSource(strings = {SCAN_METRICS_REPORT_TABLE, COMMIT_METRICS_REPORT_TABLE})
  void newReportsDoNotWaitForPurge(String table) throws Exception {
    writeReports(table, REALM, 10);
    try (Connection purge = dataSource.getConnection()) {
      purge.setAutoCommit(false);
      int deleted =
          datasourceOperations.execute(
              purge,
              QueryGenerator.generateDeleteMetricsReportsBeforeQuery(
                  DatabaseType.POSTGRES, table, REALM, CUTOFF.toEpochMilli(), 5));
      assertThat(deleted).isEqualTo(5);

      // The batch is not committed yet, so it still holds its locks.
      execute("SET lock_timeout = '1s'; " + insertReports(table, REALM, "'new-report'", 1000, 1));
    }
  }

  private long purge(String table) {
    var purger = new JdbcMetricsReportsPurger(datasourceOperations);
    return table.equals(SCAN_METRICS_REPORT_TABLE)
        ? purger.purgeScanReportsBefore(REALM, CUTOFF, 3)
        : purger.purgeCommitReportsBefore(REALM, CUTOFF, 3);
  }

  private void writeReport(String table, String reportId, long timestampMs) throws SQLException {
    execute(insertReports(table, REALM, "'" + reportId + "'", timestampMs, 1));
  }

  private void writeReports(String table, String realm, int count) throws SQLException {
    execute(insertReports(table, realm, "'report-' || i", 0, count));
  }

  /** The report ID is an SQL expression of {@code i}, from 1 to {@code count}. */
  private static String insertReports(
      String table, String realm, String reportId, long timestampMs, int count) {
    boolean scan = table.equals(SCAN_METRICS_REPORT_TABLE);
    return String.format(
        "INSERT INTO %s (realm_id, report_id, catalog_id, table_id, timestamp_ms%s)"
            + " SELECT '%s', %s, 1, 1, %d%s FROM generate_series(1, %d) i",
        table,
        scan ? "" : ", snapshot_id, operation",
        realm,
        reportId,
        timestampMs,
        scan ? "" : ", 1, 'append'",
        count);
  }

  private void execute(String sql) throws SQLException {
    try (Connection connection = dataSource.getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute(sql);
    }
  }

  private boolean isDeleteWaitingForLock() throws SQLException {
    try (Connection connection = dataSource.getConnection();
        Statement statement = connection.createStatement();
        ResultSet resultSet =
            statement.executeQuery(
                "SELECT 1 FROM pg_stat_activity"
                    + " WHERE wait_event_type = 'Lock' AND query LIKE 'DELETE FROM %'")) {
      return resultSet.next();
    }
  }
}
