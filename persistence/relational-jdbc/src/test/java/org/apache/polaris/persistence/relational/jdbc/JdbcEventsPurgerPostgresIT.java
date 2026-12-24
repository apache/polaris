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
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.InputStream;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import org.apache.polaris.test.commons.PostgresRelationalJdbcLifeCycleManagement;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Covers the behavior of {@link JdbcEventsPurger} that is specific to PostgreSQL. */
@Testcontainers
class JdbcEventsPurgerPostgresIT {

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
  private JdbcEventsPurger purger;

  @BeforeEach
  void setUp() throws Exception {
    useSchema("polaris_schema");
  }

  private void useSchema(String schema) throws Exception {
    dataSource = new PGSimpleDataSource();
    dataSource.setURL(POSTGRES.getJdbcUrl());
    dataSource.setUser(POSTGRES.getUsername());
    dataSource.setPassword(POSTGRES.getPassword());
    String quoted = '"' + schema + '"';
    execute("DROP SCHEMA IF EXISTS " + quoted + " CASCADE");
    execute("CREATE SCHEMA " + quoted);
    dataSource.setCurrentSchema(quoted);
    datasourceOperations =
        new DatasourceOperations(
            dataSource, SimpleRelationalJdbcConfiguration.forDatabaseType(DatabaseType.POSTGRES));
    try (InputStream schemaStream = DatabaseType.POSTGRES.openInitScriptResource()) {
      datasourceOperations.executeScript(schemaStream);
    }
    purger = new JdbcEventsPurger(datasourceOperations);
  }

  @ParameterizedTest
  @ValueSource(strings = {"polaris_schema", "Mixed-Case"})
  void createPurgeIndexStatementCreatesAnAcceptedIndex(String schema) throws Exception {
    useSchema(schema);
    assertThat(purger.hasPurgeIndex()).isFalse();

    String statement = purger.createPurgeIndexStatement();
    assertThat(statement).startsWith("CREATE INDEX CONCURRENTLY IF NOT EXISTS ");
    execute(statement);

    assertThat(purger.hasPurgeIndex()).isTrue();
  }

  @Test
  void rejectsPartialIndex() throws Exception {
    execute("CREATE INDEX ON events (realm_id, timestamp_ms) WHERE realm_id = 'realm2'");

    assertThat(purger.hasPurgeIndex()).isFalse();
  }

  @Test
  void rejectsInvalidIndexLeftByFailedConcurrentBuild() throws Exception {
    writeOldEvents(2);
    // The build fails because both events have the same timestamp, and leaves an invalid index.
    assertThatThrownBy(() ->
            execute(
                "CREATE UNIQUE INDEX CONCURRENTLY idx_events_realm_timestamp"
                    + " ON events (realm_id, timestamp_ms)"))
        .isInstanceOf(SQLException.class);
    // Because of IF NOT EXISTS, this does not replace the invalid index.
    execute(purger.createPurgeIndexStatement());

    assertThat(purger.hasPurgeIndex()).isFalse();
  }

  @Test
  @Timeout(60)
  void purgeDeletesRemainingEventsAfterOverlappingDelete() throws Exception {
    writeOldEvents(10);
    try (Connection other = dataSource.getConnection();
        Statement statement = other.createStatement()) {
      other.setAutoCommit(false);
      // Another purge has deleted the first events, but has not committed yet.
      statement.execute("DELETE FROM events WHERE event_id IN ('event-1', 'event-2')");

      var purge = CompletableFuture.supplyAsync(() -> purger.purgeEventsBefore(REALM, CUTOFF, 2));
      awaitDeleteWaitingForLock(purge);
      other.commit();

      assertThat(purge.get()).isEqualTo(8);
    }
    assertThat(queryForLong("SELECT count(*) FROM events")).isZero();
  }

  /** If overlapping purges locked the same events in different orders, they could deadlock. */
  @Test
  @Timeout(60)
  void purgeLocksEventsInFixedOrder() throws Exception {
    // The first event in the order (timestamp, ID) is event-2, which comes last in the table.
    writeEvent("event-1", 1);
    writeEvent("event-3", 0);
    writeEvent("event-2", 0);
    try (Connection other = dataSource.getConnection();
        Statement statement = other.createStatement()) {
      other.setAutoCommit(false);
      statement.execute("SELECT 1 FROM events WHERE event_id = 'event-2' FOR UPDATE");

      var purge = CompletableFuture.supplyAsync(() -> purger.purgeEventsBefore(REALM, CUTOFF, 3));
      awaitDeleteWaitingForLock(purge);

      // The purge waits for the first event, so it must not have locked the others yet.
      statement.execute("SELECT 1 FROM events WHERE event_id <> 'event-2' FOR UPDATE NOWAIT");
      other.commit();

      assertThat(purge.get()).isEqualTo(3);
    }
  }

  @Test
  void batchStaysWithinLimitWithOutdatedStatistics() throws Exception {
    // PostgreSQL does not know the events of the realm yet, so it plans the query for one row.
    execute(purger.createPurgeIndexStatement());
    execute("ALTER TABLE events SET (autovacuum_enabled = false)");
    execute(insertEvents("realm2", "'other-' || i", 0, 5000));
    execute("ANALYZE events");
    writeOldEvents(10);

    int deleted =
        datasourceOperations.executeUpdate(
            QueryGenerator.generateDeleteEventsBeforeQuery(
                DatabaseType.POSTGRES, REALM, CUTOFF.toEpochMilli(), 2));

    assertThat(deleted).isEqualTo(2);
  }

  @Test
  void newEventsDoNotWaitForPurge() throws Exception {
    writeOldEvents(10);
    try (Connection purge = dataSource.getConnection()) {
      purge.setAutoCommit(false);
      int deleted =
          datasourceOperations.execute(
              purge,
              QueryGenerator.generateDeleteEventsBeforeQuery(
                  DatabaseType.POSTGRES, REALM, CUTOFF.toEpochMilli(), 5));
      assertThat(deleted).isEqualTo(5);

      // The batch is not committed yet, so it still holds its locks.
      execute("SET lock_timeout = '1s'; " + insertEvents(REALM, "'new-event'", 1000, 1));
    }
  }

  private void awaitDeleteWaitingForLock(CompletableFuture<Long> purge) throws Exception {
    while (!isDeleteWaitingForLock()) {
      assertThat(purge).isNotDone();
      Thread.sleep(50);
    }
  }

  private boolean isDeleteWaitingForLock() throws SQLException {
    return queryForLong(
            "SELECT count(*) FROM pg_stat_activity"
                + " WHERE wait_event_type = 'Lock' AND query LIKE 'DELETE FROM EVENTS%'")
        > 0;
  }

  private void writeEvent(String eventId, long timestampMs) throws SQLException {
    execute(insertEvents(REALM, "'" + eventId + "'", timestampMs, 1));
  }

  private void writeOldEvents(int count) throws SQLException {
    execute(insertEvents(REALM, "'event-' || i", 0, count));
  }

  /** The event ID is an SQL expression of {@code i}, from 1 to {@code count}. */
  private static String insertEvents(String realm, String eventId, long timestampMs, int count) {
    return String.format(
        "INSERT INTO events (realm_id, event_id, event_type, timestamp_ms, resource_type,"
            + " resource_identifier) SELECT '%s', %s, 'AFTER_CREATE_PRINCIPAL', %d, 'REALM',"
            + " 'principal-1' FROM generate_series(1, %d) i",
        realm, eventId, timestampMs, count);
  }

  private void execute(String sql) throws SQLException {
    try (Connection connection = dataSource.getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute(sql);
    }
  }

  private long queryForLong(String sql) throws SQLException {
    try (Connection connection = dataSource.getConnection();
        Statement statement = connection.createStatement();
        ResultSet resultSet = statement.executeQuery(sql)) {
      resultSet.next();
      return resultSet.getLong(1);
    }
  }
}
