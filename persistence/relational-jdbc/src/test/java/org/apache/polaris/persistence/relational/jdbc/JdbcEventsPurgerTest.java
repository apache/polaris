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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;

import java.io.InputStream;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import javax.sql.DataSource;
import org.apache.polaris.core.PolarisDefaultDiagServiceImpl;
import org.apache.polaris.core.entity.EventEntity;
import org.apache.polaris.core.persistence.PrincipalSecretsGenerator;
import org.h2.jdbcx.JdbcConnectionPool;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class JdbcEventsPurgerTest {

  private static final String REALM = "realm1";
  private static final String OTHER_REALM = "realm2";

  private DataSource dataSource;
  private DatasourceOperations datasourceOperations;
  private JdbcEventsPurger purger;

  @BeforeEach
  void setUp() throws Exception {
    dataSource =
        JdbcConnectionPool.create(
            "jdbc:h2:mem:test_events_purge_"
                + UUID.randomUUID()
                + ";DB_CLOSE_DELAY=-1"
                + ";INIT=CREATE SCHEMA IF NOT EXISTS POLARIS_SCHEMA\\;SET SCHEMA POLARIS_SCHEMA",
            "sa",
            "");
    datasourceOperations =
        new DatasourceOperations(
            dataSource, SimpleRelationalJdbcConfiguration.forDatabaseType(DatabaseType.H2));
    try (InputStream schemaStream = DatabaseType.H2.openInitScriptResource()) {
      datasourceOperations.executeScript(schemaStream);
    }
    purger = new JdbcEventsPurger(datasourceOperations);
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2, 5, 1000})
  void purgeDeletesOnlyOlderEventsOfTheRealm(int batchSize) throws Exception {
    // 5 events at timestamps 0..4 in each realm
    writeEvents(REALM, 5);
    writeEvents(OTHER_REALM, 5);

    long deleted = purger.purgeEventsBefore(REALM, Instant.ofEpochMilli(3), batchSize);

    assertThat(deleted).isEqualTo(3);
    assertThat(timestamps(REALM)).containsExactly(3L, 4L);
    assertThat(timestamps(OTHER_REALM)).containsExactly(0L, 1L, 2L, 3L, 4L);
  }

  @Test
  void purgeWithNothingToDelete() throws Exception {
    writeEvents(REALM, 2);

    assertThat(purger.purgeEventsBefore(REALM, Instant.ofEpochMilli(0), 10)).isZero();
    assertThat(timestamps(REALM)).containsExactly(0L, 1L);
  }

  @Test
  void purgeRejectsNonPositiveBatchSize() {
    assertThatThrownBy(() -> purger.purgeEventsBefore(REALM, Instant.ofEpochMilli(3), 0))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1})
  void purgeContinuesAfterShortBatchWhileOldEventsRemain(int firstBatchDeleted) throws Exception {
    writeEvents(REALM, 5);
    // A batch deletes fewer rows than it selected if a concurrent purge deletes them first
    DatasourceOperations overlapped = spy(datasourceOperations);
    doReturn(firstBatchDeleted).doCallRealMethod().when(overlapped).executeUpdate(any());

    long deleted =
        new JdbcEventsPurger(overlapped).purgeEventsBefore(REALM, Instant.ofEpochMilli(3), 2);

    assertThat(deleted).isEqualTo(firstBatchDeleted + 3);
    assertThat(timestamps(REALM)).containsExactly(3L, 4L);
  }

  @Test
  void schemaScriptDoesNotCreateThePurgeIndex() {
    assertThat(purger.hasPurgeIndex()).isFalse();
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "CREATE INDEX idx_events_realm_timestamp ON events (realm_id, timestamp_ms)",
        "CREATE INDEX custom_name ON events (realm_id, timestamp_ms)",
        "CREATE INDEX more_columns ON events (realm_id, timestamp_ms, event_type)",
      })
  void acceptsIndexThatStartsWithRealmAndTimestamp(String createIndex) throws Exception {
    execute(createIndex);

    assertThat(purger.hasPurgeIndex()).isTrue();
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "CREATE INDEX wrong_order ON events (timestamp_ms, realm_id)",
        "CREATE INDEX not_leading ON events (event_type, realm_id, timestamp_ms)",
        "CREATE INDEX column_between ON events (realm_id, event_type, timestamp_ms)",
        "CREATE INDEX realm_only ON events (realm_id); CREATE INDEX ts_only ON events (timestamp_ms)",
        "CREATE INDEX other_table ON scan_metrics_report (realm_id, timestamp_ms)",
        "CREATE SCHEMA other; CREATE TABLE other.events (realm_id TEXT, timestamp_ms BIGINT);"
            + " CREATE INDEX other.other_schema ON other.events (realm_id, timestamp_ms)",
      })
  void rejectsOtherIndexes(String createIndex) throws Exception {
    execute(createIndex);

    assertThat(purger.hasPurgeIndex()).isFalse();
  }

  @Test
  void createPurgeIndexStatementCreatesAnAcceptedIndex() throws Exception {
    execute(purger.createPurgeIndexStatement());

    assertThat(purger.hasPurgeIndex()).isTrue();
  }

  private void execute(String sql) throws Exception {
    try (Connection connection = dataSource.getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute(sql);
    }
  }

  private void writeEvents(String realm, int count) {
    List<EventEntity> events = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      events.add(
          new EventEntity(
              null,
              UUID.randomUUID().toString(),
              null,
              "AFTER_CREATE_PRINCIPAL",
              i,
              "root",
              EventEntity.ResourceType.REALM,
              "principal-1"));
    }
    new JdbcBasePersistenceImpl(
            new PolarisDefaultDiagServiceImpl(),
            datasourceOperations,
            PrincipalSecretsGenerator.RANDOM_SECRETS,
            realm)
        .writeEvents(events);
  }

  private List<Long> timestamps(String realm) throws Exception {
    List<Long> result = new ArrayList<>();
    try (Connection connection = dataSource.getConnection();
        PreparedStatement statement =
            connection.prepareStatement(
                "SELECT timestamp_ms FROM EVENTS WHERE realm_id = ? ORDER BY timestamp_ms")) {
      statement.setString(1, realm);
      try (ResultSet resultSet = statement.executeQuery()) {
        while (resultSet.next()) {
          result.add(resultSet.getLong(1));
        }
      }
    }
    return result;
  }
}
