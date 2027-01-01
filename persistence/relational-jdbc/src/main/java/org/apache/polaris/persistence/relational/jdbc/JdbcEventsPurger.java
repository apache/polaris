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

import static org.apache.polaris.persistence.relational.jdbc.JdbcBasePersistenceImpl.ROW_EXISTS_CONVERTER;

import com.google.common.base.Preconditions;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import org.apache.polaris.persistence.relational.jdbc.models.ModelEvent;

/**
 * Deletes rows from the {@code events} table that are older than a cutoff.
 *
 * <p>Rows are deleted in batches, each in its own transaction, so that a purge of a large table
 * does not hold locks or a transaction open for its whole duration. An interrupted purge can simply
 * be run again.
 *
 * <p>The schema scripts do not create an index that supports the purge, because only deployments
 * that purge events need it. Callers should check {@link #hasPurgeIndex} first: without the index,
 * every batch can scan the whole table.
 */
@ApplicationScoped
public class JdbcEventsPurger {

  private final DatasourceOperations datasourceOperations;

  @Inject
  public JdbcEventsPurger(DatasourceOperations datasourceOperations) {
    this.datasourceOperations = datasourceOperations;
  }

  /**
   * Checks that the database has the schema version that this binary expects. Call this once before
   * purging.
   *
   * @throws IllegalStateException if the schema version does not match
   */
  public void validateSchemaCompatibility() {
    datasourceOperations.validateSchemaCompatibility();
  }

  /**
   * Returns whether the {@code events} table has a usable index, of any name, that starts with
   * {@code (realm_id, timestamp_ms)}.
   */
  public boolean hasPurgeIndex() {
    try {
      return datasourceOperations.hasIndexWithLeadingColumns(
          ModelEvent.TABLE_NAME, List.of("realm_id", ModelEvent.TIMESTAMP_MS));
    } catch (SQLException e) {
      throw new RuntimeException(
          "Failed to look up the indexes of the events table: " + e.getMessage(), e);
    }
  }

  /** Returns the statement that creates the index that {@link #hasPurgeIndex} looks for. */
  public String createPurgeIndexStatement() {
    String schema;
    try {
      schema = datasourceOperations.getCurrentSchema();
    } catch (SQLException e) {
      throw new RuntimeException("Failed to look up the current schema: " + e.getMessage(), e);
    }
    // CockroachDB builds indexes online; on PostgreSQL a plain CREATE INDEX blocks event writes.
    String concurrently =
        datasourceOperations.getDatabaseType() == DatabaseType.POSTGRES ? "CONCURRENTLY " : "";
    return String.format(
        "CREATE INDEX %sIF NOT EXISTS idx_events_realm_timestamp ON %s.events (realm_id, timestamp_ms);",
        concurrently, quoteIfNeeded(schema));
  }

  private static String quoteIfNeeded(String identifier) {
    return identifier.matches("[a-z_][a-z0-9_]*")
        ? identifier
        : '"' + identifier.replace("\"", "\"\"") + '"';
  }

  /**
   * Deletes the events of {@code realmId} whose timestamp is strictly before {@code cutoff}.
   *
   * @return the number of deleted events
   */
  public long purgeEventsBefore(String realmId, Instant cutoff, int batchSize) {
    Preconditions.checkArgument(batchSize > 0, "Batch size must be positive");
    long cutoffMs = cutoff.toEpochMilli();
    var deleteQuery =
        QueryGenerator.generateDeleteEventsBeforeQuery(
            datasourceOperations.getDatabaseType(), realmId, cutoffMs, batchSize);
    var existQuery = QueryGenerator.generateEventsBeforeExistQuery(realmId, cutoffMs);
    long total = 0;
    try {
      int deleted;
      do {
        deleted = datasourceOperations.executeUpdate(deleteQuery);
        total += deleted;
        // A short or empty batch does not prove that no old events are left: it skips rows that
        // another purge deletes while it waits for them, and does not see rows added after it
        // started.
      } while (deleted == batchSize
          || !datasourceOperations.executeSelect(existQuery, ROW_EXISTS_CONVERTER).isEmpty());
    } catch (SQLException e) {
      throw new RuntimeException(
          String.format(
              "Failed to purge events of realm %s after deleting %d events: %s",
              realmId, total, e.getMessage()),
          e);
    }
    return total;
  }
}
