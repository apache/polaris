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

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import org.apache.polaris.persistence.relational.jdbc.QueryGenerator.PreparedQuery;
import org.apache.polaris.persistence.relational.jdbc.models.Converter;

/**
 * A {@link RealmDataPurger} that deletes rows from a single realm-scoped table in bounded batches.
 *
 * <p>Each batch is a {@code DELETE ... WHERE realm_id = ? AND <key>} closed by a condition that
 * selects at most {@code batchSize} keys below the cutoff. That selection lives in a subquery
 * because {@code DELETE ... LIMIT} is not supported by PostgreSQL (it is by CockroachDB and H2),
 * and the outer {@code realm_id} predicate keeps the delete scoped to the realm even when the key
 * column is only unique within a realm (e.g. metrics {@code report_id}). CockroachDB and H2 select
 * the keys with a portable {@code IN (SELECT <key> ... WHERE realm_id = ? AND timestamp_ms < ?
 * LIMIT ?)}.
 *
 * <p>On PostgreSQL the subquery takes its rows in a fixed order, {@code ORDER BY timestamp_ms,
 * <key> ... FOR UPDATE}, the order the other commands deleting from these tables use: two deletes
 * that lock the same rows in a different order deadlock, and the database aborts one of them.
 * {@code ARRAY} holds the subquery to a single run, which a plan built on outdated statistics does
 * not give {@code IN}. Without an index on {@code (realm_id, timestamp_ms)}, which the schema
 * creates for the metrics tables but not for {@code events}, the ordered subquery reads every
 * matching row of the realm to sort it instead of stopping at the first {@code batchSize} rows.
 * CockroachDB does not need the order, and there {@code ARRAY} would read the whole realm for every
 * batch.
 *
 * <p>Applies to the realm-scoped time-series tables of this module's schema, all of which record a
 * {@code timestamp_ms}.
 */
public class TableRealmDataPurger implements RealmDataPurger {

  private static final String TIMESTAMP_COLUMN = "timestamp_ms";

  private final DatasourceOperations datasourceOperations;
  private final String tableName;
  private final String keyColumn;

  /**
   * @param tableName realm-scoped table to purge
   * @param keyColumn a column that is unique within a realm (used to bound each batch)
   */
  public TableRealmDataPurger(
      DatasourceOperations datasourceOperations, String tableName, String keyColumn) {
    this.datasourceOperations = datasourceOperations;
    this.tableName = tableName;
    this.keyColumn = keyColumn;
  }

  @Override
  public long purgeBatch(String realmId, long cutoffMs, int batchSize) {
    String batch =
        "SELECT "
            + keyColumn
            + " FROM "
            + tableName
            + " WHERE realm_id = ? AND "
            + TIMESTAMP_COLUMN
            + " < ?";
    // On PostgreSQL, a fixed lock order keeps overlapping deletes from deadlocking, and ARRAY makes
    // the subquery run only once.
    String condition =
        datasourceOperations.getDatabaseType() == DatabaseType.POSTGRES
            ? "= ANY (ARRAY("
                + batch
                + " ORDER BY "
                + TIMESTAMP_COLUMN
                + ", "
                + keyColumn
                + " LIMIT ? FOR UPDATE))"
            : "IN (" + batch + " LIMIT ?)";
    String sql =
        "DELETE FROM " + tableName + " WHERE realm_id = ? AND " + keyColumn + " " + condition;
    try {
      return datasourceOperations.executeUpdate(
          new PreparedQuery(sql, List.of(realmId, realmId, cutoffMs, batchSize)));
    } catch (SQLException e) {
      throw new RuntimeException(
          String.format(
              "Failed to purge batch from %s for realm %s due to %s",
              tableName, realmId, e.getMessage()),
          e);
    }
  }

  @Override
  public boolean hasPendingRows(String realmId, long cutoffMs) {
    String sql =
        "SELECT 1 FROM "
            + tableName
            + " WHERE realm_id = ? AND "
            + TIMESTAMP_COLUMN
            + " < ? LIMIT 1";
    try {
      return !datasourceOperations
          .executeSelect(new PreparedQuery(sql, List.of(realmId, cutoffMs)), new RowPresent())
          .isEmpty();
    } catch (SQLException e) {
      throw new RuntimeException(
          String.format(
              "Failed to check %s for remaining rows of realm %s due to %s",
              tableName, realmId, e.getMessage()),
          e);
    }
  }

  /** Reads nothing: the presence of a row is the answer. */
  private static final class RowPresent implements Converter<Boolean> {
    @Override
    public Boolean fromResultSet(ResultSet rs) {
      return Boolean.TRUE;
    }

    @Override
    public Map<String, Object> toMap(DatabaseType databaseType) {
      throw new UnsupportedOperationException();
    }
  }
}
