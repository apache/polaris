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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.polaris.core.entity.PolarisEntityCore;
import org.apache.polaris.core.entity.PolarisEntityId;
import org.apache.polaris.core.storage.StorageLocation;
import org.apache.polaris.persistence.relational.jdbc.models.ModelEntity;
import org.apache.polaris.persistence.relational.jdbc.models.ModelGrantRecord;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

/**
 * Utility class to generate parameterized SQL queries (SELECT, INSERT, UPDATE, DELETE). Ensures
 * consistent SQL generation and protects against injection by managing parameters separately.
 *
 * <p>Generated queries reference tables by their unqualified names; the schema holding the Polaris
 * tables is selected through the datasource configuration (for example the PostgreSQL driver's
 * {@code currentSchema} connection property), so the persistence code is agnostic of it.
 */
public class QueryGenerator {

  /** A container for the SQL string and the ordered parameter values. */
  public record PreparedQuery(String sql, List<Object> parameters) {}

  /** A container for the SQL string and a list of the ordered parameter values. */
  public record PreparedBatchQuery(String sql, List<List<Object>> parametersList) {}

  /** A container for the query fragment SQL string and the ordered parameter values. */
  record QueryFragment(String sql, List<Object> parameters) {}

  /**
   * Generates a SELECT query with projection and filtering.
   *
   * @param projections List of columns to retrieve.
   * @param tableName Target table name.
   * @param whereClause Column-value pairs used in WHERE filtering.
   * @return A parameterized SELECT query.
   * @throws IllegalArgumentException if any whereClause column isn't in projections or if limit is
   *     not positive.
   */
  public static PreparedQuery generateSelectQuery(
      @NonNull List<String> projections,
      @NonNull String tableName,
      @NonNull Map<String, Object> whereClause) {
    return generateSelectQuery(projections, tableName, whereClause, Map.of(), null);
  }

  /**
   * Generates a SELECT query bounded by a row limit. Useful for existence checks that only need to
   * know whether any matching row exists, avoiding fetching and materializing the full result set.
   *
   * @param projections List of columns to retrieve.
   * @param tableName Target table name.
   * @param whereClause Column-value pairs used in WHERE filtering.
   * @param limit Maximum number of rows to return.
   * @return A parameterized SELECT query with a LIMIT clause.
   * @throws IllegalArgumentException if any whereClause column isn't in projections.
   */
  public static PreparedQuery generateSelectQuery(
      @NonNull List<String> projections,
      @NonNull String tableName,
      @NonNull Map<String, Object> whereClause,
      int limit) {
    QueryFragment where = generateWhereClause(new HashSet<>(projections), whereClause, Map.of());
    PreparedQuery query = generateSelectQuery(projections, tableName, where.sql(), null, limit);
    return new PreparedQuery(query.sql(), where.parameters());
  }

  /**
   * Generates a SELECT query with projection and filtering.
   *
   * @param projections List of columns to retrieve.
   * @param tableName Target table name.
   * @param whereEquals Column-value pairs used in WHERE filtering.
   * @return A parameterized SELECT query.
   * @throws IllegalArgumentException if any whereClause column isn't in projections.
   */
  public static PreparedQuery generateSelectQuery(
      @NonNull List<String> projections,
      @NonNull String tableName,
      @NonNull Map<String, Object> whereEquals,
      @NonNull Map<String, Object> whereGreater,
      @Nullable String orderByColumn) {
    return generateSelectQuery(
        projections, tableName, whereEquals, whereGreater, orderByColumn, null);
  }

  /**
   * Generates a SELECT query with projection, filtering, ordering and an optional row limit.
   *
   * @param projections List of columns to retrieve.
   * @param tableName Target table name.
   * @param whereEquals Column-value pairs used in WHERE filtering.
   * @param whereGreater Column-value pairs the row must be strictly greater than.
   * @param orderByColumn Column to order by, or null for no ordering.
   * @param limit Maximum number of rows to return, or null for no limit.
   * @return A parameterized SELECT query.
   * @throws IllegalArgumentException if any whereClause column isn't in projections or if limit is
   *     not positive.
   */
  public static PreparedQuery generateSelectQuery(
      @NonNull List<String> projections,
      @NonNull String tableName,
      @NonNull Map<String, Object> whereEquals,
      @NonNull Map<String, Object> whereGreater,
      @Nullable String orderByColumn,
      @Nullable Integer limit) {
    QueryFragment where =
        generateWhereClause(new HashSet<>(projections), whereEquals, whereGreater);
    PreparedQuery query =
        generateSelectQuery(projections, tableName, where.sql(), orderByColumn, limit);
    return new PreparedQuery(query.sql(), where.parameters());
  }

  /**
   * Builds a DELETE query to remove grant records for a given entity.
   *
   * @param entity The target entity (either grantee or securable).
   * @param realmId The associated realm.
   * @return A DELETE query removing all grants for this entity.
   */
  public static PreparedQuery generateDeleteQueryForEntityGrantRecords(
      @NonNull PolarisEntityCore entity, @NonNull String realmId) {
    String where =
        """
         WHERE (
            (grantee_id = ? AND grantee_catalog_id = ?) OR
            (securable_id = ? AND securable_catalog_id = ?)
        ) AND realm_id = ?\
        """;
    List<Object> params =
        Arrays.asList(
            entity.getId(), entity.getCatalogId(), entity.getId(), entity.getCatalogId(), realmId);
    return new PreparedQuery("DELETE FROM " + ModelGrantRecord.TABLE_NAME + where, params);
  }

  /**
   * Builds a SELECT query using a list of entity ID pairs (catalog_id, id).
   *
   * @param realmId Realm to filter by.
   * @param entityIds List of PolarisEntityId pairs.
   * @return SELECT query to retrieve matching entities.
   * @throws IllegalArgumentException if entityIds is empty.
   */
  public static PreparedQuery generateSelectQueryWithEntityIds(
      @NonNull String realmId, @NonNull List<PolarisEntityId> entityIds) {
    return generateSelectQueryWithEntityIds(realmId, ModelEntity.getAllColumnNames(), entityIds);
  }

  /**
   * Like {@link #generateSelectQueryWithEntityIds(String, List)} but selects only {@link
   * ModelEntity#VERSION_COLUMNS}. Used by {@code lookupEntityVersions} to avoid fetching large JSON
   * property blobs on the cache-validation hot path.
   */
  public static PreparedQuery generateSelectQueryWithEntityIdsVersionOnly(
      @NonNull String realmId, @NonNull List<PolarisEntityId> entityIds) {
    return generateSelectQueryWithEntityIds(realmId, ModelEntity.VERSION_COLUMNS, entityIds);
  }

  private static PreparedQuery generateSelectQueryWithEntityIds(
      @NonNull String realmId,
      @NonNull List<String> columns,
      @NonNull List<PolarisEntityId> entityIds) {
    if (entityIds.isEmpty()) {
      throw new IllegalArgumentException("Empty entity ids");
    }
    String placeholders = entityIds.stream().map(e -> "(?, ?)").collect(Collectors.joining(", "));
    List<Object> params = new ArrayList<>();
    for (PolarisEntityId id : entityIds) {
      params.add(id.catalogId());
      params.add(id.id());
    }
    params.add(realmId);
    String where = " WHERE (catalog_id, id) IN (" + placeholders + ") AND realm_id = ?";
    return new PreparedQuery(
        generateSelectQuery(columns, ModelEntity.TABLE_NAME, where, null).sql(), params);
  }

  /**
   * Generates an INSERT query for a given table.
   *
   * @param allColumns Columns to insert values into.
   * @param tableName Target table name.
   * @param values Values for each column (must match order of columns).
   * @param realmId Realm value to append.
   * @return INSERT query with value bindings.
   */
  public static PreparedQuery generateInsertQuery(
      @NonNull List<String> allColumns,
      @NonNull String tableName,
      List<Object> values,
      String realmId) {
    List<String> finalColumns = new ArrayList<>(allColumns);
    List<Object> finalValues = new ArrayList<>(values);
    finalColumns.add("realm_id");
    finalValues.add(realmId);
    String columns = String.join(", ", finalColumns);
    String placeholders = finalColumns.stream().map(c -> "?").collect(Collectors.joining(", "));
    String sql = "INSERT INTO " + tableName + " (" + columns + ") VALUES (" + placeholders + ")";
    return new PreparedQuery(sql, finalValues);
  }

  /**
   * Builds an UPDATE query.
   *
   * @param allColumns Columns to update.
   * @param tableName Target table.
   * @param values New values (must match columns in order).
   * @param whereClause Conditions for filtering rows to update.
   * @return UPDATE query with parameter values.
   */
  public static PreparedQuery generateUpdateQuery(
      @NonNull List<String> allColumns,
      @NonNull String tableName,
      @NonNull List<Object> values,
      @NonNull Map<String, Object> whereClause) {
    List<Object> bindingParams = new ArrayList<>(values);
    QueryFragment where = generateWhereClause(new HashSet<>(allColumns), whereClause, Map.of());
    String setClause = allColumns.stream().map(c -> c + " = ?").collect(Collectors.joining(", "));
    String sql = "UPDATE " + tableName + " SET " + setClause + where.sql();
    bindingParams.addAll(where.parameters());
    return new PreparedQuery(sql, bindingParams);
  }

  /**
   * Builds a DELETE query with the given conditions.
   *
   * @param tableColumns List of valid table columns.
   * @param tableName Target table.
   * @param whereClause Column-value filters.
   * @return DELETE query with parameter bindings.
   */
  public static PreparedQuery generateDeleteQuery(
      @NonNull List<String> tableColumns,
      @NonNull String tableName,
      @NonNull Map<String, Object> whereClause) {
    QueryFragment where = generateWhereClause(new HashSet<>(tableColumns), whereClause, Map.of());
    return new PreparedQuery("DELETE FROM " + tableName + where.sql(), where.parameters());
  }

  private static PreparedQuery generateSelectQuery(
      @NonNull List<String> columnNames,
      @NonNull String tableName,
      @NonNull String filter,
      @Nullable String orderByColumn) {
    return generateSelectQuery(columnNames, tableName, filter, orderByColumn, null);
  }

  private static PreparedQuery generateSelectQuery(
      @NonNull List<String> columnNames,
      @NonNull String tableName,
      @NonNull String filter,
      @Nullable String orderByColumn,
      @Nullable Integer limit) {
    if (limit != null && limit <= 0) {
      throw new IllegalArgumentException("Limit must be positive");
    }
    String sql = "SELECT " + String.join(", ", columnNames) + " FROM " + tableName + filter;
    if (orderByColumn != null) {
      sql += " ORDER BY " + orderByColumn + " ASC";
    }
    if (limit != null) {
      sql += " LIMIT " + limit;
    }
    return new PreparedQuery(sql, Collections.emptyList());
  }

  @VisibleForTesting
  static QueryFragment generateWhereClause(
      @NonNull Set<String> tableColumns,
      @NonNull Map<String, Object> whereEquals,
      @NonNull Map<String, Object> whereGreater) {
    return generateWhereClauseExtended(
        tableColumns, whereEquals, whereGreater, Map.of(), Set.of(), Set.of());
  }

  private static void validateColumns(
      @NonNull Set<String> tableColumns, @NonNull Set<String> columns) {
    for (String column : columns) {
      if (!tableColumns.contains(column) && !column.equals("realm_id")) {
        throw new IllegalArgumentException("Invalid query column: " + column);
      }
    }
  }

  @VisibleForTesting
  static QueryFragment generateWhereClauseExtended(
      @NonNull Set<String> tableColumns,
      @NonNull Map<String, Object> whereEquals,
      @NonNull Map<String, Object> whereGreater,
      @NonNull Map<String, Object> whereLess,
      @NonNull Set<String> whereIsNull,
      @NonNull Set<String> whereIsNotNull) {
    validateColumns(tableColumns, whereEquals.keySet());
    validateColumns(tableColumns, whereGreater.keySet());
    validateColumns(tableColumns, whereLess.keySet());
    validateColumns(tableColumns, whereIsNull);
    validateColumns(tableColumns, whereIsNotNull);

    List<String> conditions = new ArrayList<>();
    List<Object> parameters = new ArrayList<>();
    for (Map.Entry<String, Object> entry : whereEquals.entrySet()) {
      conditions.add(entry.getKey() + " = ?");
      parameters.add(entry.getValue());
    }
    for (Map.Entry<String, Object> entry : whereGreater.entrySet()) {
      conditions.add(entry.getKey() + " > ?");
      parameters.add(entry.getValue());
    }
    for (Map.Entry<String, Object> entry : whereLess.entrySet()) {
      conditions.add(entry.getKey() + " < ?");
      parameters.add(entry.getValue());
    }
    for (String column : whereIsNull) {
      conditions.add(column + " IS NULL");
    }
    for (String column : whereIsNotNull) {
      conditions.add(column + " IS NOT NULL");
    }
    String clause = conditions.isEmpty() ? "" : " WHERE " + String.join(" AND ", conditions);
    return new QueryFragment(clause, parameters);
  }

  /**
   * Generates a DELETE query that removes at most {@code limit} metrics reports of a realm from
   * {@code tableName} whose timestamp is strictly before {@code timestampMs}. The limit is applied
   * in a subquery because PostgreSQL does not support {@code DELETE ... LIMIT}.
   *
   * <p>The query can delete fewer than {@code limit} rows, or none, while matching rows remain.
   * Under {@code READ COMMITTED} isolation, it skips rows that a concurrent purge deletes first.
   * Use {@link #generateMetricsReportsBeforeExistQuery} to find out whether matching rows remain.
   *
   * <p>On PostgreSQL, the subquery locks the rows in a fixed order. Otherwise, two overlapping
   * purges could lock the same rows in different orders, and PostgreSQL would abort one of them
   * because of a deadlock. The locks do not block inserts. {@code ARRAY} makes the subquery run
   * only once. With {@code IN}, a plan based on outdated statistics can run it again for each row
   * of the realm, and each run would lock and delete further rows, beyond the limit.
   *
   * <p>CockroachDB does not need this. There, {@code ARRAY} would read the whole realm for each
   * batch, and the locks could slow down inserts if the subquery scans the whole table.
   */
  public static PreparedQuery generateDeleteMetricsReportsBeforeQuery(
      @NonNull DatabaseType databaseType,
      @NonNull String tableName,
      @NonNull String realmId,
      long timestampMs,
      int limit) {
    Preconditions.checkArgument(limit > 0, "Limit must be positive");
    String batch =
        "SELECT report_id FROM " + tableName + " WHERE realm_id = ? AND timestamp_ms < ?";
    String condition =
        databaseType == DatabaseType.POSTGRES
            ? "= ANY (ARRAY(" + batch + " ORDER BY timestamp_ms, report_id LIMIT ? FOR UPDATE))"
            : "IN (" + batch + " LIMIT ?)";
    String sql = "DELETE FROM " + tableName + " WHERE realm_id = ? AND report_id " + condition;
    return new PreparedQuery(sql, List.of(realmId, realmId, timestampMs, limit));
  }

  /**
   * Generates a query that returns a row if {@code tableName} still holds metrics reports that
   * {@link #generateDeleteMetricsReportsBeforeQuery} would delete.
   */
  public static PreparedQuery generateMetricsReportsBeforeExistQuery(
      @NonNull String tableName, @NonNull String realmId, long timestampMs) {
    return new PreparedQuery(
        "SELECT 1 FROM " + tableName + " WHERE realm_id = ? AND timestamp_ms < ? LIMIT 1",
        List.of(realmId, timestampMs));
  }

  /** Returns a query that reads the current schema version. */
  public static PreparedQuery generateVersionQuery() {
    return new PreparedQuery(
        "SELECT version_value FROM VERSION WHERE version_key = ?", List.of("version"));
  }

  /**
   * Generates a {@code SELECT 1 ... WHERE ... LIMIT 1} query to test row existence without fetching
   * any column data. All filter conditions must be supplied in {@code whereClause}.
   */
  public static PreparedQuery generateExistsQuery(
      @NonNull List<String> tableColumns,
      @NonNull String tableName,
      @NonNull Map<String, Object> whereClause) {
    QueryFragment where = generateWhereClause(new HashSet<>(tableColumns), whereClause, Map.of());
    String sql = "SELECT 1 FROM " + tableName + where.sql() + " LIMIT 1";
    return new PreparedQuery(sql, where.parameters());
  }

  /**
   * Generate a SELECT query to find any entities that have a given realm &amp; parent and that may
   * overlap with a given location. The check is performed without consideration for the scheme, so
   * a path on one storage type may give a false positive for overlapping with another storage type.
   * This should be combined with a check using `StorageLocation`.
   *
   * <p>Equality terms are generated for each prefix of the location in both slash-terminated and
   * non-slash-terminated forms so that ancestors stored with or without a trailing slash are both
   * matched. The lone {@code /} prefix is skipped (not a meaningful storage location); {@code //}
   * and {@code ///} are retained so scheme-root ancestors remain visible to the overlap check.
   *
   * @param realmId A realm to search within
   * @param catalogId A catalog entity to search within
   * @param baseLocation The base location to look for overlap with, with or without a scheme
   * @return The list of possibly overlapping entities that meet the criteria
   */
  @VisibleForTesting
  public static PreparedQuery generateOverlapQuery(
      String realmId, long catalogId, String baseLocation, @Nullable StorageLocation searchRoot) {
    StorageLocation baseStorageLocation = StorageLocation.of(baseLocation);
    String locationWithoutScheme = baseStorageLocation.withoutScheme();

    List<String> conditions = new ArrayList<>();
    List<Object> parameters = new ArrayList<>();

    // Normalize by stripping any trailing slash so the scan below only emits meaningful prefixes.
    // The slash-terminated form is re-added as the last prefix term below.
    String normalizedLocation = stripTrailingSlash(locationWithoutScheme);

    Set<String> prefixTerms = new LinkedHashSet<>();
    for (int i = 0; i < normalizedLocation.length(); i++) {
      if (normalizedLocation.charAt(i) == '/') {
        if (i > 0) {
          prefixTerms.add(normalizedLocation.substring(0, i));
        }
        prefixTerms.add(normalizedLocation.substring(0, i + 1));
      }
    }
    prefixTerms.add(normalizedLocation);
    prefixTerms.add(normalizedLocation + "/");

    // The location whose descendants are matched by the LIKE condition below.
    String descendantsRoot = locationWithoutScheme;

    if (searchRoot != null) {
      // Only the entities located inside the search root, i.e. at exactly the search root or below
      // it, can
      // match.
      if (baseStorageLocation.isChildOf(searchRoot)) {
        // All the descendants of the location are inside the search root, but only some of its
        // ancestors.
        // The prefixes are compared as plain strings, like the stored locations are by the query.
        String searchRootPrefix = StorageLocation.ensureTrailingSlash(searchRoot.withoutScheme());
        prefixTerms.removeIf(
            prefix -> !StorageLocation.ensureTrailingSlash(prefix).startsWith(searchRootPrefix));
      } else {
        // Only the descendants of the search root can match, and no ancestor of the location can.
        Preconditions.checkArgument(
            searchRoot.isChildOf(baseStorageLocation),
            "The search root %s and the location %s are not nested",
            searchRoot,
            baseLocation);
        String normalizedSearchRoot = stripTrailingSlash(searchRoot.withoutScheme());
        prefixTerms.clear();
        prefixTerms.add(normalizedSearchRoot);
        prefixTerms.add(normalizedSearchRoot + "/");
        descendantsRoot = normalizedSearchRoot;
      }
    }

    for (String prefix : prefixTerms) {
      // Skip only "/", which can never be a meaningful storage location. "//" is kept: in
      // ALLOW_NAMESPACE_CUSTOM_LOCATION mode a namespace location may be a bare scheme root like
      // s3:// (persisted as "//"), and it is a valid ancestor of locations below it. "///" (the
      // root of file: URIs) is kept for the same reason.
      if ("/".equals(prefix)) {
        continue;
      }
      conditions.add("location_without_scheme = ?");
      parameters.add(prefix);
    }

    // Add LIKE condition to match children. Slash-terminate the location so the pattern only
    // matches true descendants (e.g. //bucket/ns/tA/% matches //bucket/ns/tA/child but not
    // //bucket/ns/tA_backup). LIKE wildcards (% and _) and the escape character (\) that appear
    // literally in the location are escaped, with an explicit ESCAPE clause: otherwise a location
    // such as //bucket/my_table/ would be treated as a wildcard, where % and _ over-fetch rows
    // (the caller's precise re-check still filters those) and a literal \ could hide true
    // descendants.
    conditions.add("location_without_scheme LIKE ? ESCAPE '\\'");
    parameters.add(escapeLikePattern(StorageLocation.ensureTrailingSlash(descendantsRoot)) + "%");

    String locationClause = String.join(" OR ", conditions);
    String clause = " WHERE realm_id = ? AND catalog_id = ? AND (" + locationClause + ")";

    // realmId and parentId go first
    List<Object> finalParams = new ArrayList<>();
    finalParams.add(realmId);
    finalParams.add(catalogId);
    finalParams.addAll(parameters);

    QueryFragment where = new QueryFragment(clause, finalParams);
    PreparedQuery query =
        generateSelectQuery(
            ModelEntity.getAllColumnNames(), ModelEntity.TABLE_NAME, where.sql(), null);
    return new PreparedQuery(query.sql(), where.parameters());
  }

  /**
   * Strips a single trailing slash, if any. Unlike stripping all of them, this keeps the bare
   * scheme roots, which are persisted as {@code //} or {@code ///}, meaningful.
   */
  private static String stripTrailingSlash(String location) {
    return location.endsWith("/") ? location.substring(0, location.length() - 1) : location;
  }

  /**
   * Escapes the LIKE metacharacters {@code %} and {@code _} and the escape character {@code \} in a
   * literal so it can be used safely as a fixed prefix in a {@code LIKE ? ESCAPE '\'} pattern. The
   * backslash is escaped first so the escapes introduced for {@code %} and {@code _} are not
   * double-escaped.
   */
  private static String escapeLikePattern(String literal) {
    return literal.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_");
  }
}
