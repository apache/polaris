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
package org.apache.polaris.extensions.federation.hive;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Stream;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NoSuchViewException;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class DatabaseAllowlistCatalogTest {
  private static final Schema SCHEMA =
      new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));

  private static final Namespace ALLOWED = Namespace.of("team_a_db");
  private static final Namespace OTHER = Namespace.of("team_b_db");
  private static final TableIdentifier ALLOWED_TABLE = TableIdentifier.of(ALLOWED, "orders");
  private static final TableIdentifier OTHER_TABLE = TableIdentifier.of(OTHER, "orders");
  private static final TableIdentifier ALLOWED_VIEW = TableIdentifier.of(ALLOWED, "orders_view");
  private static final TableIdentifier OTHER_VIEW = TableIdentifier.of(OTHER, "orders_view");

  @TempDir Path warehouse;

  private InMemoryCatalog metastore;
  private DatabaseAllowlistCatalog<InMemoryCatalog> catalog;

  @BeforeEach
  void setUp() {
    metastore = new InMemoryCatalog();
    metastore.initialize(
        "hms", Map.of(CatalogProperties.WAREHOUSE_LOCATION, warehouse.toUri().toString()));
    for (Namespace namespace : new Namespace[] {ALLOWED, OTHER}) {
      metastore.createNamespace(namespace);
      metastore.createTable(TableIdentifier.of(namespace, "orders"), SCHEMA);
      metastore
          .buildView(TableIdentifier.of(namespace, "orders_view"))
          .withSchema(SCHEMA)
          .withDefaultNamespace(namespace)
          .withQuery("spark", "SELECT * FROM orders")
          .create();
    }
    catalog =
        new DatabaseAllowlistCatalog<>(
            metastore, DatabaseAllowlistCatalog.parseAllowedDatabases("team_a_db"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"team_a_db", " TEAM_A_DB ", "Team_A_Db, , missing_db,"})
  void parseAllowedDatabasesTrimsAndLowercasesNames(String value) {
    assertThat(DatabaseAllowlistCatalog.parseAllowedDatabases(value)).contains("team_a_db");
  }

  @ParameterizedTest
  @ValueSource(strings = {"", " ", " , ,"})
  void parseAllowedDatabasesIgnoresEmptyEntries(String value) {
    assertThat(DatabaseAllowlistCatalog.parseAllowedDatabases(value)).isEmpty();
  }

  @Test
  void listNamespacesReturnsOnlyAllowedDatabases() {
    assertThat(catalog.listNamespaces()).containsExactly(ALLOWED);
  }

  @Test
  void listNamespacesMatchesAllowedDatabasesIgnoringCase() {
    DatabaseAllowlistCatalog<InMemoryCatalog> upperCase =
        new DatabaseAllowlistCatalog<>(
            metastore, DatabaseAllowlistCatalog.parseAllowedDatabases("TEAM_A_DB"));

    assertThat(upperCase.listNamespaces()).containsExactly(ALLOWED);
  }

  @Test
  void allowedDatabaseIsServedByTheMetastore() {
    assertThat(catalog.namespaceExists(ALLOWED)).isTrue();
    assertThat(catalog.loadNamespaceMetadata(ALLOWED))
        .isEqualTo(metastore.loadNamespaceMetadata(ALLOWED));
    assertThat(catalog.listTables(ALLOWED)).containsExactly(ALLOWED_TABLE);
    assertThat(catalog.listViews(ALLOWED)).containsExactly(ALLOWED_VIEW);
    assertThat(catalog.tableExists(ALLOWED_TABLE)).isTrue();
    assertThat(catalog.viewExists(ALLOWED_VIEW)).isTrue();
    assertThat(catalog.loadTable(ALLOWED_TABLE).name()).isEqualTo("hms.team_a_db.orders");
    assertThat(catalog.loadView(ALLOWED_VIEW).name()).isEqualTo("hms.team_a_db.orders_view");
  }

  @Test
  void metadataTableOfAllowedDatabaseCanBeLoaded() {
    TableIdentifier snapshots = TableIdentifier.of("team_a_db", "orders", "snapshots");

    assertThat(catalog.loadTable(snapshots).name()).isEqualTo("hms.team_a_db.orders.snapshots");
  }

  @Test
  void metadataTableOfOtherDatabaseIsAbsent() {
    TableIdentifier snapshots = TableIdentifier.of("team_b_db", "orders", "snapshots");

    assertThatThrownBy(() -> catalog.loadTable(snapshots)).isInstanceOf(NoSuchTableException.class);
  }

  @Test
  void otherDatabaseIsReportedAbsent() {
    assertThat(catalog.namespaceExists(OTHER)).isFalse();
    assertThat(catalog.tableExists(OTHER_TABLE)).isFalse();
    assertThat(catalog.viewExists(OTHER_VIEW)).isFalse();
  }

  static Stream<Arguments> lookupsOfOtherDatabase() {
    return Stream.of(
        Arguments.of(
            "loadNamespaceMetadata",
            (Consumer<DatabaseAllowlistCatalog<?>>) c -> c.loadNamespaceMetadata(OTHER),
            NoSuchNamespaceException.class),
        Arguments.of(
            "listNamespaces",
            (Consumer<DatabaseAllowlistCatalog<?>>) c -> c.listNamespaces(OTHER),
            NoSuchNamespaceException.class),
        Arguments.of(
            "listTables",
            (Consumer<DatabaseAllowlistCatalog<?>>) c -> c.listTables(OTHER),
            NoSuchNamespaceException.class),
        Arguments.of(
            "listViews",
            (Consumer<DatabaseAllowlistCatalog<?>>) c -> c.listViews(OTHER),
            NoSuchNamespaceException.class),
        Arguments.of(
            "loadTable",
            (Consumer<DatabaseAllowlistCatalog<?>>) c -> c.loadTable(OTHER_TABLE),
            NoSuchTableException.class),
        Arguments.of(
            "loadView",
            (Consumer<DatabaseAllowlistCatalog<?>>) c -> c.loadView(OTHER_VIEW),
            NoSuchViewException.class));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("lookupsOfOtherDatabase")
  void lookupsOfOtherDatabaseFailAsNotFound(
      String operation,
      Consumer<DatabaseAllowlistCatalog<?>> lookup,
      Class<? extends Exception> expected) {
    assertThatThrownBy(() -> lookup.accept(catalog)).isInstanceOf(expected);
  }

  static Stream<Arguments> writesToOtherDatabase() {
    return Stream.of(
        Arguments.of(
            "createNamespace",
            (Consumer<DatabaseAllowlistCatalog<?>>) c -> c.createNamespace(Namespace.of("new_db")),
            ForbiddenException.class),
        Arguments.of(
            "setProperties",
            (Consumer<DatabaseAllowlistCatalog<?>>)
                c -> c.setProperties(OTHER, Map.of("owner", "someone")),
            NoSuchNamespaceException.class),
        Arguments.of(
            "removeProperties",
            (Consumer<DatabaseAllowlistCatalog<?>>) c -> c.removeProperties(OTHER, Set.of("owner")),
            NoSuchNamespaceException.class),
        Arguments.of(
            "createTable",
            (Consumer<DatabaseAllowlistCatalog<?>>)
                c -> c.createTable(TableIdentifier.of(OTHER, "new_table"), SCHEMA),
            NoSuchNamespaceException.class),
        Arguments.of(
            "newCreateTableTransaction",
            (Consumer<DatabaseAllowlistCatalog<?>>)
                c -> c.newCreateTableTransaction(TableIdentifier.of(OTHER, "new_table"), SCHEMA),
            NoSuchNamespaceException.class),
        Arguments.of(
            "registerTable",
            (Consumer<DatabaseAllowlistCatalog<?>>)
                c -> c.registerTable(TableIdentifier.of(OTHER, "new_table"), "file:/metadata.json"),
            NoSuchNamespaceException.class),
        Arguments.of(
            "buildView",
            (Consumer<DatabaseAllowlistCatalog<?>>)
                c -> c.buildView(TableIdentifier.of(OTHER, "new_view")),
            NoSuchNamespaceException.class),
        Arguments.of(
            "renameTable into other database",
            (Consumer<DatabaseAllowlistCatalog<?>>)
                c -> c.renameTable(ALLOWED_TABLE, TableIdentifier.of(OTHER, "moved")),
            NoSuchNamespaceException.class),
        Arguments.of(
            "renameTable out of other database",
            (Consumer<DatabaseAllowlistCatalog<?>>)
                c -> c.renameTable(OTHER_TABLE, TableIdentifier.of(ALLOWED, "moved")),
            NoSuchTableException.class),
        Arguments.of(
            "renameView into other database",
            (Consumer<DatabaseAllowlistCatalog<?>>)
                c -> c.renameView(ALLOWED_VIEW, TableIdentifier.of(OTHER, "moved")),
            NoSuchNamespaceException.class),
        Arguments.of(
            "renameView out of other database",
            (Consumer<DatabaseAllowlistCatalog<?>>)
                c -> c.renameView(OTHER_VIEW, TableIdentifier.of(ALLOWED, "moved")),
            NoSuchViewException.class));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("writesToOtherDatabase")
  void writesToOtherDatabaseAreRejectedBeforeReachingTheMetastore(
      String operation,
      Consumer<DatabaseAllowlistCatalog<?>> write,
      Class<? extends Exception> expected) {
    assertThatThrownBy(() -> write.accept(catalog)).isInstanceOf(expected);

    assertThat(metastore.listNamespaces()).containsExactlyInAnyOrder(ALLOWED, OTHER);
    assertThat(metastore.loadNamespaceMetadata(OTHER)).doesNotContainKey("owner");
    assertThat(metastore.listTables(ALLOWED)).containsExactly(ALLOWED_TABLE);
    assertThat(metastore.listTables(OTHER)).containsExactly(OTHER_TABLE);
    assertThat(metastore.listViews(ALLOWED)).containsExactly(ALLOWED_VIEW);
    assertThat(metastore.listViews(OTHER)).containsExactly(OTHER_VIEW);
  }

  @Test
  void dropsInOtherDatabaseReportNothingDropped() {
    assertThat(catalog.dropTable(OTHER_TABLE)).isFalse();
    assertThat(catalog.dropView(OTHER_VIEW)).isFalse();
    assertThat(catalog.dropNamespace(OTHER)).isFalse();

    assertThat(metastore.tableExists(OTHER_TABLE)).isTrue();
    assertThat(metastore.viewExists(OTHER_VIEW)).isTrue();
    assertThat(metastore.namespaceExists(OTHER)).isTrue();
  }

  @Test
  void writesWithinAllowedDatabaseReachTheMetastore() {
    TableIdentifier renamedTable = TableIdentifier.of(ALLOWED, "orders_renamed");
    TableIdentifier renamedView = TableIdentifier.of(ALLOWED, "orders_view_renamed");
    TableIdentifier newTable = TableIdentifier.of(ALLOWED, "new_table");

    catalog.setProperties(ALLOWED, Map.of("owner", "team_a"));
    catalog.createTable(newTable, SCHEMA);
    catalog.renameTable(ALLOWED_TABLE, renamedTable);
    catalog.renameView(ALLOWED_VIEW, renamedView);

    assertThat(metastore.loadNamespaceMetadata(ALLOWED)).containsEntry("owner", "team_a");
    assertThat(metastore.listTables(ALLOWED)).containsExactlyInAnyOrder(newTable, renamedTable);
    assertThat(metastore.listViews(ALLOWED)).containsExactly(renamedView);
    assertThat(catalog.dropTable(newTable)).isTrue();
    assertThat(metastore.tableExists(newTable)).isFalse();
  }
}
