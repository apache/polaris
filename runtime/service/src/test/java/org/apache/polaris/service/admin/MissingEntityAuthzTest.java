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
package org.apache.polaris.service.admin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import jakarta.inject.Inject;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.stream.Stream;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NoSuchViewException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.rest.requests.CreateNamespaceRequest;
import org.apache.iceberg.rest.requests.RenameTableRequest;
import org.apache.iceberg.rest.requests.UpdateNamespacePropertiesRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.polaris.core.auth.PolarisPrincipal;
import org.apache.polaris.core.auth.PolarisPrincipalAttributes;
import org.apache.polaris.core.collection.ImmutableAttributeMap;
import org.apache.polaris.core.entity.NamespaceEntity;
import org.apache.polaris.core.entity.PolarisEntity;
import org.apache.polaris.core.entity.PolarisEntitySubType;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.entity.PolarisPrivilege;
import org.apache.polaris.core.entity.PrincipalRoleEntity;
import org.apache.polaris.service.Profiles;
import org.apache.polaris.service.catalog.AccessDelegationMode;
import org.apache.polaris.service.catalog.iceberg.IcebergCatalogHandler;
import org.apache.polaris.service.catalog.iceberg.IcebergCatalogHandlerFactory;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Verifies the responses to requests for entities that do not exist: not found if the grants of the
 * caller would let it perform the operation on that entity, forbidden otherwise.
 */
@QuarkusTest
@TestProfile(Profiles.PolarisAuthzBaseProfile.class)
class MissingEntityAuthzTest extends PolarisAuthzTestBase {
  private static final String MISSING_CATALOG = "missing-catalog";
  private static final String MISSING = "missing";
  private static final Namespace MISSING_NS = Namespace.of("missing-ns");
  private static final Namespace MISSING_NS_IN_NS1 = Namespace.of("ns1", "missing-ns");
  private static final Namespace NS_IN_MISSING_NS = Namespace.of("missing-ns", "child");

  /** The namespace that clients look up metadata tables and branches of {@link #TABLE_NS1_1} in. */
  private static final Namespace NS_NAMED_LIKE_TABLE_NS1_1 =
      Namespace.of(TABLE_NS1_1.namespace().level(0), TABLE_NS1_1.name());

  /**
   * A principal role without any catalog role. A denial names the roles of the caller, which
   * include its catalog roles in a catalog that exists.
   */
  private static final String OUTSIDER_ROLE = "outsider_role";

  @Inject IcebergCatalogHandlerFactory icebergCatalogHandlerFactory;

  @BeforeEach
  void createOutsiderRole() {
    newRootAdminService()
        .createPrincipalRole(new PrincipalRoleEntity.Builder().setName(OUTSIDER_ROLE).build());
    assertSuccess(newRootAdminService().assignPrincipalRole(PRINCIPAL_NAME, OUTSIDER_ROLE));
  }

  /** An operation on one entity of a catalog. */
  private record CatalogOperation<T>(String name, BiConsumer<IcebergCatalogHandler, T> action) {
    @Override
    public String toString() {
      return name;
    }
  }

  private static <T> CatalogOperation<T> op(
      String name, BiConsumer<IcebergCatalogHandler, T> action) {
    return new CatalogOperation<>(name, action);
  }

  private static final List<CatalogOperation<Namespace>> NAMESPACE_OPERATIONS =
      List.of(
          op("loadNamespaceMetadata", IcebergCatalogHandler::loadNamespaceMetadata),
          op("namespaceExists", IcebergCatalogHandler::namespaceExists),
          op("dropNamespace", IcebergCatalogHandler::dropNamespace),
          op("listNamespaces", (handler, ns) -> handler.listNamespaces(ns, null, null)),
          op("listTables", (handler, ns) -> handler.listTables(ns, null, null)),
          op("listViews", (handler, ns) -> handler.listViews(ns, null, null)),
          op(
              "updateNamespaceProperties",
              (handler, ns) ->
                  handler.updateNamespaceProperties(
                      ns, UpdateNamespacePropertiesRequest.builder().update("a", "b").build())),
          op(
              "createNamespace",
              (handler, ns) ->
                  handler.createNamespace(
                      CreateNamespaceRequest.builder()
                          .withNamespace(child(ns, "new-namespace"))
                          .build())),
          op(
              "updateTableForStagedCreate",
              (handler, ns) -> {
                TableIdentifier identifier = TableIdentifier.of(ns, "new-table");
                handler.updateTableForStagedCreate(identifier, updateTableRequest(identifier));
              }));

  private static final List<CatalogOperation<TableIdentifier>> TABLE_OPERATIONS =
      List.of(
          op(
              "loadTable",
              (handler, table) ->
                  handler.loadTable(
                      table,
                      "all",
                      null,
                      EnumSet.noneOf(AccessDelegationMode.class),
                      Optional.empty())),
          op(
              "loadCredentials",
              (handler, table) -> handler.loadCredentials(table, Optional.empty())),
          op("tableExists", IcebergCatalogHandler::tableExists),
          op("dropTableWithoutPurge", IcebergCatalogHandler::dropTableWithoutPurge),
          op("dropTableWithPurge", IcebergCatalogHandler::dropTableWithPurge),
          op(
              "updateTable",
              (handler, table) -> handler.updateTable(table, updateTableRequest(table))),
          op(
              "renameTable",
              (handler, table) ->
                  handler.renameTable(
                      RenameTableRequest.builder()
                          .withSource(table)
                          .withDestination(TableIdentifier.of(NS2, "renamed-table"))
                          .build())));

  private static final List<CatalogOperation<TableIdentifier>> VIEW_OPERATIONS =
      List.of(
          op("loadView", IcebergCatalogHandler::loadView),
          op("viewExists", IcebergCatalogHandler::viewExists),
          op("dropView", IcebergCatalogHandler::dropView),
          op(
              "renameView",
              (handler, view) ->
                  handler.renameView(
                      RenameTableRequest.builder()
                          .withSource(view)
                          .withDestination(TableIdentifier.of(NS2, "renamed-view"))
                          .build())));

  private static Namespace child(Namespace parent, String name) {
    String[] levels = new String[parent.length() + 1];
    System.arraycopy(parent.levels(), 0, levels, 0, parent.length());
    levels[parent.length()] = name;
    return Namespace.of(levels);
  }

  private static UpdateTableRequest updateTableRequest(TableIdentifier identifier) {
    return UpdateTableRequest.create(
        identifier, List.of(), List.of(new MetadataUpdate.SetProperties(Map.of("a", "b"))));
  }

  /**
   * Every catalog operation, pointed at an entity that exists and at entities that do not, together
   * with the error that a caller allowed to perform the operation gets for the missing entity.
   */
  static Stream<Arguments> missingCatalogEntities() {
    Stream<Arguments> namespaces =
        NAMESPACE_OPERATIONS.stream()
            .flatMap(operation ->
                Stream.of(MISSING_NS, MISSING_NS_IN_NS1, NS_IN_MISSING_NS)
                    .map(missing ->
                        Arguments.of(operation, NS1, missing, NoSuchNamespaceException.class)));
    Stream<Arguments> tables =
        TABLE_OPERATIONS.stream()
            .flatMap(operation ->
                Stream.of(
                        TableIdentifier.of(NS1, MISSING),
                        TableIdentifier.of(MISSING_NS, MISSING),
                        // A view is not a table, so table operations treat it as missing.
                        VIEW_NS1_1)
                    .map(missing ->
                        Arguments.of(operation, TABLE_NS1_1, missing, NoSuchTableException.class)));
    Stream<Arguments> views =
        VIEW_OPERATIONS.stream()
            .flatMap(operation ->
                Stream.of(
                        TableIdentifier.of(NS1, MISSING),
                        TableIdentifier.of(MISSING_NS, MISSING),
                        TABLE_NS1_1)
                    .map(missing ->
                        Arguments.of(operation, VIEW_NS1_1, missing, NoSuchViewException.class)));
    return Stream.of(namespaces, tables, views).flatMap(Function.identity());
  }

  @ParameterizedTest
  @MethodSource("missingCatalogEntities")
  <T> void missingEntityIsForbiddenWithoutPrivileges(
      CatalogOperation<T> operation, T existing, T missing) {
    Throwable deniedOnExisting =
        catchThrowable(() -> operation.action().accept(newHandler(CATALOG_NAME), existing));
    assertThat(deniedOnExisting).isInstanceOf(ForbiddenException.class);

    assertThatThrownBy(() -> operation.action().accept(newHandler(CATALOG_NAME), missing))
        .isInstanceOf(ForbiddenException.class)
        .hasMessage(deniedOnExisting.getMessage());
  }

  @ParameterizedTest
  @MethodSource("missingCatalogEntities")
  <T> void missingCatalogIsForbiddenWithoutPrivileges(CatalogOperation<T> operation, T existing) {
    Throwable deniedOnExisting =
        catchThrowable(
            () -> operation.action().accept(newHandler(CATALOG_NAME, OUTSIDER_ROLE), existing));
    assertThat(deniedOnExisting).isInstanceOf(ForbiddenException.class);

    assertThatThrownBy(
            () -> operation.action().accept(newHandler(MISSING_CATALOG, OUTSIDER_ROLE), existing))
        .isInstanceOf(ForbiddenException.class)
        .hasMessage(deniedOnExisting.getMessage());
  }

  @ParameterizedTest
  @MethodSource("missingCatalogEntities")
  <T> void missingEntityIsNotFoundWithCatalogPrivileges(
      CatalogOperation<T> operation, T existing, T missing, Class<? extends Exception> notFound) {
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnCatalogToRole(
                CATALOG_NAME, CATALOG_ROLE1, PolarisPrivilege.CATALOG_MANAGE_CONTENT));

    assertThatThrownBy(() -> operation.action().accept(newHandler(CATALOG_NAME), missing))
        .isInstanceOf(notFound);
  }

  @Test
  void missingEntityIsNotFoundWithNamespacePrivilegesOnlyInThatNamespace() {
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnNamespaceToRole(
                CATALOG_NAME, CATALOG_ROLE1, NS1, PolarisPrivilege.TABLE_READ_PROPERTIES));

    assertThatThrownBy(() -> newHandler(CATALOG_NAME).tableExists(TableIdentifier.of(NS1, MISSING)))
        .isInstanceOf(NoSuchTableException.class);
    assertThatThrownBy(
            () -> newHandler(CATALOG_NAME).tableExists(TableIdentifier.of(NS1A, MISSING)))
        .isInstanceOf(NoSuchTableException.class);
    assertThatThrownBy(() ->
            newHandler(CATALOG_NAME).tableExists(TableIdentifier.of(MISSING_NS_IN_NS1, MISSING)))
        .isInstanceOf(NoSuchTableException.class);
    assertThatThrownBy(() -> newHandler(CATALOG_NAME).tableExists(TableIdentifier.of(NS2, MISSING)))
        .isInstanceOf(ForbiddenException.class);
    assertThatThrownBy(
            () -> newHandler(CATALOG_NAME).tableExists(TableIdentifier.of(MISSING_NS, MISSING)))
        .isInstanceOf(ForbiddenException.class);
  }

  /** The privilege that counts is the one of the operation, here an existence check or a load. */
  @Test
  void missingEntityIsNotFoundOnlyForOperationsThatListPrivilegeAllows() {
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnNamespaceToRole(
                CATALOG_NAME, CATALOG_ROLE1, NS1, PolarisPrivilege.TABLE_LIST));
    TableIdentifier missing = TableIdentifier.of(NS1, MISSING);

    newHandler(CATALOG_NAME).tableExists(TABLE_NS1_1);
    assertThatThrownBy(() -> newHandler(CATALOG_NAME).tableExists(missing))
        .isInstanceOf(NoSuchTableException.class);

    for (TableIdentifier table : List.of(TABLE_NS1_1, missing)) {
      assertThatThrownBy(() ->
              newHandler(CATALOG_NAME)
                  .loadTable(
                      table,
                      "all",
                      null,
                      EnumSet.noneOf(AccessDelegationMode.class),
                      Optional.empty()))
          .isInstanceOf(ForbiddenException.class);
    }
  }

  @Test
  void missingSiblingIsForbiddenWithTablePrivileges() {
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnTableToRole(
                CATALOG_NAME, CATALOG_ROLE1, TABLE_NS1_1, PolarisPrivilege.TABLE_READ_PROPERTIES));

    newHandler(CATALOG_NAME).tableExists(TABLE_NS1_1);
    assertThatThrownBy(() -> newHandler(CATALOG_NAME).tableExists(TableIdentifier.of(NS1, MISSING)))
        .isInstanceOf(ForbiddenException.class);
  }

  /**
   * Clients look up a name as a view and as a table, and only move on to the other on a not-found
   * answer. A caller that may see a table gets not-found for a view of the same name.
   */
  @Test
  void tableIsNotFoundAsViewForCallerThatMaySeeIt() {
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnNamespaceToRole(
                CATALOG_NAME, CATALOG_ROLE1, NS1, PolarisPrivilege.TABLE_READ_DATA));

    assertThatThrownBy(() -> newHandler(CATALOG_NAME).loadView(TABLE_NS1_1))
        .isInstanceOf(NoSuchViewException.class);
    assertThatThrownBy(() -> newHandler(CATALOG_NAME).viewExists(TABLE_NS1_1))
        .isInstanceOf(NoSuchViewException.class);
    assertThatThrownBy(() -> newHandler(CATALOG_NAME).loadView(VIEW_NS1_1))
        .isInstanceOf(ForbiddenException.class);
  }

  /** A caller that may see a view gets not-found for a table of the same name. */
  @Test
  void viewIsNotFoundAsTableForCallerThatMaySeeIt() {
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnNamespaceToRole(
                CATALOG_NAME, CATALOG_ROLE1, NS1, PolarisPrivilege.VIEW_READ_PROPERTIES));

    assertThatThrownBy(() -> loadTable(VIEW_NS1_1)).isInstanceOf(NoSuchTableException.class);
    assertThatThrownBy(() -> newHandler(CATALOG_NAME).tableExists(VIEW_NS1_1))
        .isInstanceOf(NoSuchTableException.class);
    assertThatThrownBy(() -> loadTable(TABLE_NS1_1)).isInstanceOf(ForbiddenException.class);
  }

  /**
   * Clients look up the metadata table {@code ns.tbl.snapshots} or the branch {@code
   * ns.tbl.branch_dev} of table {@code ns.tbl} as a view and as a table in namespace {@code ns.tbl}
   * first, and fall back to table {@code ns.tbl} only on a not-found answer. A caller that may see
   * that table gets one, whether its grants are on the table or on its namespace.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void lookupInNamespaceNamedLikeTableIsNotFoundForCallerThatMaySeeTable(boolean grantOnTable) {
    PolarisAdminService root = newRootAdminService();
    assertSuccess(
        grantOnTable
            ? root.grantPrivilegeOnTableToRole(
                CATALOG_NAME, CATALOG_ROLE1, TABLE_NS1_1, PolarisPrivilege.TABLE_READ_DATA)
            : root.grantPrivilegeOnNamespaceToRole(
                CATALOG_NAME, CATALOG_ROLE1, NS1, PolarisPrivilege.TABLE_READ_DATA));

    for (String name : List.of("snapshots", "branch_dev")) {
      TableIdentifier identifier = TableIdentifier.of(NS_NAMED_LIKE_TABLE_NS1_1, name);
      assertThatThrownBy(() -> loadTable(identifier)).isInstanceOf(NoSuchTableException.class);
      assertThatThrownBy(() -> newHandler(CATALOG_NAME).tableExists(identifier))
          .isInstanceOf(NoSuchTableException.class);
      assertThatThrownBy(() -> newHandler(CATALOG_NAME).loadView(identifier))
          .isInstanceOf(NoSuchViewException.class);
      assertThatThrownBy(() -> newHandler(CATALOG_NAME).viewExists(identifier))
          .isInstanceOf(NoSuchViewException.class);
    }
  }

  /**
   * The not-found answer requires that the table the namespace names exists, and that the caller
   * may check that it does.
   */
  @Test
  void lookupInNamespaceNamedLikeMissingTableIsForbidden() {
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnTableToRole(
                CATALOG_NAME, CATALOG_ROLE1, TABLE_NS1_1, PolarisPrivilege.TABLE_READ_DATA));

    TableIdentifier underMissingTable =
        TableIdentifier.of(child(TABLE_NS1_1.namespace(), MISSING), "snapshots");
    assertThatThrownBy(() -> loadTable(underMissingTable)).isInstanceOf(ForbiddenException.class);
    assertThatThrownBy(() -> newHandler(CATALOG_NAME).loadView(underMissingTable))
        .isInstanceOf(ForbiddenException.class);

    // TABLE_LIST on the namespace lets the caller check that the table does not exist.
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnNamespaceToRole(
                CATALOG_NAME, CATALOG_ROLE1, NS1, PolarisPrivilege.TABLE_READ_DATA));
    assertThatThrownBy(() -> newHandler(CATALOG_NAME).loadView(underMissingTable))
        .isInstanceOf(ForbiddenException.class);
  }

  /**
   * A namespace and a table can have the same name. Whether that namespace exists, and what it
   * holds, does not change the answer to a caller that may see the table but nothing in the
   * namespace. A caller that may read a table in that namespace still loads it.
   */
  @Test
  void lookupInNamespaceNamedLikeTableDoesNotDependOnThatNamespace() {
    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnTableToRole(
                CATALOG_NAME, CATALOG_ROLE1, TABLE_NS1_1, PolarisPrivilege.TABLE_READ_DATA));
    TableIdentifier snapshots = TableIdentifier.of(NS_NAMED_LIKE_TABLE_NS1_1, "snapshots");
    assertThatThrownBy(() -> loadTable(snapshots)).isInstanceOf(NoSuchTableException.class);

    // Created directly: the default location of the namespace is the location of the table, and
    // namespaces cannot have a custom location here.
    PolarisEntity catalog = PolarisEntity.of(catalogEntity);
    PolarisEntity ns1 =
        PolarisEntity.of(
            metaStoreManager.readEntityByName(
                polarisContext,
                PolarisEntity.toCoreList(List.of(catalog)),
                PolarisEntityType.NAMESPACE,
                PolarisEntitySubType.ANY_SUBTYPE,
                NS1.level(0)));
    metaStoreManager.createEntityIfNotExists(
        polarisContext,
        PolarisEntity.toCoreList(List.of(catalog, ns1)),
        new NamespaceEntity.Builder(NS_NAMED_LIKE_TABLE_NS1_1)
            .setCatalogId(catalog.getId())
            .setParentId(ns1.getId())
            .setId(metaStoreManager.generateNewEntityId(polarisContext).getId())
            .setBaseLocation("file:///tmp/authz/ns1/layer1_table_ns/")
            .setCreateTimestamp(System.currentTimeMillis())
            .build());
    baseCatalog.buildTable(snapshots, SCHEMA).create();
    assertThatThrownBy(() -> loadTable(snapshots)).isInstanceOf(NoSuchTableException.class);

    assertSuccess(
        newRootAdminService()
            .grantPrivilegeOnTableToRole(
                CATALOG_NAME, CATALOG_ROLE1, snapshots, PolarisPrivilege.TABLE_READ_DATA));
    loadTable(snapshots);
    newHandler(CATALOG_NAME)
        .loadTable(
            snapshots,
            "all",
            null,
            EnumSet.of(AccessDelegationMode.VENDED_CREDENTIALS),
            Optional.empty());
  }

  private void loadTable(TableIdentifier table) {
    newHandler(CATALOG_NAME)
        .loadTable(
            table, "all", null, EnumSet.noneOf(AccessDelegationMode.class), Optional.empty());
  }

  /**
   * Privileges on the roles of a catalog are granted through the roles of that catalog, so no
   * caller holds them in a catalog that does not exist, not even root.
   */
  @Test
  void listingRolesOfMissingCatalogIsForbiddenForEveryCaller() {
    Throwable deniedOnExisting = catchThrowable(() -> caller().listCatalogRoles(CATALOG_NAME));
    assertThat(deniedOnExisting).isInstanceOf(ForbiddenException.class);

    assertThatThrownBy(() -> caller().listCatalogRoles(MISSING_CATALOG))
        .isInstanceOf(ForbiddenException.class)
        .hasMessage(deniedOnExisting.getMessage());
    assertThatThrownBy(() -> newRootAdminService().listCatalogRoles(MISSING_CATALOG))
        .isInstanceOf(ForbiddenException.class);
  }

  /** A management operation on one entity, named by the catalog and the entity it acts on. */
  private record AdminOperation(String name, AdminAction action) {
    @Override
    public String toString() {
      return name;
    }
  }

  @FunctionalInterface
  private interface AdminAction {
    void run(PolarisAdminService service, String catalog, String name);
  }

  private static Arguments admin(
      String name,
      AdminAction action,
      String existingCatalog,
      String existing,
      String missingCatalog,
      String missing) {
    return Arguments.of(
        new AdminOperation(name, action), existingCatalog, existing, missingCatalog, missing);
  }

  static Stream<Arguments> missingManagementEntities() {
    AdminAction grantOnNamespace =
        (service, catalog, name) ->
            service.grantPrivilegeOnNamespaceToRole(
                catalog, CATALOG_ROLE2, Namespace.of(name), PolarisPrivilege.NAMESPACE_LIST);
    AdminAction grantOnTable =
        (service, catalog, name) ->
            service.grantPrivilegeOnTableToRole(
                catalog,
                CATALOG_ROLE2,
                TableIdentifier.of(NS1, name),
                PolarisPrivilege.TABLE_READ_DATA);
    AdminAction grantOnView =
        (service, catalog, name) ->
            service.grantPrivilegeOnViewToRole(
                catalog,
                CATALOG_ROLE2,
                TableIdentifier.of(NS1, name),
                PolarisPrivilege.VIEW_READ_PROPERTIES);
    AdminAction grantToCatalogRole =
        (service, catalog, name) ->
            service.grantPrivilegeOnCatalogToRole(catalog, name, PolarisPrivilege.NAMESPACE_LIST);
    AdminAction assignCatalogRole =
        (service, catalog, name) ->
            service.assignCatalogRoleToPrincipalRole(PRINCIPAL_ROLE2, catalog, name);
    return Stream.of(
        admin(
            "getCatalog", (s, c, n) -> s.getCatalog(n), null, CATALOG_NAME, null, MISSING_CATALOG),
        admin(
            "deleteCatalog",
            (s, c, n) -> s.deleteCatalog(n),
            null,
            CATALOG_NAME,
            null,
            MISSING_CATALOG),
        admin("getPrincipal", (s, c, n) -> s.getPrincipal(n), null, "root", null, MISSING),
        admin("deletePrincipal", (s, c, n) -> s.deletePrincipal(n), null, "root", null, MISSING),
        admin(
            "getPrincipalRole",
            (s, c, n) -> s.getPrincipalRole(n),
            null,
            PRINCIPAL_ROLE2,
            null,
            MISSING),
        admin(
            "deletePrincipalRole",
            (s, c, n) -> s.deletePrincipalRole(n),
            null,
            PRINCIPAL_ROLE2,
            null,
            MISSING),
        admin(
            "assignPrincipalRole to a missing principal",
            (s, c, n) -> s.assignPrincipalRole(n, PRINCIPAL_ROLE2),
            null,
            "root",
            null,
            MISSING),
        admin(
            "assignPrincipalRole of a missing role",
            (s, c, n) -> s.assignPrincipalRole("root", n),
            null,
            PRINCIPAL_ROLE2,
            null,
            MISSING),
        admin(
            "grantPrivilegeOnRootContainerToPrincipalRole",
            (s, c, n) ->
                s.grantPrivilegeOnRootContainerToPrincipalRole(n, PolarisPrivilege.CATALOG_LIST),
            null,
            PRINCIPAL_ROLE2,
            null,
            MISSING),
        admin(
            "getCatalogRole",
            PolarisAdminService::getCatalogRole,
            CATALOG_NAME,
            CATALOG_ROLE2,
            CATALOG_NAME,
            MISSING),
        admin(
            "deleteCatalogRole",
            PolarisAdminService::deleteCatalogRole,
            CATALOG_NAME,
            CATALOG_ROLE2,
            CATALOG_NAME,
            MISSING),
        admin(
            "listGrantsForCatalogRole",
            PolarisAdminService::listGrantsForCatalogRole,
            CATALOG_NAME,
            CATALOG_ROLE2,
            CATALOG_NAME,
            MISSING),
        admin(
            "assignCatalogRoleToPrincipalRole",
            assignCatalogRole,
            CATALOG_NAME,
            CATALOG_ROLE2,
            CATALOG_NAME,
            MISSING),
        admin(
            "grantPrivilegeOnCatalogToRole",
            grantToCatalogRole,
            CATALOG_NAME,
            CATALOG_ROLE2,
            CATALOG_NAME,
            MISSING),
        admin(
            "grantPrivilegeOnNamespaceToRole",
            grantOnNamespace,
            CATALOG_NAME,
            NS1.level(0),
            CATALOG_NAME,
            MISSING),
        admin(
            "grantPrivilegeOnTableToRole",
            grantOnTable,
            CATALOG_NAME,
            TABLE_NS1_1.name(),
            CATALOG_NAME,
            MISSING),
        admin(
            "grantPrivilegeOnTableToRole on a view",
            grantOnTable,
            CATALOG_NAME,
            TABLE_NS1_1.name(),
            CATALOG_NAME,
            VIEW_NS1_1.name()),
        admin(
            "grantPrivilegeOnViewToRole",
            grantOnView,
            CATALOG_NAME,
            VIEW_NS1_1.name(),
            CATALOG_NAME,
            MISSING));
  }

  @ParameterizedTest
  @MethodSource("missingManagementEntities")
  void missingManagementEntityIsForbiddenWithoutPrivileges(
      AdminOperation operation,
      String existingCatalog,
      String existing,
      String missingCatalog,
      String missing) {
    Throwable deniedOnExisting =
        catchThrowable(() -> operation.action().run(caller(), existingCatalog, existing));
    assertThat(deniedOnExisting).isInstanceOf(ForbiddenException.class);

    assertThatThrownBy(() -> operation.action().run(caller(), missingCatalog, missing))
        .isInstanceOf(ForbiddenException.class)
        .hasMessage(deniedOnExisting.getMessage());
  }

  @ParameterizedTest
  @MethodSource("missingManagementEntities")
  void missingManagementEntityIsNotFoundForRoot(
      AdminOperation operation,
      String existingCatalog,
      String existing,
      String missingCatalog,
      String missing) {
    assertThatThrownBy(() -> operation.action().run(newRootAdminService(), missingCatalog, missing))
        .isInstanceOfAny(
            NotFoundException.class,
            NoSuchNamespaceException.class,
            NoSuchTableException.class,
            NoSuchViewException.class);
  }

  private PolarisPrincipal callerPrincipal(String principalRole) {
    return PolarisPrincipal.of(
        principalEntity.getName(),
        ImmutableAttributeMap.builder()
            .put(PolarisPrincipalAttributes.PRINCIPAL_ENTITY_ATTRIBUTE_KEY, principalEntity)
            .build(),
        Set.of(principalRole));
  }

  /** A handler for a caller that holds catalog roles in {@link #CATALOG_NAME}. */
  private IcebergCatalogHandler newHandler(String catalogName) {
    return newHandler(catalogName, PRINCIPAL_ROLE1);
  }

  private IcebergCatalogHandler newHandler(String catalogName, String principalRole) {
    return icebergCatalogHandlerFactory.createHandler(catalogName, callerPrincipal(principalRole));
  }

  private PolarisAdminService caller() {
    return PolarisAdminServiceTestSupport.newAdminService(
        callContext,
        resolutionManifestFactory,
        metaStoreManager,
        userSecretsManager,
        serviceIdentityProvider,
        callerPrincipal(OUTSIDER_ROLE),
        polarisAuthorizer,
        reservedProperties);
  }
}
