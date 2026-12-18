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

import java.io.Closeable;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.LoadContext;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.catalog.ViewCatalog;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NoSuchViewException;
import org.apache.iceberg.view.BaseMetastoreViewCatalog;
import org.apache.iceberg.view.View;
import org.apache.iceberg.view.ViewBuilder;

/**
 * Restricts a Hive federated catalog to the databases named in its {@value #ALLOWED_DATABASES}
 * connection property, so that several Polaris catalogs can share one Hive Metastore while each
 * exposes a different set of databases.
 *
 * <p>A database outside the allow-list appears absent to every caller: it is left out of namespace
 * listings, and loading it, or a table or view in it, fails as if it did not exist. Writes that
 * target such a database are rejected before they reach the metastore, and renames require both the
 * source and the destination database to be allowed. Database names are matched ignoring case, as
 * the Hive Metastore does.
 *
 * <p>The database is the first level of a namespace. Metadata tables such as {@code
 * db.orders.snapshots} have a two-level namespace and belong to database {@code db}.
 */
final class DatabaseAllowlistCatalog<C extends BaseMetastoreViewCatalog & SupportsNamespaces>
    implements Catalog, SupportsNamespaces, ViewCatalog, Closeable {

  /** Connection property holding the comma-separated names of the databases the catalog exposes. */
  static final String ALLOWED_DATABASES = "allowed-databases";

  private final C delegate;
  private final Set<String> allowedDatabases;

  DatabaseAllowlistCatalog(C delegate, Set<String> allowedDatabases) {
    this.delegate = delegate;
    this.allowedDatabases = allowedDatabases;
  }

  /**
   * Parses the value of the {@value #ALLOWED_DATABASES} connection property: database names
   * separated by commas, with surrounding whitespace and empty entries ignored.
   */
  static Set<String> parseAllowedDatabases(String value) {
    return Arrays.stream(value.split(","))
        .map(String::trim)
        .filter(name -> !name.isEmpty())
        .map(name -> name.toLowerCase(Locale.ROOT))
        .collect(Collectors.toUnmodifiableSet());
  }

  private boolean isAllowed(Namespace namespace) {
    return !namespace.isEmpty()
        && allowedDatabases.contains(namespace.level(0).toLowerCase(Locale.ROOT));
  }

  private void checkNamespace(Namespace namespace) {
    if (!isAllowed(namespace)) {
      throw new NoSuchNamespaceException("Namespace does not exist: %s", namespace);
    }
  }

  private void checkTable(TableIdentifier identifier) {
    if (!isAllowed(identifier.namespace())) {
      throw new NoSuchTableException("Table does not exist: %s", identifier);
    }
  }

  private void checkView(TableIdentifier identifier) {
    if (!isAllowed(identifier.namespace())) {
      throw new NoSuchViewException("View does not exist: %s", identifier);
    }
  }

  @Override
  public String name() {
    return delegate.name();
  }

  @Override
  public void initialize(String name, Map<String, String> properties) {
    delegate.initialize(name, properties);
  }

  // Namespaces

  @Override
  public void createNamespace(Namespace namespace, Map<String, String> metadata) {
    // Not-found does not fit a create, and already-exists would reveal the database: answer
    // forbidden whether or not it exists.
    if (!isAllowed(namespace)) {
      throw new ForbiddenException(
          "Database %s is not in the allowed databases of this catalog", namespace);
    }
    delegate.createNamespace(namespace, metadata);
  }

  @Override
  public List<Namespace> listNamespaces(Namespace namespace) {
    if (namespace.isEmpty()) {
      return delegate.listNamespaces(namespace).stream().filter(this::isAllowed).toList();
    }
    checkNamespace(namespace);
    return delegate.listNamespaces(namespace);
  }

  @Override
  public Map<String, String> loadNamespaceMetadata(Namespace namespace) {
    checkNamespace(namespace);
    return delegate.loadNamespaceMetadata(namespace);
  }

  @Override
  public boolean dropNamespace(Namespace namespace) {
    return isAllowed(namespace) && delegate.dropNamespace(namespace);
  }

  @Override
  public boolean setProperties(Namespace namespace, Map<String, String> properties) {
    checkNamespace(namespace);
    return delegate.setProperties(namespace, properties);
  }

  @Override
  public boolean removeProperties(Namespace namespace, Set<String> properties) {
    checkNamespace(namespace);
    return delegate.removeProperties(namespace, properties);
  }

  @Override
  public boolean namespaceExists(Namespace namespace) {
    return isAllowed(namespace) && delegate.namespaceExists(namespace);
  }

  // Tables

  @Override
  public List<TableIdentifier> listTables(Namespace namespace) {
    checkNamespace(namespace);
    return delegate.listTables(namespace);
  }

  @Override
  public TableBuilder buildTable(TableIdentifier identifier, Schema schema) {
    checkNamespace(identifier.namespace());
    return delegate.buildTable(identifier, schema);
  }

  @Override
  public Table registerTable(TableIdentifier identifier, String metadataFileLocation) {
    checkNamespace(identifier.namespace());
    return delegate.registerTable(identifier, metadataFileLocation);
  }

  @Override
  public Table registerTable(
      TableIdentifier identifier, String metadataFileLocation, boolean overwrite) {
    checkNamespace(identifier.namespace());
    return delegate.registerTable(identifier, metadataFileLocation, overwrite);
  }

  @Override
  public Table loadTable(TableIdentifier identifier) {
    checkTable(identifier);
    return delegate.loadTable(identifier);
  }

  @Override
  public Table loadTable(TableIdentifier identifier, LoadContext loadContext) {
    checkTable(identifier);
    return delegate.loadTable(identifier, loadContext);
  }

  @Override
  public boolean tableExists(TableIdentifier identifier) {
    return isAllowed(identifier.namespace()) && delegate.tableExists(identifier);
  }

  @Override
  public boolean dropTable(TableIdentifier identifier, boolean purge) {
    return isAllowed(identifier.namespace()) && delegate.dropTable(identifier, purge);
  }

  @Override
  public void renameTable(TableIdentifier from, TableIdentifier to) {
    checkTable(from);
    checkNamespace(to.namespace());
    delegate.renameTable(from, to);
  }

  @Override
  public void invalidateTable(TableIdentifier identifier) {
    if (isAllowed(identifier.namespace())) {
      delegate.invalidateTable(identifier);
    }
  }

  // Views

  @Override
  public List<TableIdentifier> listViews(Namespace namespace) {
    checkNamespace(namespace);
    return delegate.listViews(namespace);
  }

  @Override
  public View loadView(TableIdentifier identifier) {
    checkView(identifier);
    return delegate.loadView(identifier);
  }

  @Override
  public View loadView(TableIdentifier identifier, LoadContext loadContext) {
    checkView(identifier);
    return delegate.loadView(identifier, loadContext);
  }

  @Override
  public boolean viewExists(TableIdentifier identifier) {
    return isAllowed(identifier.namespace()) && delegate.viewExists(identifier);
  }

  @Override
  public ViewBuilder buildView(TableIdentifier identifier) {
    checkNamespace(identifier.namespace());
    return delegate.buildView(identifier);
  }

  @Override
  public View registerView(TableIdentifier identifier, String metadataFileLocation) {
    checkNamespace(identifier.namespace());
    return delegate.registerView(identifier, metadataFileLocation);
  }

  @Override
  public boolean dropView(TableIdentifier identifier) {
    return isAllowed(identifier.namespace()) && delegate.dropView(identifier);
  }

  @Override
  public void renameView(TableIdentifier from, TableIdentifier to) {
    checkView(from);
    checkNamespace(to.namespace());
    delegate.renameView(from, to);
  }

  @Override
  public void invalidateView(TableIdentifier identifier) {
    if (isAllowed(identifier.namespace())) {
      delegate.invalidateView(identifier);
    }
  }

  @Override
  public void close() throws IOException {
    delegate.close();
  }
}
