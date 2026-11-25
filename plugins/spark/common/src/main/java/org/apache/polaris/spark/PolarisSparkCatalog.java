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
package org.apache.polaris.spark;

import java.io.Closeable;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import org.apache.arrow.util.VisibleForTesting;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.spark.Spark3Util;
// Use the spec class defined at client side under the rest package.
// The spec classes used at client side and server side are different in
// terms of import, where the client side uses the shaded jackson library
// from iceberg-spark-runtime.
import org.apache.polaris.spark.rest.GenericTable;
import org.apache.polaris.spark.utils.PolarisCatalogUtils;
import org.apache.spark.sql.catalyst.analysis.NoSuchNamespaceException;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;
import org.apache.spark.sql.catalyst.analysis.TableAlreadyExistsException;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.Table;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.catalog.TableChange;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A spark TableCatalog Implementation interacts with Polaris specific APIs only. The APIs it
 * interacts with is generic table APIs, and all table operations performed in this class are
 * expected to be for non-iceberg tables.
 */
public class PolarisSparkCatalog implements TableCatalog, Closeable {
  private static final Logger LOGGER = LoggerFactory.getLogger(PolarisSparkCatalog.class);

  private PolarisCatalog polarisCatalog = null;
  private String catalogName = null;
  @VisibleForTesting PolarisCatalogUtils catalogUtils;

  /**
   * Properties of a table creation that is routed through a delegating catalog, such as the Delta
   * catalog, which drops the user table properties before calling back into this catalog.
   *
   * <p>The slot is per thread and shared by all instances of this class, not per catalog. This is
   * safe because the delegating catalog calls back synchronously on the same thread, and {@link
   * #setDelegatedCreateProperties} and {@link #clearDelegatedCreateProperties} are always paired
   * in a {@code try}/{@code finally} around that call.
   */
  private static final ThreadLocal<Map<String, String>> DELEGATED_CREATE_PROPERTIES =
      new ThreadLocal<>();

  public PolarisSparkCatalog(PolarisCatalog polarisCatalog, PolarisCatalogUtils catalogUtils) {
    this.polarisCatalog = polarisCatalog;
    this.catalogUtils = catalogUtils;
  }

  @Override
  public void initialize(String name, CaseInsensitiveStringMap options) {
    this.catalogName = name;
  }

  @Override
  public String name() {
    return catalogName;
  }

  @Override
  public Table loadTable(Identifier identifier) throws NoSuchTableException {
    try {
      GenericTable genericTable =
          this.polarisCatalog.loadGenericTable(Spark3Util.identifierToTableIdentifier(identifier));
      // Currently Hudi supports Spark Datasource V1, therefore we return a V1Table
      if (PolarisCatalogUtils.useHudi(genericTable.format())) {
        return catalogUtils.loadV1SparkTable(genericTable, identifier, name());
      } else {
        return PolarisCatalogUtils.loadV2SparkTable(genericTable);
      }
    } catch (org.apache.iceberg.exceptions.NoSuchTableException e) {
      throw new NoSuchTableException(identifier);
    }
  }

  /** Register a Generic Table without resolving its Spark data source. */
  public void registerGenericTable(
      Identifier identifier, String format, String baseLocation, Map<String, String> properties)
      throws TableAlreadyExistsException, NoSuchNamespaceException {
    try {
      this.polarisCatalog.createGenericTable(
          Spark3Util.identifierToTableIdentifier(identifier),
          format,
          baseLocation,
          null,
          properties);
    } catch (AlreadyExistsException e) {
      throw new TableAlreadyExistsException(identifier);
    } catch (org.apache.iceberg.exceptions.NoSuchNamespaceException e) {
      throw new NoSuchNamespaceException(identifier.namespace());
    }
  }

  /** Return a Generic Table's format without resolving its Spark data source. */
  public String getTableFormat(Identifier identifier) throws NoSuchTableException {
    try {
      return this.polarisCatalog
          .loadGenericTable(Spark3Util.identifierToTableIdentifier(identifier))
          .format();
    } catch (org.apache.iceberg.exceptions.NoSuchTableException e) {
      throw new NoSuchTableException(identifier);
    }
  }

  /**
   * Records the original properties of a table creation that is delegated to another catalog on
   * the current thread. They are merged into the properties of the resulting {@link
   * #createTable} call. Must be paired with {@link #clearDelegatedCreateProperties()}.
   */
  void setDelegatedCreateProperties(Map<String, String> properties) {
    DELEGATED_CREATE_PROPERTIES.set(properties);
  }

  void clearDelegatedCreateProperties() {
    DELEGATED_CREATE_PROPERTIES.remove();
  }

  @Override
  @SuppressWarnings({"deprecation", "RedundantSuppression"})
  public Table createTable(
      Identifier identifier,
      StructType schema,
      Transform[] transforms,
      Map<String, String> properties)
      throws TableAlreadyExistsException, NoSuchNamespaceException {
    Map<String, String> originalProperties = DELEGATED_CREATE_PROPERTIES.get();
    if (originalProperties != null) {
      // The delegating catalog may have dropped the user table properties; restore them, keeping
      // the values it passed (e.g. location and provider) for keys present in both. Write options
      // from OPTIONS (...) are not table properties, and Delta does not persist them either.
      Map<String, String> mergedProperties = new HashMap<>();
      originalProperties.forEach(
          (key, value) -> {
            if (!key.startsWith(TableCatalog.OPTION_PREFIX)) {
              mergedProperties.put(key, value);
            }
          });
      mergedProperties.putAll(properties);
      properties = mergedProperties;
    }
    try {
      String format = properties.get(PolarisCatalogUtils.TABLE_PROVIDER_KEY);

      String baseLocation;
      // Extract the base table location from the spark properties.
      // Spark pass the table base location either with the
      // TableCatalog.PROP_LOCATION key, or with "path" key if created
      // with the path option.
      if (properties.get(TableCatalog.PROP_LOCATION) != null) {
        baseLocation = properties.get(TableCatalog.PROP_LOCATION);
        if (properties.get(PolarisCatalogUtils.TABLE_PATH_KEY) != null) {
          LOGGER.debug(
              "Both location and path are propagated in the table properties, location {}, path {}",
              baseLocation,
              properties.get(PolarisCatalogUtils.TABLE_PATH_KEY));
        }
      } else {
        baseLocation = properties.get(PolarisCatalogUtils.TABLE_PATH_KEY);
      }
      GenericTable genericTable =
          this.polarisCatalog.createGenericTable(
              Spark3Util.identifierToTableIdentifier(identifier),
              format,
              baseLocation,
              null,
              properties);
      // Currently Hudi supports Spark Datasource V1, therefore we return a V1Table
      if (PolarisCatalogUtils.useHudi(format)) {
        return catalogUtils.loadV1SparkTable(genericTable, identifier, name());
      } else {
        return PolarisCatalogUtils.loadV2SparkTable(genericTable);
      }
    } catch (AlreadyExistsException e) {
      throw new TableAlreadyExistsException(identifier);
    }
  }

  @Override
  public Table alterTable(Identifier identifier, TableChange... changes)
      throws NoSuchTableException {
    // alterTable currently is not supported for generic tables
    throw new UnsupportedOperationException("alterTable operation is not supported");
  }

  @Override
  public boolean purgeTable(Identifier ident) {
    // purgeTable for generic table will only do a drop without purge
    return dropTable(ident);
  }

  @Override
  public boolean dropTable(Identifier identifier) {
    return this.polarisCatalog.dropGenericTable(Spark3Util.identifierToTableIdentifier(identifier));
  }

  @Override
  public void renameTable(Identifier from, Identifier to)
      throws NoSuchTableException, TableAlreadyExistsException {
    throw new UnsupportedOperationException("renameTable operation is not supported");
  }

  @Override
  public Identifier[] listTables(String[] namespace) {
    try {
      return this.polarisCatalog.listGenericTables(Namespace.of(namespace)).stream()
          .map(ident -> Identifier.of(ident.namespace().levels(), ident.name()))
          .toArray(Identifier[]::new);
    } catch (UnsupportedOperationException ex) {
      return new Identifier[0];
    }
  }

  @Override
  public void close() throws IOException {
    if (this.polarisCatalog != null) {
      this.polarisCatalog.close();
    }
  }
}
