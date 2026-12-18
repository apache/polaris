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
package org.apache.polaris.service.catalog.directory;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;
import java.util.stream.Stream;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.types.Types;
import org.apache.polaris.core.auth.PolarisAuthorizableOperation;
import org.apache.polaris.core.catalog.LocalCatalogFactory;
import org.apache.polaris.core.catalog.PolarisCatalogHelpers;
import org.apache.polaris.core.entity.PolarisEntity;
import org.apache.polaris.core.entity.PolarisEntitySubType;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.entity.table.DirectoryEntity;
import org.apache.polaris.core.persistence.PolarisObjectMapperUtil;
import org.apache.polaris.core.persistence.PolarisResolvedPathWrapper;
import org.apache.polaris.core.persistence.pagination.Page;
import org.apache.polaris.core.persistence.pagination.PageToken;
import org.apache.polaris.core.persistence.resolver.PolarisResolutionManifest;
import org.apache.polaris.core.persistence.resolver.ResolvedPathKey;
import org.apache.polaris.core.persistence.resolver.ResolverPath;
import org.apache.polaris.immutables.PolarisImmutable;
import org.apache.polaris.service.catalog.common.CatalogHandler;
import org.apache.polaris.service.catalog.common.CatalogUtils;
import org.apache.polaris.service.catalog.iceberg.LocalIcebergCatalog;
import org.apache.polaris.service.types.Directory;
import org.apache.polaris.service.types.DirectoryFilter;
import org.apache.polaris.service.types.DirectoryScannerConfig;
import org.apache.polaris.service.types.ListDirectoriesResponse;
import org.apache.polaris.service.types.LoadDirectoryResponse;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@PolarisImmutable
@SuppressWarnings("immutables:incompat")
public abstract class DirectoryCatalogHandler extends CatalogHandler {
  private static final Logger LOGGER = LoggerFactory.getLogger(DirectoryCatalogHandler.class);

  /** Schema of the directory inventory table, defined by the Directories API specification. */
  public static final Schema DIRECTORY_TABLE_SCHEMA =
      new Schema(
          required(1, "file_uri", Types.StringType.get(), "The fully qualified URI of the object"),
          optional(
              2,
              "content_type",
              Types.StringType.get(),
              "The MIME content type (RFC 2045) of the object"),
          optional(3, "size", Types.LongType.get(), "The size of the object in bytes"),
          optional(
              4,
              "checksum_algorithm",
              Types.StringType.get(),
              "The algorithm of checksum (for example SHA-256)"),
          optional(
              5,
              "checksum",
              Types.StringType.get(),
              "The object checksum computed with checksum_algorithm"),
          required(
              6,
              "last_modified",
              Types.TimestampType.withZone(),
              "The last modification time reported by the object store"),
          optional(
              7,
              "metadata",
              Types.MapType.ofRequired(8, 9, Types.StringType.get(), Types.StringType.get()),
              "Additional labels and tags from the object store"));

  /**
   * Suffix of the inventory table name. A directory and its inventory table cannot share a name:
   * both are table-like entities, and names are unique among table-like entities of a namespace.
   */
  static final String INVENTORY_TABLE_SUFFIX = "__inventory";

  static TableIdentifier inventoryTableIdentifier(TableIdentifier directory) {
    return TableIdentifier.of(directory.namespace(), directory.name() + INVENTORY_TABLE_SUFFIX);
  }

  /**
   * Serializes the scanner configuration to store it in the directory entity. An empty scanner
   * configuration is not stored, as it is equivalent to no scanner configuration.
   */
  private static @Nullable String toJson(@Nullable DirectoryScannerConfig scannerConfig) {
    if (scannerConfig == null || scannerConfig.equals(DirectoryScannerConfig.builder().build())) {
      return null;
    }
    return PolarisObjectMapperUtil.serialize(scannerConfig);
  }

  private static @Nullable DirectoryScannerConfig fromJson(@Nullable String scannerConfig) {
    return scannerConfig == null
        ? null
        : PolarisObjectMapperUtil.deserialize(scannerConfig, DirectoryScannerConfig.class);
  }

  /** Rejects filter patterns that are not valid regular expressions. */
  private static void validateScannerConfig(@Nullable DirectoryScannerConfig scannerConfig) {
    DirectoryFilter filter = scannerConfig == null ? null : scannerConfig.getFilter();
    if (filter == null) {
      return;
    }
    Stream.of(filter.getInclude(), filter.getExclude())
        .filter(Objects::nonNull)
        .flatMap(List::stream)
        .forEach(DirectoryCatalogHandler::validatePattern);
  }

  private static void validatePattern(@Nullable String pattern) {
    if (pattern == null) {
      throw new BadRequestException("Invalid directory filter: null pattern");
    }
    try {
      Pattern.compile(pattern);
    } catch (PatternSyntaxException e) {
      throw new BadRequestException(e, "Invalid directory filter: %s", e.getMessage());
    }
  }

  protected abstract LocalCatalogFactory localCatalogFactory();

  private PolarisDirectoryCatalog directoryCatalog;
  private Catalog icebergCatalog;
  private TableIdentifier inventoryTable;

  /**
   * The underlying Iceberg catalog manipulates the inventory table, which is not the identifier
   * targeted by the request: it must be added as a passthrough resolution path as well.
   */
  @Override
  protected PolarisResolutionManifest newResolutionManifest() {
    PolarisResolutionManifest manifest = super.newResolutionManifest();
    if (inventoryTable != null) {
      manifest.addPassthroughPath(
          new ResolverPath(
              PolarisCatalogHelpers.tableIdentifierToList(inventoryTable),
              PolarisEntityType.TABLE_LIKE,
              true /* optional */));
    }
    return manifest;
  }

  @Override
  protected void initializeCatalog() {
    // The inventory table is an Iceberg table managed by Polaris, which an external catalog does
    // not support.
    if (resolutionManifest.getResolvedCatalogEntity().isExternal()) {
      throw new BadRequestException("Directories are only supported on internal catalogs.");
    }
    this.directoryCatalog =
        new PolarisDirectoryCatalog(metaStoreManager(), callContext(), this.resolutionManifest);
    // Initialize an IcebergCatalog for creating/dropping the associated Iceberg tables
    this.icebergCatalog = localCatalogFactory().createCatalog(this.resolutionManifest);
  }

  public ListDirectoriesResponse listDirectories(
      Namespace parent, String pageToken, Integer pageSize) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.LIST_TABLES;
    authorizeBasicNamespaceOperationOrThrow(op, parent);

    // The directories API uses the Polaris pagination rules: unlike the Iceberg REST API, the
    // response may be paginated even if the request has neither a page token nor a page size.
    PageToken pageRequest =
        PageToken.build(pageToken, pageSize, maxPageSize(), this::shouldDecodeToken);
    Page<TableIdentifier> page = directoryCatalog.listDirectories(parent, pageRequest);
    return ListDirectoriesResponse.builder()
        .setIdentifiers(new LinkedHashSet<>(page.items()))
        .setNextPageToken(page.encodedResponseToken())
        .build();
  }

  public LoadDirectoryResponse createDirectory(
      TableIdentifier identifier,
      String baseLocation,
      @Nullable DirectoryScannerConfig scannerConfig,
      Map<String, String> properties) {
    this.inventoryTable = inventoryTableIdentifier(identifier);
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.CREATE_TABLE_DIRECT;
    authorizeCreateTableLikeUnderNamespaceOperationOrThrow(op, identifier);

    validateScannerConfig(scannerConfig);
    directoryCatalog.checkDirectoryDoesNotExist(identifier);

    PolarisResolvedPathWrapper resolvedParent =
        resolutionManifest.getResolvedPath(ResolvedPathKey.ofNamespace(identifier.namespace()));
    // The base location is validated like a table location: within the allowed locations, and
    // with no overlap with the location of a sibling table, view, directory or namespace.
    List<PolarisEntity> namespacePath = resolvedParent.getRawFullPath();
    CatalogUtils.validateLocationsForTableLike(
        realmConfig(), identifier, Set.of(baseLocation), namespacePath);
    ((LocalIcebergCatalog) icebergCatalog)
        .validateNoDirectoryLocationOverlap(identifier, baseLocation, namespacePath);

    // The inventory table is created before the directory: when the catalog allows unstructured
    // or overlapping table locations, it can be under the base location, which the location
    // overlap check of the table would reject once the directory exists. If the inventory table
    // cannot be created, for example because its name is used, there is nothing to roll back.
    this.icebergCatalog.createTable(inventoryTable, DIRECTORY_TABLE_SCHEMA);
    LOGGER.debug("Created inventory table {} for directory {}", inventoryTable, identifier);

    DirectoryEntity createdEntity;
    try {
      createdEntity =
          this.directoryCatalog.createDirectory(
              identifier, baseLocation, toJson(scannerConfig), properties);
    } catch (RuntimeException e) {
      LOGGER.warn(
          "Failed to create directory {}, dropping its inventory table {}",
          identifier,
          inventoryTable,
          e);
      try {
        this.icebergCatalog.dropTable(inventoryTable, false);
      } catch (RuntimeException rollbackFailure) {
        e.addSuppressed(rollbackFailure);
      }
      throw e;
    }

    return LoadDirectoryResponse.builder()
        .setDirectory(toDirectory(createdEntity, inventoryTable))
        .build();
  }

  public LoadDirectoryResponse loadDirectory(TableIdentifier identifier) {
    this.inventoryTable = inventoryTableIdentifier(identifier);
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.LOAD_TABLE;
    resolveAndAuthorizeBasicTableLikeOperationOrThrow(
        op, PolarisEntitySubType.DIRECTORY, identifier);

    DirectoryEntity loadedEntity = this.directoryCatalog.loadDirectory(identifier);
    return LoadDirectoryResponse.builder()
        .setDirectory(toDirectory(loadedEntity, existingInventoryTable()))
        .build();
  }

  public LoadDirectoryResponse updateDirectory(
      TableIdentifier identifier,
      @Nullable DirectoryScannerConfig scannerConfig,
      @Nullable Map<String, String> properties) {
    this.inventoryTable = inventoryTableIdentifier(identifier);
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.UPDATE_TABLE;
    resolveAndAuthorizeBasicTableLikeOperationOrThrow(
        op, PolarisEntitySubType.DIRECTORY, identifier);

    validateScannerConfig(scannerConfig);
    DirectoryEntity currentEntity = this.directoryCatalog.loadDirectory(identifier);
    // A field absent from the request is left unchanged, a provided field replaces the current
    // value, and an empty field clears it.
    String newScannerConfig =
        scannerConfig == null ? currentEntity.getScannerConfig() : toJson(scannerConfig);
    Map<String, String> newProperties =
        properties == null ? currentEntity.getPropertiesAsMap() : properties;

    DirectoryEntity updatedEntity =
        this.directoryCatalog.updateDirectory(currentEntity, newScannerConfig, newProperties);
    return LoadDirectoryResponse.builder()
        .setDirectory(toDirectory(updatedEntity, existingInventoryTable()))
        .build();
  }

  public boolean dropDirectory(TableIdentifier identifier) {
    this.inventoryTable = inventoryTableIdentifier(identifier);
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.DROP_TABLE_WITHOUT_PURGE;
    resolveAndAuthorizeBasicTableLikeOperationOrThrow(
        op, PolarisEntitySubType.DIRECTORY, identifier);

    // Verify the directory exists before attempting to drop the associated table
    this.directoryCatalog.loadDirectory(identifier);

    // Drop the inventory table first, without purging its files: if this fails, the directory
    // entity is still intact and the operation can be retried. The inventory table may have been
    // dropped already, for example through the Iceberg REST API.
    if (existingInventoryTable() != null) {
      this.icebergCatalog.dropTable(inventoryTable, false);
      LOGGER.debug("Dropped inventory table {} for directory {}", inventoryTable, identifier);
    }

    return this.directoryCatalog.dropDirectory(identifier);
  }

  /** Returns the inventory table identifier, or null if the inventory table does not exist. */
  private @Nullable TableIdentifier existingInventoryTable() {
    PolarisResolvedPathWrapper resolved =
        resolutionManifest.getPassthroughResolvedPath(
            ResolvedPathKey.ofTableLike(inventoryTable), PolarisEntitySubType.ICEBERG_TABLE);
    return resolved == null ? null : inventoryTable;
  }

  private static Directory toDirectory(
      DirectoryEntity entity, @Nullable TableIdentifier inventoryTable) {
    return Directory.builder()
        .setName(entity.getName())
        .setBaseLocation(entity.getBaseLocation())
        .setScannerConfig(fromJson(entity.getScannerConfig()))
        .setProperties(entity.getPropertiesAsMap())
        .setInventoryTable(inventoryTable)
        .build();
  }
}
