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
package org.apache.polaris.core.persistence;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.config.FeatureConfiguration;
import org.apache.polaris.core.entity.CatalogEntity;
import org.apache.polaris.core.entity.PolarisBaseEntity;
import org.apache.polaris.core.entity.PolarisEntity;
import org.apache.polaris.core.entity.PolarisEntityCore;
import org.apache.polaris.core.entity.PolarisEntitySubType;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.entity.PolarisTaskConstants;
import org.apache.polaris.core.entity.table.IcebergTableLikeEntity;
import org.apache.polaris.core.persistence.dao.entity.DropEntityResult;
import org.apache.polaris.core.persistence.pagination.Page;
import org.apache.polaris.core.persistence.pagination.PageToken;
import org.apache.polaris.core.storage.StorageUtil;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Permanently deletes Iceberg tables whose soft-delete hold has expired. Catalog-state only unless
 * {@link FeatureConfiguration#TABLE_SOFT_DELETE_PURGE_DATA_ON_PERMANENT_DELETE} is set on the
 * catalog, in which case a cleanup task is enqueued using the locations recorded on the entity
 * ({@link StorageUtil#getLocationsUsedByTable(String, Map)}).
 */
public final class SoftDeletedTableExpiration {
  private static final Logger LOGGER = LoggerFactory.getLogger(SoftDeletedTableExpiration.class);

  private static final int LIST_PAGE_SIZE = 200;

  public SoftDeletedTableExpiration() {}

  public record Summary(int expired, int skipped, int failed) {
    public static Summary empty() {
      return new Summary(0, 0, 0);
    }

    public Summary plus(Summary other) {
      return new Summary(
          expired + other.expired(), skipped + other.skipped(), failed + other.failed());
    }
  }

  /**
   * List INTERNAL catalogs in {@code callCtx}'s realm. EXTERNAL catalogs are omitted; soft-delete
   * expiry only applies to INTERNAL catalogs.
   */
  public @NonNull List<CatalogEntity> listInternalCatalogs(
      @NonNull PolarisMetaStoreManager metaStoreManager, @NonNull PolarisCallContext callCtx) {
    List<CatalogEntity> catalogs = new ArrayList<>();
    forEachFullEntityPage(
        metaStoreManager,
        callCtx,
        null,
        PolarisEntityType.CATALOG,
        PolarisEntitySubType.NULL_SUBTYPE,
        catalog -> {
          CatalogEntity catalogEntity = CatalogEntity.of(catalog);
          if (catalogEntity != null && !catalogEntity.isExternal()) {
            catalogs.add(catalogEntity);
          }
        });
    return catalogs;
  }

  /**
   * Permanently delete soft-deleted Iceberg tables in {@code catalogEntity} whose {@code
   * toPurgeTimestamp} is at or before {@code asOf}.
   */
  public @NonNull Summary expireCatalog(
      @NonNull PolarisMetaStoreManager metaStoreManager,
      @NonNull PolarisCallContext callCtx,
      @NonNull CatalogEntity catalogEntity,
      @NonNull Instant asOf) {
    return expireInNamespace(
        metaStoreManager,
        callCtx,
        catalogEntity,
        List.of(PolarisEntity.of(catalogEntity)),
        asOf.toEpochMilli());
  }

  private @NonNull Summary expireInNamespace(
      @NonNull PolarisMetaStoreManager metaStoreManager,
      @NonNull PolarisCallContext callCtx,
      @NonNull CatalogEntity catalogEntity,
      @NonNull List<PolarisEntity> catalogPath,
      long asOfMillis) {
    Summary summary = Summary.empty();
    boolean purgeOnExpire =
        callCtx
            .getRealmConfig()
            .getConfig(
                FeatureConfiguration.TABLE_SOFT_DELETE_PURGE_DATA_ON_PERMANENT_DELETE,
                catalogEntity);

    List<PolarisBaseEntity> tables = new ArrayList<>();
    forEachFullEntityPage(
        metaStoreManager,
        callCtx,
        PolarisEntity.toCoreList(catalogPath),
        PolarisEntityType.TABLE_LIKE,
        PolarisEntitySubType.ICEBERG_TABLE,
        tables::add);
    for (PolarisBaseEntity entity : tables) {
      summary =
          summary.plus(
              expireOne(
                  metaStoreManager,
                  callCtx,
                  catalogEntity,
                  catalogPath,
                  entity,
                  asOfMillis,
                  purgeOnExpire));
    }

    List<PolarisBaseEntity> namespaces = new ArrayList<>();
    forEachFullEntityPage(
        metaStoreManager,
        callCtx,
        PolarisEntity.toCoreList(catalogPath),
        PolarisEntityType.NAMESPACE,
        PolarisEntitySubType.NULL_SUBTYPE,
        namespaces::add);
    for (PolarisBaseEntity namespace : namespaces) {
      List<PolarisEntity> childPath = new ArrayList<>(catalogPath);
      childPath.add(PolarisEntity.of(namespace));
      summary =
          summary.plus(
              expireInNamespace(metaStoreManager, callCtx, catalogEntity, childPath, asOfMillis));
    }
    return summary;
  }

  private static void forEachFullEntityPage(
      @NonNull PolarisMetaStoreManager metaStoreManager,
      @NonNull PolarisCallContext callCtx,
      @Nullable List<PolarisEntityCore> catalogPath,
      @NonNull PolarisEntityType entityType,
      @NonNull PolarisEntitySubType entitySubType,
      @NonNull Consumer<PolarisBaseEntity> consumer) {
    PageToken pageToken = PageToken.fromLimit(LIST_PAGE_SIZE);
    while (true) {
      Page<PolarisBaseEntity> page =
          metaStoreManager.listFullEntities(
              callCtx, catalogPath, entityType, entitySubType, pageToken);
      page.items().forEach(consumer);
      String encoded = page.encodedResponseToken();
      if (encoded == null) {
        return;
      }
      pageToken = PageToken.build(encoded, LIST_PAGE_SIZE, -1, () -> true);
    }
  }

  private @NonNull Summary expireOne(
      @NonNull PolarisMetaStoreManager metaStoreManager,
      @NonNull PolarisCallContext callCtx,
      @NonNull CatalogEntity catalogEntity,
      @NonNull List<PolarisEntity> catalogPath,
      @NonNull PolarisBaseEntity entity,
      long asOfMillis,
      boolean purgeOnExpire) {
    if (!entity.isDropped()
        || entity.getToPurgeTimestamp() <= 0
        || asOfMillis < entity.getToPurgeTimestamp()) {
      return Summary.empty();
    }

    Map<String, String> cleanupProperties = Map.of();
    if (purgeOnExpire) {
      IcebergTableLikeEntity icebergTableLikeEntity = IcebergTableLikeEntity.of(entity);
      String baseLocation =
          icebergTableLikeEntity == null ? null : icebergTableLikeEntity.getBaseLocation();
      Map<String, String> internalProperties =
          icebergTableLikeEntity == null
              ? Map.of()
              : icebergTableLikeEntity.getInternalPropertiesAsMap();
      Set<String> storageLocations =
          StorageUtil.getLocationsUsedByTable(baseLocation, internalProperties);
      Map<String, String> clone = new HashMap<>(catalogEntity.getInternalPropertiesAsMap());
      clone.put(
          PolarisTaskConstants.STORAGE_LOCATIONS,
          PolarisObjectMapperUtil.serialize(storageLocations));
      cleanupProperties = clone;
    }

    DropEntityResult result =
        metaStoreManager.dropEntityIfExists(
            callCtx,
            PolarisEntity.toCoreList(catalogPath),
            entity,
            cleanupProperties,
            purgeOnExpire);
    if (result.isSuccess()) {
      if (result.getCleanupTaskId() != null) {
        LOGGER.info(
            "Scheduled cleanup task {} for expired soft-deleted table {} in catalog {}",
            result.getCleanupTaskId(),
            entity.getName(),
            catalogEntity.getName());
      }
      return new Summary(1, 0, 0);
    }
    LOGGER.warn(
        "Failed to expire soft-deleted table {} in catalog {}: {} {}",
        entity.getName(),
        catalogEntity.getName(),
        result.getReturnStatus(),
        result.getExtraInformation());
    return new Summary(0, 0, 1);
  }
}
