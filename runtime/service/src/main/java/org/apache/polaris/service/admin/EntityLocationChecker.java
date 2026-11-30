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

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.admin.model.EntityLocationCheckMode;
import org.apache.polaris.core.admin.model.EntityLocationFinding;
import org.apache.polaris.core.admin.model.EntityLocationFindingReason;
import org.apache.polaris.core.config.FeatureConfiguration;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.entity.CatalogEntity;
import org.apache.polaris.core.entity.PolarisBaseEntity;
import org.apache.polaris.core.entity.PolarisEntity;
import org.apache.polaris.core.entity.PolarisEntitySubType;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.entity.table.IcebergTableLikeEntity;
import org.apache.polaris.core.persistence.PolarisMetaStoreManager;
import org.apache.polaris.core.persistence.dao.entity.EntityResult;
import org.apache.polaris.core.persistence.pagination.Page;
import org.apache.polaris.core.persistence.pagination.PageToken;
import org.apache.polaris.core.storage.LocationRestrictions;
import org.apache.polaris.core.storage.PolarisStorageConfigurationInfo;
import org.jspecify.annotations.Nullable;

/**
 * Reports the tables and views of a catalog whose stored locations the server would reject under
 * the structured table location rules, one bounded page at a time.
 *
 * <p>The check is read-only. It validates the base location and write paths stored on each entity
 * with the same code the server runs when a table is loaded, committed, renamed or given vended
 * credentials. It does not read any metadata files, so the locations the server only finds in them,
 * such as those of manifest lists and statistics files, are not checked.
 *
 * <p>Nothing is kept between pages other than the position in the returned token, and every page
 * sees the catalog as it is when the page is computed. The report is therefore not a point-in-time
 * snapshot.
 */
class EntityLocationChecker {

  /**
   * One page of the check.
   *
   * @param findings the incompatible entities found on this page
   * @param checkedEntities the number of Iceberg tables and views checked on this page
   * @param nextPageToken the token for the next page, or null if the check is complete
   */
  record Result(List<EntityLocationFinding> findings, int checkedEntities, String nextPageToken) {}

  private final PolarisMetaStoreManager metaStoreManager;
  private final PolarisCallContext callContext;
  private final RealmConfig realmConfig;

  EntityLocationChecker(
      PolarisMetaStoreManager metaStoreManager,
      PolarisCallContext callContext,
      RealmConfig realmConfig) {
    this.metaStoreManager = metaStoreManager;
    this.callContext = callContext;
    this.realmConfig = realmConfig;
  }

  /** Whether the structured location rules apply to the catalog in the given mode. */
  boolean evaluatesAsStructured(CatalogEntity catalog, EntityLocationCheckMode mode) {
    return mode == EntityLocationCheckMode.STRUCTURED
        || !realmConfig.getConfig(FeatureConfiguration.ALLOW_UNSTRUCTURED_TABLE_LOCATION, catalog);
  }

  /**
   * Examines up to {@code pageSize} entities, continuing from {@code pageToken} if it is given.
   * Visiting a namespace counts as one entity, so a catalog with many empty namespaces still costs
   * a bounded amount of work per page.
   *
   * @throws IllegalArgumentException if the token cannot be used with this catalog and mode
   */
  Result check(
      CatalogEntity catalog,
      EntityLocationCheckMode mode,
      @Nullable String pageToken,
      int pageSize) {
    // The server decides on the structured rules from the catalog property, so evaluating a catalog
    // as structured is done by evaluating a copy of it that does not allow unstructured locations,
    // unless the catalog already does not allow them.
    CatalogEntity evaluated =
        !evaluatesAsStructured(catalog, EntityLocationCheckMode.EFFECTIVE)
                && mode == EntityLocationCheckMode.STRUCTURED
            ? new CatalogEntity.Builder(catalog)
                .addProperty(
                    FeatureConfiguration.ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "false")
                .build()
            : catalog;

    List<Position> stack = resume(evaluated, mode, pageToken);
    List<EntityLocationFinding> findings = new ArrayList<>();
    int checked = 0;
    int budget = pageSize;

    while (budget > 0 && !stack.isEmpty()) {
      Position top = stack.get(stack.size() - 1);
      switch (top.phase) {
        case DONE -> stack.remove(stack.size() - 1);
        case TABLES -> {
          Page<PolarisBaseEntity> page =
              metaStoreManager.listFullEntities(
                  callContext,
                  PolarisEntity.toCoreList(path(stack)),
                  PolarisEntityType.TABLE_LIKE,
                  PolarisEntitySubType.ANY_SUBTYPE,
                  PageToken.build(top.listing, budget, 0, () -> true));
          for (PolarisBaseEntity tableLike : page.items()) {
            budget--;
            IcebergTableLikeEntity entity = toIcebergTableLikeEntity(tableLike);
            if (entity != null) {
              checkEntity(stack, entity).ifPresent(findings::add);
              checked++;
            }
          }
          top.listing = page.encodedResponseToken();
          if (top.listing == null) {
            top.phase = EntityLocationCheckToken.Phase.CHILDREN;
          }
        }
        case CHILDREN -> {
          // One child per listing, so that the listing token marks the position right after the
          // child being entered and the token does not have to list the remaining siblings.
          Page<PolarisBaseEntity> page =
              metaStoreManager.listFullEntities(
                  callContext,
                  PolarisEntity.toCoreList(path(stack)),
                  PolarisEntityType.NAMESPACE,
                  PolarisEntitySubType.ANY_SUBTYPE,
                  PageToken.build(top.listing, 1, 0, () -> true));
          top.listing = page.encodedResponseToken();
          if (top.listing == null) {
            top.phase = EntityLocationCheckToken.Phase.DONE;
          }
          if (!page.items().isEmpty()) {
            stack.add(
                new Position(
                    PolarisEntity.of(page.items().get(0)),
                    EntityLocationCheckToken.Phase.TABLES,
                    null));
            budget--;
          }
        }
      }
    }

    // Leave the entities that have nothing left, so that a finished check carries no token.
    while (!stack.isEmpty()
        && stack.get(stack.size() - 1).phase == EntityLocationCheckToken.Phase.DONE) {
      stack.remove(stack.size() - 1);
    }
    String nextPageToken =
        stack.isEmpty()
            ? null
            : new EntityLocationCheckToken(
                    mode,
                    stack.stream()
                        .map(p ->
                            new EntityLocationCheckToken.Frame(
                                p.entity.getId(), p.phase, p.listing))
                        .toList())
                .encode();
    return new Result(findings, checked, nextPageToken);
  }

  /** The path from the catalog to the namespace being visited. */
  private static List<PolarisEntity> path(List<Position> stack) {
    return stack.stream().map(p -> p.entity).toList();
  }

  private List<Position> resume(
      CatalogEntity catalog, EntityLocationCheckMode mode, @Nullable String pageToken) {
    List<Position> stack = new ArrayList<>();
    if (pageToken == null || pageToken.isEmpty()) {
      stack.add(new Position(catalog, EntityLocationCheckToken.Phase.CHILDREN, null));
      return stack;
    }
    EntityLocationCheckToken token = EntityLocationCheckToken.decode(pageToken);
    if (token.mode() != mode) {
      throw new IllegalArgumentException(
          "The page token was issued for mode " + token.mode() + ", not " + mode);
    }
    for (EntityLocationCheckToken.Frame frame : token.frames()) {
      if (stack.isEmpty()) {
        if (frame.entityId() != catalog.getId()) {
          throw new IllegalArgumentException("Invalid page token");
        }
        stack.add(new Position(catalog, frame.phase(), frame.listing()));
        continue;
      }
      EntityResult result =
          metaStoreManager.loadEntity(
              callContext, catalog.getId(), frame.entityId(), PolarisEntityType.NAMESPACE);
      PolarisBaseEntity namespace = result.getEntity();
      if (namespace == null) {
        // The namespace was dropped since the previous page. The listing of its parent has already
        // moved past it, so the walk carries on from the parent.
        break;
      }
      if (namespace.getParentId() != stack.get(stack.size() - 1).entity.getId()) {
        throw new IllegalArgumentException("Invalid page token");
      }
      stack.add(new Position(PolarisEntity.of(namespace), frame.phase(), frame.listing()));
    }
    return stack;
  }

  private Optional<EntityLocationFinding> checkEntity(
      List<Position> stack, IcebergTableLikeEntity entity) {
    List<PolarisEntity> entityPath = new ArrayList<>(path(stack));
    entityPath.add(entity);
    List<String> levels = stack.stream().skip(1).map(p -> p.entity.getName()).toList();
    String namespaceLocation = PolarisStorageConfigurationInfo.getParentLocation(entityPath, true);
    EntityLocationFinding.Builder finding =
        EntityLocationFinding.builder()
            .setNamespace(levels)
            .setName(entity.getName())
            .setType(findingType(entity.getSubType()))
            .setNamespaceLocation(namespaceLocation);

    Set<String> locations = locationsOf(entity);
    if (locations.isEmpty()) {
      return Optional.of(
          finding
              .setLocations(List.of())
              .setReason(EntityLocationFindingReason.UNKNOWN_LOCATION)
              .build());
    }
    finding.setLocations(List.copyOf(locations));

    Optional<LocationRestrictions> restrictions =
        PolarisStorageConfigurationInfo.forEntityPath(realmConfig, entityPath);
    if (restrictions.isEmpty()) {
      // No storage configuration applies, so the server has no location rules to apply either.
      return Optional.empty();
    }
    TableIdentifier identifier =
        TableIdentifier.of(Namespace.of(levels.toArray(String[]::new)), entity.getName());

    // The server only reports that some rule failed, so telling the reasons apart takes separate
    // validations: the allowed locations of the catalog alone, then everything the server applies,
    // then, on failure, the namespace location alone.
    PolarisStorageConfigurationInfo storageConfig =
        PolarisStorageConfigurationInfo.findStorageConfigFromHierarchy(entityPath).orElseThrow();
    if (!isValid(new LocationRestrictions(storageConfig), identifier, locations)) {
      return Optional.of(
          finding.setReason(EntityLocationFindingReason.OUTSIDE_ALLOWED_LOCATIONS).build());
    }
    if (isValid(restrictions.get(), identifier, locations)) {
      return Optional.empty();
    }
    boolean insideNamespace =
        namespaceLocation == null
            || isValid(
                new LocationRestrictions(storageConfig, namespaceLocation), identifier, locations);
    return Optional.of(
        finding
            .setReason(
                insideNamespace
                    ? EntityLocationFindingReason.OUTSIDE_TABLE_LOCATION
                    : EntityLocationFindingReason.OUTSIDE_NAMESPACE_LOCATION)
            .build());
  }

  private boolean isValid(
      LocationRestrictions restrictions, TableIdentifier identifier, Set<String> locations) {
    try {
      restrictions.validate(realmConfig, identifier, locations);
      return true;
    } catch (ForbiddenException e) {
      return false;
    }
  }

  /** The locations stored on the entity: its base location and any user-specified write paths. */
  private static Set<String> locationsOf(IcebergTableLikeEntity entity) {
    Set<String> locations = new LinkedHashSet<>();
    String baseLocation = entity.getBaseLocation();
    if (baseLocation != null) {
      locations.add(baseLocation);
    }
    for (String key :
        List.of(
            IcebergTableLikeEntity.USER_SPECIFIED_WRITE_DATA_LOCATION_KEY,
            IcebergTableLikeEntity.USER_SPECIFIED_WRITE_METADATA_LOCATION_KEY)) {
      String location = entity.getInternalPropertiesAsMap().get(key);
      if (location != null) {
        locations.add(location);
      }
    }
    return locations;
  }

  /**
   * The entity as an Iceberg table or view, or null for other table-like entities. Generic tables
   * are skipped: the server checks their location only when they are created, so changing the
   * setting cannot make an existing one fail.
   */
  private static @Nullable IcebergTableLikeEntity toIcebergTableLikeEntity(
      PolarisBaseEntity entity) {
    return switch (entity.getSubType()) {
      case ICEBERG_TABLE, ICEBERG_VIEW -> new IcebergTableLikeEntity(entity);
      default -> null;
    };
  }

  private static EntityLocationFinding.TypeEnum findingType(PolarisEntitySubType subType) {
    return subType == PolarisEntitySubType.ICEBERG_VIEW
        ? EntityLocationFinding.TypeEnum.ICEBERG_VIEW
        : EntityLocationFinding.TypeEnum.ICEBERG_TABLE;
  }

  /** A step of the walk: an entity on the path to the current namespace, and what is left of it. */
  private static final class Position {
    private final PolarisEntity entity;
    private EntityLocationCheckToken.Phase phase;
    private @Nullable String listing;

    private Position(
        PolarisEntity entity, EntityLocationCheckToken.Phase phase, @Nullable String listing) {
      this.entity = entity;
      this.phase = phase;
      this.listing = listing;
    }
  }
}
