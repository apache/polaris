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

import java.util.List;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.entity.EntityNameLookupRecord;
import org.apache.polaris.core.entity.EventEntity;
import org.apache.polaris.core.entity.LocationBasedEntity;
import org.apache.polaris.core.entity.PolarisBaseEntity;
import org.apache.polaris.core.entity.PolarisChangeTrackingVersions;
import org.apache.polaris.core.entity.PolarisEntity;
import org.apache.polaris.core.entity.PolarisEntityCore;
import org.apache.polaris.core.entity.PolarisEntityId;
import org.apache.polaris.core.entity.PolarisEntitySubType;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.entity.PolarisGrantRecord;
import org.apache.polaris.core.persistence.pagination.Page;
import org.apache.polaris.core.persistence.pagination.PageToken;
import org.apache.polaris.core.policy.PolicyMappingPersistence;
import org.apache.polaris.core.storage.StorageLocation;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

/**
 * Interface to the Polaris persistence backend, with which to persist and retrieve all the data
 * defining the internal data model for Polaris, and which defines the basis for the RBAC model
 * provided by Polaris.
 *
 * <p>Each method in this interface must be atomic, meaning that write operations must either fully
 * succeed with all changes applied, or fail entirely without partial updates. Read operations must
 * provide a consistent view of the data as it existed at the start of the operation.
 *
 * <p>Note that APIs to the actual persistence store are very basic, often point read or write to
 * the underlying data store. The goal is to make it really easy to back this using databases like
 * Postgres or simpler KV store.
 *
 * <p>Metrics-related persistence is intentionally decoupled from this SPI and lives in the {@code
 * polaris-extensions-metrics-reports-jdbc} extension module, which provides its own {@code
 * MetricsPersistence} implementation independently of {@link BasePersistence}.
 */
public interface BasePersistence extends PolicyMappingPersistence {
  /**
   * The returned id must be fully unique within a realm and never reused once generated, whether or
   * not anything ends up committing an entity with the generated id.
   *
   * @param callCtx call context
   * @return new unique entity identifier
   */
  long generateNewId(@NonNull PolarisCallContext callCtx);

  /**
   * Write this entity to the persistence backend. If successful, the write must be durable and
   * visible to any other reader.
   *
   * <p>TODO: Either standardize the expected system of exceptions to throw for various concurrency
   * errors (entity not found when originalEntity != null, entity changed from originalEntity, etc)
   * or push down the return status enums from PolarisMetaStoreManager into this layer and document
   * accordingly.
   *
   * <p>TODO: Change originalEntity to be just the set of members that participate in conditions,
   * similar to PolarisEntityCore, and make the callsites in BasePolarisCatalog actually plumb
   * through correctly, in particular for values the PolarisMetaStoreManagerImpl doesn't have access
   * to such as the original name and parentId in renames.
   *
   * @param callCtx call context
   * @param entity entity to persist
   * @param nameOrParentChanged if true, also write it to by-name lookups if applicable
   * @param originalEntity original state of the entity to use for compare-and-swap purposes, or
   *     null if this is expected to be a brand-new entity
   */
  void writeEntity(
      @NonNull PolarisCallContext callCtx,
      @NonNull PolarisBaseEntity entity,
      boolean nameOrParentChanged,
      @Nullable PolarisBaseEntity originalEntity);

  /**
   * write a batch of entities to the persistence backend conditional on *every* member of
   * originalEntities matching the existing persistent state. After this commit, *every* member of
   * entities must be committed durably.
   *
   * <p>Important: For now, the following constraints apply:
   *
   * <ul>
   *   <li>Either all entities are CREATE xor all entities are UPDATE; no mixing and matching of
   *       CREATE and UPDATE in a single batch here
   *   <li>Either all entities are catalog-scoped child entities (Namespace/Table/View) or all
   *       entities are root-scoped entities (Catalogs/Principals/PrincipalRoles/Tasks). TODO:
   *       Document whether CatalogRole is considered catalog-scoped, root-scoped, or "other" for
   *       these purposes.
   * </ul>
   *
   * <p>TODO: Push down the multi-entity commit from PolarisMetaStoreManagerImpl to use this instead
   * of running single writeEntity actions within a transaction.
   *
   * <p>TODO: Change originalEntity to be just the set of members that participate in conditions,
   * similar to PolarisEntityCore, and make the callsites in BasePolarisCatalog actually plumb
   * through correctly, in particular for values the PolarisMetaStoreManagerImpl doesn't have access
   * to such as the original name and parentId in renames.
   *
   * @param callCtx call context
   * @param entities entities to persist
   * @param originalEntities original states of the entity to use for compare-and-swap purposes, or
   *     null if this is expected to be a brand-new entity; must contain exactly as many elements as
   *     {@code entities} where each item corresponds to the element of {@code entities} in the same
   *     index as this list. If non-null, we expect all elements of originalEntities to be non-null;
   *     there is no mix-and-match "create" and "update" in a single batch.
   */
  void writeEntities(
      @NonNull PolarisCallContext callCtx,
      @NonNull List<PolarisBaseEntity> entities,
      @Nullable List<PolarisBaseEntity> originalEntities);

  /**
   * Write the specified grantRecord. If there is a conflict (existing record with the same PK),
   * this is a no-op, because currently all fields of the grantRecord are part of the PK. If
   * additional non-PK attributes are added this might change.
   *
   * @param callCtx call context
   * @param grantRec entity record to write; no update occurs if identical to an already-persisted
   *     grantRecord
   */
  void writeToGrantRecords(
      @NonNull PolarisCallContext callCtx, @NonNull PolarisGrantRecord grantRec);

  /**
   * Write the specified grantRecord, and update the specified entities, typically to increment the
   * grant records version of the grantee and the securable.
   *
   * <p>Implementations should apply all changes atomically: if any entity update fails, none of the
   * changes, including the grant record, should be persisted. If the grant record already exists,
   * implementations may skip the entity updates.
   *
   * <p>The default implementation is not atomic: it writes the grant record, then updates each
   * entity separately.
   *
   * @param callCtx call context
   * @param grantRec entity record to write; no update occurs if identical to an already-persisted
   *     grantRecord
   * @param entities entities to update, with distinct ids
   * @param originalEntities original states of the entities to use for compare-and-swap purposes;
   *     must contain exactly as many elements as {@code entities}, where each item corresponds to
   *     the element of {@code entities} at the same index
   * @throws RetryOnConcurrencyException if an entity was concurrently modified
   */
  default void writeToGrantRecords(
      @NonNull PolarisCallContext callCtx,
      @NonNull PolarisGrantRecord grantRec,
      @NonNull List<PolarisBaseEntity> entities,
      @NonNull List<PolarisBaseEntity> originalEntities) {
    writeToGrantRecords(callCtx, grantRec);
    for (int i = 0; i < entities.size(); i++) {
      writeEntity(callCtx, entities.get(i), false, originalEntities.get(i));
    }
  }

  /**
   * Write all events to the events table. This is an append-only operation.
   *
   * @param events events to persist
   */
  void writeEvents(@NonNull List<EventEntity> events);

  /**
   * Delete this entity from the meta store.
   *
   * @param callCtx call context
   * @param entity entity to delete
   */
  void deleteEntity(@NonNull PolarisCallContext callCtx, @NonNull PolarisBaseEntity entity);

  /**
   * Delete the specified grantRecord.
   *
   * @param callCtx call context
   * @param grantRec entity record to delete.
   */
  void deleteFromGrantRecords(
      @NonNull PolarisCallContext callCtx, @NonNull PolarisGrantRecord grantRec);

  /**
   * Delete the specified grantRecord, and update the specified entities, typically to increment the
   * grant records version of the grantee and the securable.
   *
   * <p>Implementations should apply all changes atomically: if any entity update fails its
   * compare-and-swap check, none of the changes, including the grant record deletion, should be
   * persisted. The default implementation is not atomic: it deletes the grant record, then updates
   * each entity separately.
   *
   * @param callCtx call context
   * @param grantRec entity record to delete
   * @param entities entities to update, with distinct ids
   * @param originalEntities original states of the entities to use for compare-and-swap purposes;
   *     must contain exactly as many elements as {@code entities}, where each item corresponds to
   *     the element of {@code entities} at the same index
   * @throws RetryOnConcurrencyException if an entity was concurrently modified
   */
  default void deleteFromGrantRecords(
      @NonNull PolarisCallContext callCtx,
      @NonNull PolarisGrantRecord grantRec,
      @NonNull List<PolarisBaseEntity> entities,
      @NonNull List<PolarisBaseEntity> originalEntities) {
    deleteFromGrantRecords(callCtx, grantRec);
    for (int i = 0; i < entities.size(); i++) {
      writeEntity(callCtx, entities.get(i), false, originalEntities.get(i));
    }
  }

  /**
   * Delete the all grant records in the grant_records table for the specified entity. This method
   * will delete all grant records on that securable entity and also all grants to that grantee
   * entity assuming that the entity is a grantee (catalog role, principal role or principal).
   *
   * @param callCtx call context
   * @param entity entity whose grant records to and from should be deleted
   * @param grantsOnGrantee all grants to that grantee entity. Empty list if that entity is not a
   *     grantee
   * @param grantsOnSecurable all grants on that securable entity
   */
  void deleteAllEntityGrantRecords(
      @NonNull PolarisCallContext callCtx,
      @NonNull PolarisEntityCore entity,
      @NonNull List<PolarisGrantRecord> grantsOnGrantee,
      @NonNull List<PolarisGrantRecord> grantsOnSecurable);

  /**
   * Delete Polaris entity and grant record metadata from all tables within the realm defined by the
   * contents of the {@code callCtx}
   *
   * @param callCtx call context
   */
  void deleteAll(@NonNull PolarisCallContext callCtx);

  /**
   * Lookup an entity given its catalog id (which can be {@link
   * org.apache.polaris.core.entity.PolarisEntityConstants#NULL_ID} for top-level entities), its
   * entityId and type code (from {@link PolarisEntityType#getCode()}.
   *
   * <p>The type code parameter is redundant but can be used to optimize implementations in some
   * cases. All callers are required to provide a valid value for the type code parameter. If the
   * given type code does not match the type code of the previously created entity with the
   * specified {@code entityId}, implementations may still return the entity or may behave as if the
   * entity were not found.
   *
   * @param callCtx call context
   * @param catalogId catalog id or NULL_ID
   * @param entityId entity id
   * @param typeCode the PolarisEntityType code of the entity to lookup
   * @return null if the entity was not found, else the retrieved entity.
   */
  @Nullable PolarisBaseEntity lookupEntity(
      @NonNull PolarisCallContext callCtx, long catalogId, long entityId, int typeCode);

  /**
   * Lookup an entity given its catalogId, parentId, typeCode, and name.
   *
   * @param callCtx call context
   * @param catalogId catalog id or {@link
   *     org.apache.polaris.core.entity.PolarisEntityConstants#NULL_ID} for top-level entities like
   *     CATALOG, PRINCIPAL and PRINCIPAL_ROLE. Note that by convention, a catalog itself has
   *     NULL_ID for its catalogId since the catalog is not "nested" under itself or any other
   *     catalog.
   * @param parentId id of the parent
   * @param typeCode the PolarisEntityType code of the entity to lookup
   * @param name the name of the entity
   * @return null if the specified entity does not exist
   */
  @Nullable PolarisBaseEntity lookupEntityByName(
      @NonNull PolarisCallContext callCtx,
      long catalogId,
      long parentId,
      int typeCode,
      @NonNull String name);

  /**
   * Looks up just the entity's subType and id given it catalogId, parentId, typeCode, and name.
   *
   * @param callCtx call context
   * @param catalogId catalog id or NULL_ID
   * @param parentId id of the parent
   * @param typeCode the PolarisEntityType code of the entity to lookup
   * @param name the name of the entity
   * @return null if the specified entity does not exist
   */
  @Nullable
  default EntityNameLookupRecord lookupEntityIdAndSubTypeByName(
      @NonNull PolarisCallContext callCtx,
      long catalogId,
      long parentId,
      int typeCode,
      @NonNull String name) {
    PolarisBaseEntity baseEntity = lookupEntityByName(callCtx, catalogId, parentId, typeCode, name);
    if (baseEntity == null) {
      return null;
    }
    return new EntityNameLookupRecord(baseEntity);
  }

  /**
   * Lookup a set of entities given their catalog id/entity id unique identifier
   *
   * @param callCtx call context
   * @param entityIds list of entity ids
   * @return list of polaris base entities, parallel to the input list of ids. An entity in the list
   *     will be null if the corresponding entity could not be found.
   */
  @NonNull List<PolarisBaseEntity> lookupEntities(
      @NonNull PolarisCallContext callCtx, List<PolarisEntityId> entityIds);

  /**
   * Get change tracking versions for all specified entity ids.
   *
   * @param callCtx call context
   * @param entityIds list of entity id
   * @return list parallel to the input list of entity versions. If an entity cannot be found, the
   *     corresponding element in the list will be null
   */
  @NonNull List<PolarisChangeTrackingVersions> lookupEntityVersions(
      @NonNull PolarisCallContext callCtx, List<PolarisEntityId> entityIds);

  /**
   * List lightweight information of entities matching the given criteria with pagination. If all
   * properties of the entity are required,use {@link #listFullEntities} instead.
   *
   * @param callCtx call context
   * @param catalogId catalog id for that entity, NULL_ID if the entity is top-level
   * @param parentId id of the parent, can be the special 0 value representing the root entity
   * @param entityType type of entities to list
   * @param entitySubType subType of entities to list (or ANY_SUBTYPE)
   * @param pageToken the token to start listing after
   * @return the paged list of matching entities
   */
  @NonNull Page<EntityNameLookupRecord> listEntities(
      @NonNull PolarisCallContext callCtx,
      long catalogId,
      long parentId,
      @NonNull PolarisEntityType entityType,
      @NonNull PolarisEntitySubType entitySubType,
      @NonNull PageToken pageToken);

  /**
   * Load full entities matching the given criteria with pagination and transformation. If only the
   * entity name/id/type is required, use {@link #listEntities} instead.
   *
   * @param callCtx call context
   * @param catalogId catalog id for that entity, NULL_ID if the entity is top-level
   * @param parentId id of the parent, can be the special 0 value representing the root entity
   * @param entityType type of entities to list
   * @param entitySubType subType of entities to list (or ANY_SUBTYPE)
   * @param entityFilter the filter to be applied to each entity. Only entities where the predicate
   *     returns true are returned in the list
   * @param transformer the transformation function applied to the {@link PolarisBaseEntity} before
   *     returning
   * @return the paged list of matching entities after transformation
   */
  @NonNull <T> Page<T> listFullEntities(
      @NonNull PolarisCallContext callCtx,
      long catalogId,
      long parentId,
      @NonNull PolarisEntityType entityType,
      @NonNull PolarisEntitySubType entitySubType,
      @NonNull Predicate<PolarisBaseEntity> entityFilter,
      @NonNull Function<PolarisBaseEntity, T> transformer,
      PageToken pageToken);

  /**
   * @see PolarisMetaStoreManager#visitCatalogEntities
   */
  default boolean visitCatalogEntities(
      @NonNull PolarisCallContext callCtx,
      long catalogId,
      @NonNull PolarisEntityType entityType,
      @NonNull PolarisEntitySubType entitySubType,
      @NonNull Consumer<PolarisBaseEntity> visitor) {
    return false;
  }

  /**
   * Lookup the current entityGrantRecordsVersion for the specified entity. That version is changed
   * every time a grant record is added or removed on a base securable or added to a grantee.
   *
   * @param callCtx call context
   * @param catalogId catalog id or NULL_ID
   * @param entityId unique entity id
   * @return current grant records version for that entity.
   */
  int lookupEntityGrantRecordsVersion(
      @NonNull PolarisCallContext callCtx, long catalogId, long entityId);

  /**
   * Lookup the specified grant record. Return NULL if not found
   *
   * @param callCtx call context
   * @param securableCatalogId catalog id of the securable entity, NULL_ID if the entity is
   *     top-level
   * @param securableId id of the securable entity
   * @param granteeCatalogId catalog id of the grantee entity, NULL_ID if the entity is top-level
   * @param granteeId id of the grantee entity
   * @param privilegeCode code for the privilege we are looking up
   * @return the grant record if found, NULL if not found
   */
  @Nullable PolarisGrantRecord lookupGrantRecord(
      @NonNull PolarisCallContext callCtx,
      long securableCatalogId,
      long securableId,
      long granteeCatalogId,
      long granteeId,
      int privilegeCode);

  /**
   * Get all grant records on the specified securable entity.
   *
   * @param callCtx call context
   * @param securableCatalogId catalog id of the securable entity, NULL_ID if the entity is
   *     top-level
   * @param securableId id of the securable entity
   * @return the list of grant records for the specified securable
   */
  @NonNull List<PolarisGrantRecord> loadAllGrantRecordsOnSecurable(
      @NonNull PolarisCallContext callCtx, long securableCatalogId, long securableId);

  /**
   * Get all grant records granted to the specified grantee entity.
   *
   * @param callCtx call context
   * @param granteeCatalogId catalog id of the grantee entity, NULL_ID if the entity is top-level
   * @param granteeId id of the grantee entity
   * @return the list of grant records for the specified grantee
   */
  @NonNull List<PolarisGrantRecord> loadAllGrantRecordsOnGrantee(
      @NonNull PolarisCallContext callCtx, long granteeCatalogId, long granteeId);

  /**
   * Check if the specified parent entity has children.
   *
   * <p>TODO: Figure out if this is needed vs listEntities with limit.
   *
   * @param callContext the polaris call context
   * @param optionalEntityType if not null, only check for the specified type, else check for all
   *     types of children entities
   * @param catalogId id of the catalog
   * @param parentId id of the parent
   * @return true if the parent entity has children
   */
  boolean hasChildren(
      @NonNull PolarisCallContext callContext,
      @Nullable PolarisEntityType optionalEntityType,
      long catalogId,
      long parentId);

  /**
   * Check whether the base location of the specified IcebergTableLikeEntity / NamespaceEntity
   * overlaps the base location of another entity in the same catalog.
   *
   * <p>Despite the name, implementations do not limit the search to siblings under the same parent.
   * They consider every table, view, and namespace in the catalog whose base location contains,
   * equals, or is contained by the entity's base location. This is the check behind {@code
   * OPTIMIZED_SIBLING_CHECK}; when unstructured table locations are allowed or the catalog is
   * external, it is supplemented by list-based validation of entities directly under the same
   * parent, including Iceberg tables' write paths.
   *
   * <p>The ancestors given by {@code parentPathIds} are excluded: a parent namespace whose location
   * strictly contains the entity's location is not reported, since default locations nest under the
   * parent's location. An ancestor whose location equals the entity's location is still reported.
   *
   * <p>The entity itself, identified by its id, is never reported. Implementations should avoid
   * checking the entity against itself when it is already persisted, e.g. on a location update or a
   * rename, so that it does not conflict with its own persisted location.
   *
   * @param callContext the polaris call context
   * @param entity the entity whose base location to check
   * @param parentPathIds IDs of the entity's catalog and parent namespaces. A parent whose location
   *     strictly contains the entity's location is not a conflict. An exact location match is still
   *     a conflict.
   * @param searchRoot root location to search for overlapping entities, or null to search the whole
   *     catalog. Only entities located at or below this path are checked.
   * @return {@link LocationOverlapResult.Overlap} with the base location of a conflicting entity,
   *     {@link LocationOverlapResult.NoOverlap} if there is no conflict, and {@link
   *     LocationOverlapResult.Unsupported} if the metastore doesn't support this operation
   */
  default <T extends PolarisEntity & LocationBasedEntity>
      LocationOverlapResult hasOverlappingSiblings(
          @NonNull PolarisCallContext callContext,
          T entity,
          @NonNull Set<Long> parentPathIds,
          @Nullable StorageLocation searchRoot) {
    return new LocationOverlapResult.Unsupported();
  }

  /**
   * Performs operations necessary to isolate the state of {@code this} {@link BasePersistence}
   * instance from the state of the returned instance as far as multithreaded usage is concerned. If
   * the implementation has state that is not supposed to be accessed or modified by multiple
   * threads, it may return a copy from this method. If the implementation is thread-safe, it may
   * return {@code this}.
   */
  default BasePersistence detach() {
    return this;
  }
}
