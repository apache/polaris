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
package org.apache.polaris.persistence.atomic.dynamodb;

import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.A_CATALOG_ID;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.A_ENTITY_VERSION;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.A_GRANT_RECORDS_VERSION;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.A_ID;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.A_MAIN_SECRET_HASH;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.A_NAME;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.A_PARENT_ID;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.A_PRINCIPAL_ID;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.A_REALM_ID;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.PK;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.SK;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.SK_ENTITY;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.SK_GRANT_ON_PREFIX;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.SK_GRANT_TO_PREFIX;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.SK_NAME;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.SK_SECRETS;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.childPk;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.childSk;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.entityPk;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.grantOnSk;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.grantToSk;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.secretsPk;
import static org.apache.polaris.persistence.atomic.dynamodb.DynamoDbLayout.sentinelPk;
import static org.apache.polaris.persistence.atomic.dynamodb.TransactionFailures.conditionFailedAt;
import static org.apache.polaris.persistence.atomic.dynamodb.TransactionFailures.onlyConflicts;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.PriorityQueue;
import java.util.Set;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.entity.EntityNameLookupRecord;
import org.apache.polaris.core.entity.EventEntity;
import org.apache.polaris.core.entity.PolarisBaseEntity;
import org.apache.polaris.core.entity.PolarisChangeTrackingVersions;
import org.apache.polaris.core.entity.PolarisEntityCore;
import org.apache.polaris.core.entity.PolarisEntityId;
import org.apache.polaris.core.entity.PolarisEntitySubType;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.entity.PolarisGrantRecord;
import org.apache.polaris.core.entity.PolarisPrincipalSecrets;
import org.apache.polaris.core.exceptions.AlreadyExistsException;
import org.apache.polaris.core.persistence.BasePersistence;
import org.apache.polaris.core.persistence.EntityAlreadyExistsException;
import org.apache.polaris.core.persistence.IntegrationPersistence;
import org.apache.polaris.core.persistence.PrincipalSecretsGenerator;
import org.apache.polaris.core.persistence.RetryOnConcurrencyException;
import org.apache.polaris.core.persistence.pagination.EntityIdToken;
import org.apache.polaris.core.persistence.pagination.Page;
import org.apache.polaris.core.persistence.pagination.PageToken;
import org.apache.polaris.core.storage.PolarisStorageConfigurationInfo;
import org.apache.polaris.core.storage.PolarisStorageIntegration;
import org.apache.polaris.persistence.atomic.dynamodb.models.ChildItem;
import org.apache.polaris.persistence.atomic.dynamodb.models.EntityItem;
import org.apache.polaris.persistence.atomic.dynamodb.models.GrantItem;
import org.apache.polaris.persistence.atomic.dynamodb.models.NameSentinelItem;
import org.apache.polaris.persistence.atomic.dynamodb.models.PrincipalSecretsItem;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemResponse;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.Delete;
import software.amazon.awssdk.services.dynamodb.model.DeleteRequest;
import software.amazon.awssdk.services.dynamodb.model.Get;
import software.amazon.awssdk.services.dynamodb.model.ItemResponse;
import software.amazon.awssdk.services.dynamodb.model.Put;
import software.amazon.awssdk.services.dynamodb.model.QueryRequest;
import software.amazon.awssdk.services.dynamodb.model.ScanRequest;
import software.amazon.awssdk.services.dynamodb.model.TransactGetItem;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItem;
import software.amazon.awssdk.services.dynamodb.model.TransactionCanceledException;
import software.amazon.awssdk.services.dynamodb.model.TransactionConflictException;
import software.amazon.awssdk.services.dynamodb.model.WriteRequest;

/**
 * DynamoDB implementation of {@link BasePersistence}, meant to run under {@code
 * AtomicOperationMetaStoreManager}.
 *
 * <p>Every correctness decision rides a strongly consistent single-item read or a conditional
 * write:
 *
 * <ul>
 *   <li>A create writes the entity item, its name sentinel, and its child record in one {@code
 *       TransactWriteItems}, each {@code attribute_not_exists}, so ids and names stay unique.
 *   <li>An update is a compare-and-set on {@code entityVersion} and {@code grantRecordsVersion}.
 *   <li>A rename or re-parent moves the name sentinel in the same transaction as that
 *       compare-and-set; a re-parent also moves the child record.
 *   <li>A delete removes the entity item, its name sentinel, and its child record in one
 *       transaction.
 *   <li>Multi-entity lookups read with {@code TransactGetItems}, so they see one snapshot.
 * </ul>
 *
 * <p>Listing reads the child records: a strongly consistent, lazy base-table {@code Query} on the
 * parent's partition key ({@code realmId#catalogId#parentId#typeCode#subTypeCode}) returns the
 * children's ids in id order, and those ids are then read into entities a chunk at a time with
 * {@code TransactGetItems} (one snapshot per chunk), flat-mapped so the read stays lazy. Because
 * the child records live on the base table and are maintained in the same transaction as the
 * entity, listing never misses a write that already completed. The stream is lazy, so a filter in
 * {@code listFullEntities} can keep pulling and never leaves a page short. Paging uses {@link
 * EntityIdToken}, as {@code relational-jdbc} does. A concrete subtype is a single partition; {@code
 * ANY_SUBTYPE} lazily merges the subtype partitions by id, so the combined stream stays in id order
 * and pages with a single {@link EntityIdToken}. Each entity is re-checked against the queried
 * parent, so one that moved out by a concurrent re-parent is not listed.
 *
 * <p>Grants are stored as two base-table items per grant — one in the securable's partition and a
 * mirror in the grantee's — so "grants on a securable" and "grants held by a grantee" are each a
 * strongly-consistent {@code Query} of one partition, with no secondary index. A single grant's two
 * items are written or deleted in one transaction; the bulk cleanup when an entity is dropped is a
 * chunked, best-effort {@code BatchWriteItem}.
 *
 * <p>Principal secrets are one base-table item per client id, so a login is one strongly consistent
 * read, and a rotation is a compare-and-set on the main secret hash.
 *
 * <p>This class currently covers entity writes, lookups, listing, multi-entity writes, grants,
 * realm teardown and principal secrets. Events throw {@link UnsupportedOperationException} until
 * they are implemented.
 */
public class DynamoDbBasePersistence implements BasePersistence, IntegrationPersistence {

  /** DynamoDB's limit on items per {@code TransactGetItems} request. */
  private static final int MAX_TRANSACT_GET_ITEMS = 100;

  /**
   * DynamoDB's limit on actions in one {@code TransactWriteItems} request.
   *
   * @see <a
   *     href="https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_TransactWriteItems.html">TransactWriteItems</a>
   */
  private static final int MAX_TRANSACT_WRITE_ITEMS = 100;

  /**
   * DynamoDB's limit on items in one {@code BatchWriteItem} request.
   *
   * @see <a
   *     href="https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_BatchWriteItem.html">BatchWriteItem</a>
   */
  private static final int MAX_BATCH_WRITE_ITEMS = 25;

  /** Attempts a grant-cleanup batch makes before a hard failure, re-submitting unprocessed keys. */
  private static final int MAX_BATCH_WRITE_ATTEMPTS = 5;

  /** Actions a create writes per entity: the entity item, its name sentinel, its child record. */
  private static final int CREATE_ACTIONS_PER_ENTITY = 3;

  /** Upper bound on attempts of a snapshot read cancelled by concurrent writes. */
  private static final int MAX_TRANSACT_GET_ATTEMPTS = 5;

  /** Upper bound on attempts of a delete cancelled by concurrent writes. */
  private static final int MAX_DELETE_ATTEMPTS = 5;

  /** Attempts to generate a client id that is not taken, before giving up. */
  private static final int MAX_CLIENT_ID_ATTEMPTS = 5;

  /** Upper bound of the first wait before a retry; doubles on each attempt, capped. */
  private static final long BASE_BACKOFF_MILLIS = 20;

  private static final long MAX_BACKOFF_MILLIS = 1_000;

  private static final String VERSIONS_MATCH = "#ev = :ev AND #grv = :grv";
  private static final String NAME_AND_PARENT_MATCH = "#name = :name AND #parentId = :parentId";
  private static final String KEY_ABSENT = "attribute_not_exists(#pk)";
  private static final String SENTINEL_ABSENT_OR_OWNED = "attribute_not_exists(#pk) OR #id = :id";

  private final DynamoDbClient client;
  private final String tableName;
  private final String realmId;
  private final IdGenerator idGenerator = new IdGenerator();
  private final PrincipalSecretsGenerator secretsGenerator;
  private final Sleeper sleeper;

  /** Waits between retries, like {@link Thread#sleep(long)}. */
  @FunctionalInterface
  interface Sleeper {
    void sleep(long millis) throws InterruptedException;
  }

  public DynamoDbBasePersistence(DynamoDbClient client, String tableName, String realmId) {
    this(client, tableName, realmId, PrincipalSecretsGenerator.RANDOM_SECRETS);
  }

  public DynamoDbBasePersistence(
      DynamoDbClient client,
      String tableName,
      String realmId,
      PrincipalSecretsGenerator secretsGenerator) {
    this(client, tableName, realmId, secretsGenerator, Thread::sleep);
  }

  /** Lets tests replace the waits between retries. */
  DynamoDbBasePersistence(
      DynamoDbClient client,
      String tableName,
      String realmId,
      PrincipalSecretsGenerator secretsGenerator,
      Sleeper sleeper) {
    this.client = client;
    this.tableName = tableName;
    this.realmId = realmId;
    this.secretsGenerator = secretsGenerator;
    this.sleeper = sleeper;
  }

  // ---- Ids -------------------------------------------------------------------------------------

  @Override
  public long generateNewId(@NonNull PolarisCallContext callCtx) {
    return idGenerator.nextId();
  }

  // ---- Entity writes ---------------------------------------------------------------------------

  @Override
  public void writeEntity(
      @NonNull PolarisCallContext callCtx,
      @NonNull PolarisBaseEntity entity,
      boolean nameOrParentChanged,
      @Nullable PolarisBaseEntity originalEntity) {
    if (originalEntity == null) {
      createEntity(callCtx, entity);
    } else if (nameOrParentChanged && !sameSentinel(entity, originalEntity)) {
      renameEntity(callCtx, entity, originalEntity);
    } else {
      // The manager also passes nameOrParentChanged=true when the name and parent are unchanged
      // (for example when updating a principal). The sentinel stays put, so this is a plain update.
      updateEntity(entity, originalEntity);
    }
  }

  private void createEntity(PolarisCallContext callCtx, PolarisBaseEntity entity) {
    try {
      client.transactWriteItems(b ->
          b.transactItems(
              putIfAbsent(EntityItem.toItem(realmId, entity)),
              putIfAbsent(sentinelItem(entity)),
              putIfAbsent(childItem(entity))));
    } catch (TransactionCanceledException e) {
      if (!onlyConflicts(e)) {
        throw e;
      }
      // Resolve by name, as JDBC does. A genuine retry of this create finds its own id here, which
      // the manager treats as idempotent. An id clash with a free name finds nothing, so it is not
      // mistaken for a successful create.
      PolarisBaseEntity existing =
          lookupEntityByName(
              callCtx,
              entity.getCatalogId(),
              entity.getParentId(),
              entity.getTypeCode(),
              entity.getName());
      if (existing != null) {
        throw new EntityAlreadyExistsException(existing, e);
      }
      throw new RetryOnConcurrencyException(
          e, "Create of '%s' conflicted with a concurrent write", entity.getName());
    }
  }

  private void updateEntity(PolarisBaseEntity entity, PolarisBaseEntity originalEntity) {
    try {
      client.putItem(b ->
          b.tableName(tableName)
              .item(EntityItem.toItem(realmId, entity))
              .conditionExpression(VERSIONS_MATCH)
              .expressionAttributeNames(versionNames())
              .expressionAttributeValues(versionValues(originalEntity)));
    } catch (ConditionalCheckFailedException | TransactionConflictException e) {
      throw concurrentModification(e, originalEntity);
    }
  }

  private void renameEntity(
      PolarisCallContext callCtx, PolarisBaseEntity entity, PolarisBaseEntity originalEntity) {
    final int newSentinelIndex = 2;
    // A pure rename keeps the child record's key (it is keyed by parent coordinates and id, not
    // name), so only a re-parent moves it. When the parent or type changes, delete the child
    // record under the old parent and put one under the new parent in the same transaction.
    boolean childMoves = childKeyChanged(entity, originalEntity);
    try {
      client.transactWriteItems(b -> {
        List<TransactWriteItem> items = new ArrayList<>();
        items.add(putIfVersionsMatch(EntityItem.toItem(realmId, entity), originalEntity));
        items.add(deleteSentinelIfOwned(originalEntity));
        items.add(putIfAbsent(sentinelItem(entity)));
        if (childMoves) {
          items.add(deleteChild(originalEntity));
          items.add(putIfAbsent(childItem(entity)));
        }
        b.transactItems(items);
      });
    } catch (TransactionCanceledException e) {
      if (!onlyConflicts(e)) {
        throw e;
      }
      if (conditionFailedAt(e, newSentinelIndex)) {
        PolarisBaseEntity existing =
            lookupEntityByName(
                callCtx,
                entity.getCatalogId(),
                entity.getParentId(),
                entity.getTypeCode(),
                entity.getName());
        if (existing != null && existing.getId() != entity.getId()) {
          throw new EntityAlreadyExistsException(existing, e);
        }
      }
      throw concurrentModification(e, originalEntity);
    }
  }

  @Override
  public void deleteEntity(@NonNull PolarisCallContext callCtx, @NonNull PolarisBaseEntity entity) {
    // Delete by the stored state, not the caller's copy: a concurrent rename may have moved the
    // sentinel, and deleting the caller's (old) name could remove a sentinel another entity now
    // owns. Only a rename or re-parent changes the keys to delete, so like JDBC, a concurrent
    // update of anything else does not fail the delete.
    for (int attempt = 1; ; attempt++) {
      PolarisBaseEntity current = readEntity(entity.getId());
      if (current == null) {
        return;
      }
      try {
        client.transactWriteItems(b ->
            b.transactItems(
                deleteIfNameAndParentMatch(current),
                deleteSentinelIfOwned(current),
                deleteChild(current)));
        return;
      } catch (TransactionCanceledException e) {
        if (!onlyConflicts(e)) {
          throw e;
        }
        if (attempt == MAX_DELETE_ATTEMPTS) {
          throw new RetryOnConcurrencyException(
              e,
              "Delete of an entity kept conflicting with concurrent writes after %s attempts"
                  + " (catalogId=%s, id=%s, type=%s)",
              attempt,
              current.getCatalogId(),
              current.getId(),
              current.getType());
        }
        backOff(attempt);
      }
    }
  }

  // ---- Principal secrets -----------------------------------------------------------------------

  @Override
  public @Nullable PolarisPrincipalSecrets loadPrincipalSecrets(
      @NonNull PolarisCallContext callCtx, @NonNull String clientId) {
    Map<String, AttributeValue> item = readItem(secretsPk(realmId, clientId), SK_SECRETS);
    return item == null ? null : PrincipalSecretsItem.toSecrets(item);
  }

  @Override
  public @NonNull PolarisPrincipalSecrets generateNewPrincipalSecrets(
      @NonNull PolarisCallContext callCtx, @NonNull String principalName, long principalId) {
    // Claim the client id with the write itself, so a taken id is a failed condition and not a
    // read followed by a write that another caller could slip between. A generator with fixed
    // secrets (the bootstrap credentials) cannot find another id, so give up after a few attempts.
    for (int attempt = 1; ; attempt++) {
      PolarisPrincipalSecrets secrets = secretsGenerator.produceSecrets(principalName, principalId);
      try {
        putSecretsIfAbsent(secrets);
        return secrets;
      } catch (ConditionalCheckFailedException taken) {
        if (attempt == MAX_CLIENT_ID_ATTEMPTS) {
          throw new AlreadyExistsException(
              String.format(
                  "No free client id for principal '%s' after %s attempts", principalName, attempt),
              taken);
        }
      }
    }
  }

  @Override
  public @Nullable PolarisPrincipalSecrets storePrincipalSecrets(
      @NonNull PolarisCallContext callCtx,
      long principalId,
      @NonNull String resolvedClientId,
      String customClientSecret) {
    PolarisPrincipalSecrets secrets =
        new PolarisPrincipalSecrets(principalId, resolvedClientId, customClientSecret);
    try {
      putSecretsIfAbsent(secrets);
    } catch (ConditionalCheckFailedException taken) {
      throw new AlreadyExistsException(
          "Principal secrets for clientId '" + resolvedClientId + "' already exist", taken);
    }
    return secrets;
  }

  @Override
  public @Nullable PolarisPrincipalSecrets rotatePrincipalSecrets(
      @NonNull PolarisCallContext callCtx,
      @NonNull String clientId,
      long principalId,
      boolean discardPreviousSecret,
      @NonNull String oldSecretHash) {
    PolarisPrincipalSecrets secrets = loadPrincipalSecrets(callCtx, clientId);
    // Like the manager's other lookups, an unknown client id, or one that belongs to another
    // principal, is "not found".
    if (secrets == null || secrets.getPrincipalId() != principalId) {
      return null;
    }

    secrets.rotateSecrets(oldSecretHash);
    if (discardPreviousSecret) {
      secrets.rotateSecrets(secrets.getMainSecretHash());
    }

    try {
      client.putItem(b ->
          b.tableName(tableName)
              .item(PrincipalSecretsItem.toItem(realmId, secrets))
              .conditionExpression("#main = :old")
              .expressionAttributeNames(Map.of("#main", A_MAIN_SECRET_HASH))
              .expressionAttributeValues(Map.of(":old", AttributeValue.fromS(oldSecretHash))));
    } catch (ConditionalCheckFailedException e) {
      throw new RetryOnConcurrencyException(
          e, "Principal secrets for clientId '%s' concurrently modified", clientId);
    }
    return secrets;
  }

  @Override
  public void deletePrincipalSecrets(
      @NonNull PolarisCallContext callCtx, @NonNull String clientId, long principalId) {
    try {
      client.deleteItem(b ->
          b.tableName(tableName)
              .key(key(secretsPk(realmId, clientId), SK_SECRETS))
              .conditionExpression("#principalId = :principalId")
              .expressionAttributeNames(Map.of("#principalId", A_PRINCIPAL_ID))
              .expressionAttributeValues(Map.of(":principalId", numberValue(principalId))));
    } catch (ConditionalCheckFailedException absentOrOtherPrincipal) {
      // Nothing to delete for this principal, which is what the caller wants.
    }
  }

  private void putSecretsIfAbsent(PolarisPrincipalSecrets secrets) {
    client.putItem(b ->
        b.tableName(tableName)
            .item(PrincipalSecretsItem.toItem(realmId, secrets))
            .conditionExpression(KEY_ABSENT)
            .expressionAttributeNames(Map.of("#pk", PK)));
  }

  // ---- Storage integrations --------------------------------------------------------------------

  @Override
  public @Nullable PolarisStorageIntegration createStorageIntegration(
      @NonNull PolarisCallContext callCtx,
      long catalogId,
      long entityId,
      PolarisStorageConfigurationInfo polarisStorageConfigurationInfo) {
    // Like JDBC, nothing to allocate: the integration is resolved when credentials are vended.
    return null;
  }

  @Override
  public void persistStorageIntegrationIfNeeded(
      @NonNull PolarisCallContext callContext,
      @NonNull PolarisBaseEntity entity,
      @Nullable PolarisStorageIntegration storageIntegration) {}

  // ---- Entity lookups --------------------------------------------------------------------------

  @Override
  public @Nullable PolarisBaseEntity lookupEntity(
      @NonNull PolarisCallContext callCtx, long catalogId, long entityId, int typeCode) {
    PolarisBaseEntity entity = readEntity(entityId);
    if (entity == null || entity.getCatalogId() != catalogId || entity.getTypeCode() != typeCode) {
      return null;
    }
    return entity;
  }

  @Override
  public @Nullable PolarisBaseEntity lookupEntityByName(
      @NonNull PolarisCallContext callCtx,
      long catalogId,
      long parentId,
      int typeCode,
      @NonNull String name) {
    Map<String, AttributeValue> sentinel =
        readItem(sentinelPk(realmId, catalogId, parentId, typeCode, name), SK_NAME);
    if (sentinel == null) {
      return null;
    }
    PolarisBaseEntity entity = readEntity(NameSentinelItem.entityId(sentinel));
    if (entity == null
        || entity.getCatalogId() != catalogId
        || entity.getParentId() != parentId
        || entity.getTypeCode() != typeCode
        || !name.equals(entity.getName())) {
      return null;
    }
    return entity;
  }

  @Override
  public @NonNull List<PolarisBaseEntity> lookupEntities(
      @NonNull PolarisCallContext callCtx, List<PolarisEntityId> entityIds) {
    if (entityIds == null || entityIds.isEmpty()) {
      return List.of();
    }
    Map<PolarisEntityId, PolarisBaseEntity> byId = new HashMap<>();
    for (Map<String, AttributeValue> item : batchReadEntities(entityIds, null)) {
      PolarisBaseEntity entity = EntityItem.toEntity(item);
      byId.put(new PolarisEntityId(entity.getCatalogId(), entity.getId()), entity);
    }
    List<PolarisBaseEntity> result = new ArrayList<>(entityIds.size());
    for (PolarisEntityId id : entityIds) {
      result.add(byId.get(id));
    }
    return Collections.unmodifiableList(result);
  }

  @Override
  public @NonNull List<PolarisChangeTrackingVersions> lookupEntityVersions(
      @NonNull PolarisCallContext callCtx, List<PolarisEntityId> entityIds) {
    if (entityIds == null || entityIds.isEmpty()) {
      return List.of();
    }
    Map<PolarisEntityId, PolarisChangeTrackingVersions> byId = new HashMap<>();
    for (Map<String, AttributeValue> item : batchReadEntities(entityIds, "#id, #cid, #ev, #grv")) {
      byId.put(
          new PolarisEntityId(number(item, A_CATALOG_ID), number(item, A_ID)),
          new PolarisChangeTrackingVersions(
              (int) number(item, A_ENTITY_VERSION), (int) number(item, A_GRANT_RECORDS_VERSION)));
    }
    List<PolarisChangeTrackingVersions> result = new ArrayList<>(entityIds.size());
    for (PolarisEntityId id : entityIds) {
      result.add(byId.get(id));
    }
    return Collections.unmodifiableList(result);
  }

  @Override
  public int lookupEntityGrantRecordsVersion(
      @NonNull PolarisCallContext callCtx, long catalogId, long entityId) {
    PolarisChangeTrackingVersions versions =
        lookupEntityVersions(callCtx, List.of(new PolarisEntityId(catalogId, entityId))).getFirst();
    return versions == null ? 0 : versions.grantRecordsVersion();
  }

  // ---- Multi-entity writes ---------------------------------------------------------------------

  /**
   * Writes several entities in one {@code TransactWriteItems}: all land or none. The batch is
   * either all creates ({@code originalEntities == null}) or all property updates ({@code
   * originalEntities} fully populated, aligned by index), matching the manager's two call sites
   * ({@code createEntitiesIfNotExist} and {@code updateEntitiesPropertiesIfNotChanged}).
   *
   * <p>The update path is a per-entity compare-and-set on the versions only: the manager passes
   * {@code nameOrParentChanged = false}, so a name or parent change is never part of a batch and is
   * rejected here. A create writes the entity, its name sentinel and its child record, each {@code
   * attribute_not_exists}, as a single create does.
   *
   * <p>DynamoDB caps a transaction at {@value #MAX_TRANSACT_WRITE_ITEMS} actions, so a create batch
   * is limited to {@value #MAX_TRANSACT_WRITE_ITEMS}/{@value #CREATE_ACTIONS_PER_ENTITY} entities
   * and an update batch to {@value #MAX_TRANSACT_WRITE_ITEMS}; a larger batch is rejected with
   * {@link IllegalArgumentException}. A cancelled create batch is resolved as a whole (see {@link
   * #resolveCreateConflict}): a full replay of an already-committed batch is an idempotent success,
   * a name owned by a different id or a partially-existing batch fails with {@link
   * EntityAlreadyExistsException}, and an otherwise conflicting batch retries with {@link
   * RetryOnConcurrencyException}. A cancelled update batch names the stale entity and throws {@link
   * RetryOnConcurrencyException}.
   */
  @Override
  public void writeEntities(
      @NonNull PolarisCallContext callCtx,
      @NonNull List<PolarisBaseEntity> entities,
      @Nullable List<PolarisBaseEntity> originalEntities) {
    if (entities.isEmpty()) {
      return;
    }
    if (originalEntities != null && originalEntities.size() != entities.size()) {
      throw new IllegalArgumentException(
          "originalEntities must align with entities: "
              + originalEntities.size()
              + " vs "
              + entities.size());
    }
    rejectDuplicateIds(entities);
    if (originalEntities == null) {
      createEntities(callCtx, entities);
    } else {
      updateEntities(entities, originalEntities);
    }
  }

  private void createEntities(PolarisCallContext callCtx, List<PolarisBaseEntity> entities) {
    if (entities.size() * CREATE_ACTIONS_PER_ENTITY > MAX_TRANSACT_WRITE_ITEMS) {
      throw new IllegalArgumentException(
          "Create batch of "
              + entities.size()
              + " entities exceeds the "
              + MAX_TRANSACT_WRITE_ITEMS
              + "-action transaction limit");
    }
    List<TransactWriteItem> items = new ArrayList<>(entities.size() * CREATE_ACTIONS_PER_ENTITY);
    for (PolarisBaseEntity entity : entities) {
      items.add(putIfAbsent(EntityItem.toItem(realmId, entity)));
      items.add(putIfAbsent(sentinelItem(entity)));
      items.add(putIfAbsent(childItem(entity)));
    }
    try {
      client.transactWriteItems(b -> b.transactItems(items));
    } catch (TransactionCanceledException e) {
      if (!onlyConflicts(e)) {
        throw e;
      }
      resolveCreateConflict(callCtx, entities, e);
    }
  }

  /**
   * Resolves a cancelled create batch at the batch level, keeping the write all-or-nothing. One
   * {@code TransactWriteItems} is atomic, so a prior attempt of this batch created every entity or
   * none; this never writes only part of a batch. The batch is classified as a whole:
   *
   * <ul>
   *   <li>a name owned by a <em>different</em> id is a real collision -&gt; {@link
   *       EntityAlreadyExistsException};
   *   <li>every entity already present under its own id -&gt; the batch already landed, so this is
   *       an idempotent retry and returns without writing;
   *   <li>some present and some not -&gt; writing only the missing ones would land a partial batch,
   *       so fail with {@link EntityAlreadyExistsException} instead;
   *   <li>none present -&gt; a concurrent write cancelled the transaction -&gt; {@link
   *       RetryOnConcurrencyException} so the manager retries the whole batch.
   * </ul>
   */
  private void resolveCreateConflict(
      PolarisCallContext callCtx,
      List<PolarisBaseEntity> entities,
      TransactionCanceledException e) {
    PolarisBaseEntity alreadyCreated = null;
    int alreadyCreatedCount = 0;
    for (PolarisBaseEntity entity : entities) {
      PolarisBaseEntity existing =
          lookupEntityByName(
              callCtx,
              entity.getCatalogId(),
              entity.getParentId(),
              entity.getTypeCode(),
              entity.getName());
      if (existing == null) {
        continue;
      }
      if (existing.getId() != entity.getId()) {
        // The name is held by a different entity: a real collision, not an idempotent retry.
        throw new EntityAlreadyExistsException(existing, e);
      }
      alreadyCreated = existing;
      alreadyCreatedCount++;
    }
    if (alreadyCreatedCount == entities.size()) {
      // The whole batch already landed in a prior attempt: an idempotent retry, nothing to write.
      return;
    }
    if (alreadyCreatedCount > 0) {
      // Some entities already exist and some do not. Writing only the missing ones would land a
      // partial batch, breaking all-or-nothing, so fail with a conflict instead.
      throw new EntityAlreadyExistsException(alreadyCreated, e);
    }
    // Nothing from this batch exists, so a concurrent write cancelled it: retry the whole batch.
    throw new RetryOnConcurrencyException(
        e, "Create of %s entities conflicted with a concurrent write", entities.size());
  }

  private void updateEntities(
      List<PolarisBaseEntity> entities, List<PolarisBaseEntity> originalEntities) {
    if (entities.size() > MAX_TRANSACT_WRITE_ITEMS) {
      throw new IllegalArgumentException(
          "Update batch of "
              + entities.size()
              + " entities exceeds the "
              + MAX_TRANSACT_WRITE_ITEMS
              + "-action transaction limit");
    }
    List<TransactWriteItem> items = new ArrayList<>(entities.size());
    for (int i = 0; i < entities.size(); i++) {
      PolarisBaseEntity entity = entities.get(i);
      PolarisBaseEntity original = originalEntities.get(i);
      if (!sameSentinel(entity, original)) {
        // The manager only sends property updates in a batch (nameOrParentChanged=false). A name
        // or parent change would also have to move the sentinel and child record, which this path
        // does not do, so reject it rather than write a half-updated item.
        throw new IllegalArgumentException(
            "writeEntities does not support a name or parent change; entity id " + entity.getId());
      }
      items.add(putIfVersionsMatch(EntityItem.toItem(realmId, entity), original));
    }
    List<TransactWriteItem> batch = items;
    try {
      client.transactWriteItems(b -> b.transactItems(batch));
    } catch (TransactionCanceledException e) {
      if (!onlyConflicts(e)) {
        throw e;
      }
      // Name the entity whose compare-and-set failed, like the single update does, instead of
      // only reporting the batch size.
      for (int i = 0; i < entities.size(); i++) {
        if (conditionFailedAt(e, i)) {
          throw concurrentModification(e, originalEntities.get(i));
        }
      }
      throw new RetryOnConcurrencyException(
          e, "Update of %s entities conflicted with a concurrent write", entities.size());
    }
  }

  /**
   * Rejects a batch that names the same entity twice; one transaction cannot act on an item twice.
   */
  private static void rejectDuplicateIds(List<PolarisBaseEntity> entities) {
    Set<Long> seen = new HashSet<>();
    for (PolarisBaseEntity entity : entities) {
      if (!seen.add(entity.getId())) {
        throw new IllegalArgumentException(
            "writeEntities lists entity id " + entity.getId() + " more than once");
      }
    }
  }

  // ---- Not yet implemented ---------------------------------------------------------------------

  @Override
  public void writeToGrantRecords(
      @NonNull PolarisCallContext callCtx, @NonNull PolarisGrantRecord grantRec) {
    // Write the securable-side item and the grantee-side mirror in one transaction, so the two
    // authorization reads can never see half a grant. Every field is part of the key, so re-writing
    // the same grant is a no-op overwrite, matching the single-backend "existing record is a
    // no-op".
    List<TransactWriteItem> items = grantPuts(grantRec);
    try {
      client.transactWriteItems(b -> b.transactItems(items));
    } catch (TransactionCanceledException e) {
      if (!onlyConflicts(e)) {
        throw e;
      }
      // The write is idempotent, so a concurrent conflict is safe to retry.
      throw new RetryOnConcurrencyException(
          e, "Write of a grant record conflicted with a concurrent write");
    }
  }

  @Override
  public void writeEvents(@NonNull List<EventEntity> events) {
    throw notYetImplemented("writeEvents");
  }

  @Override
  public void deleteFromGrantRecords(
      @NonNull PolarisCallContext callCtx, @NonNull PolarisGrantRecord grantRec) {
    // Remove both the securable-side item and the grantee-side mirror in one transaction. Deleting
    // an absent item is a no-op, so a repeated delete is idempotent.
    List<TransactWriteItem> items = grantDeletes(grantRec);
    try {
      client.transactWriteItems(b -> b.transactItems(items));
    } catch (TransactionCanceledException e) {
      if (!onlyConflicts(e)) {
        throw e;
      }
      // The delete is idempotent, so a concurrent conflict is safe to retry.
      throw new RetryOnConcurrencyException(
          e, "Delete of a grant record conflicted with a concurrent write");
    }
  }

  /** Writes both grant items and updates the entities in one transaction. */
  @Override
  public void writeToGrantRecords(
      @NonNull PolarisCallContext callCtx,
      @NonNull PolarisGrantRecord grantRec,
      @NonNull List<PolarisBaseEntity> entities,
      @NonNull List<PolarisBaseEntity> originalEntities) {
    writeGrantRecordChange(grantPuts(grantRec), entities, originalEntities);
  }

  /** Deletes both grant items and updates the entities in one transaction. */
  @Override
  public void deleteFromGrantRecords(
      @NonNull PolarisCallContext callCtx,
      @NonNull PolarisGrantRecord grantRec,
      @NonNull List<PolarisBaseEntity> entities,
      @NonNull List<PolarisBaseEntity> originalEntities) {
    writeGrantRecordChange(grantDeletes(grantRec), entities, originalEntities);
  }

  /**
   * Applies the grant item changes and the compare-and-set entity updates in one {@code
   * TransactWriteItems}, so either all of them land or none does.
   */
  private void writeGrantRecordChange(
      List<TransactWriteItem> grantChanges,
      List<PolarisBaseEntity> entities,
      List<PolarisBaseEntity> originalEntities) {
    List<TransactWriteItem> items = new ArrayList<>(grantChanges);
    for (int i = 0; i < entities.size(); i++) {
      items.add(
          putIfVersionsMatch(EntityItem.toItem(realmId, entities.get(i)), originalEntities.get(i)));
    }
    try {
      client.transactWriteItems(b -> b.transactItems(items));
    } catch (TransactionCanceledException e) {
      if (!onlyConflicts(e)) {
        throw e;
      }
      // Name the entity whose compare-and-set failed, like the single update does.
      for (int i = 0; i < entities.size(); i++) {
        if (conditionFailedAt(e, grantChanges.size() + i)) {
          throw concurrentModification(e, originalEntities.get(i));
        }
      }
      throw new RetryOnConcurrencyException(
          e, "Change of a grant record conflicted with a concurrent write");
    }
  }

  /** Unconditional puts of a grant's two items. */
  private List<TransactWriteItem> grantPuts(PolarisGrantRecord grantRec) {
    return grantItems(grantRec).stream()
        .map(item ->
            TransactWriteItem.builder()
                .put(Put.builder().tableName(tableName).item(item).build())
                .build())
        .toList();
  }

  /** Unconditional deletes of a grant's two items. */
  private List<TransactWriteItem> grantDeletes(PolarisGrantRecord grantRec) {
    return grantKeys(grantRec).stream()
        .map(keyItem ->
            TransactWriteItem.builder()
                .delete(Delete.builder().tableName(tableName).key(keyItem).build())
                .build())
        .toList();
  }

  @Override
  public void deleteAllEntityGrantRecords(
      @NonNull PolarisCallContext callCtx,
      @NonNull PolarisEntityCore entity,
      @NonNull List<PolarisGrantRecord> grantsOnGrantee,
      @NonNull List<PolarisGrantRecord> grantsOnSecurable) {
    // Best-effort cleanup when an entity is dropped: remove both mirror items of every grant on it
    // (as securable) and to it (as grantee). The entity row is already gone, so a dangling grant is
    // ignored on lookup; the count can exceed a transaction's 100-action cap, so this is a chunked
    // BatchWriteItem rather than an atomic transaction. A key set de-duplicates a grant that names
    // this entity on both sides, so it appears in both input lists (a self-grant).
    LinkedHashSet<Map<String, AttributeValue>> keys = new LinkedHashSet<>();
    grantsOnSecurable.forEach(grant -> keys.addAll(grantKeys(grant)));
    grantsOnGrantee.forEach(grant -> keys.addAll(grantKeys(grant)));
    if (keys.isEmpty()) {
      return;
    }
    List<Map<String, AttributeValue>> all = new ArrayList<>(keys);
    for (int i = 0; i < all.size(); i += MAX_BATCH_WRITE_ITEMS) {
      batchDelete(all.subList(i, Math.min(i + MAX_BATCH_WRITE_ITEMS, all.size())));
    }
  }

  @Override
  public void deleteAll(@NonNull PolarisCallContext callCtx) {
    // Realm teardown: delete every item of this realm, as the JDBC backend does with
    // DELETE ... WHERE realm_id = ?. The realm is only a key prefix with no partition of its own,
    // so this scans the base table for items whose realmId attribute matches and deletes them in
    // chunks. The scan is strongly consistent so an item written just before teardown is still
    // seen, and reads only the keys it needs to delete. It is O(table): the filter is applied after
    // the read, which is acceptable for an infrequent teardown. Best-effort and not atomic -- a
    // realm can hold far more than one transaction's action cap -- the same contract as
    // deleteAllEntityGrantRecords. Only this realm's items match, so other realms in the shared
    // table are untouched.
    ScanRequest request =
        ScanRequest.builder()
            .tableName(tableName)
            .consistentRead(true)
            .filterExpression("#realm = :realm")
            .projectionExpression("#pk, #sk")
            .expressionAttributeNames(Map.of("#realm", A_REALM_ID, "#pk", PK, "#sk", SK))
            .expressionAttributeValues(Map.of(":realm", AttributeValue.fromS(realmId)))
            .build();
    List<Map<String, AttributeValue>> batch = new ArrayList<>(MAX_BATCH_WRITE_ITEMS);
    for (Map<String, AttributeValue> item : client.scanPaginator(request).items()) {
      batch.add(key(item.get(PK).s(), item.get(SK).s()));
      if (batch.size() == MAX_BATCH_WRITE_ITEMS) {
        batchDelete(batch);
        batch.clear();
      }
    }
    if (!batch.isEmpty()) {
      batchDelete(batch);
    }
  }

  @Override
  public @NonNull Page<EntityNameLookupRecord> listEntities(
      @NonNull PolarisCallContext callCtx,
      long catalogId,
      long parentId,
      @NonNull PolarisEntityType entityType,
      @NonNull PolarisEntitySubType entitySubType,
      @NonNull PageToken pageToken) {
    Stream<PolarisBaseEntity> children =
        queryChildren(catalogId, parentId, entityType, entitySubType, pageToken);
    return Page.mapped(pageToken, children, EntityNameLookupRecord::new, EntityIdToken::fromEntity);
  }

  @Override
  public @NonNull <T> Page<T> listFullEntities(
      @NonNull PolarisCallContext callCtx,
      long catalogId,
      long parentId,
      @NonNull PolarisEntityType entityType,
      @NonNull PolarisEntitySubType entitySubType,
      @NonNull Predicate<PolarisBaseEntity> entityFilter,
      @NonNull Function<PolarisBaseEntity, T> transformer,
      PageToken pageToken) {
    Stream<PolarisBaseEntity> children =
        queryChildren(catalogId, parentId, entityType, entitySubType, pageToken)
            .filter(entityFilter);
    return Page.mapped(pageToken, children, transformer, EntityIdToken::fromEntity);
  }

  @Override
  public @Nullable PolarisGrantRecord lookupGrantRecord(
      @NonNull PolarisCallContext callCtx,
      long securableCatalogId,
      long securableId,
      long granteeCatalogId,
      long granteeId,
      int privilegeCode) {
    // One grant is one securable-side item; a strongly-consistent GetItem is the authoritative
    // read.
    Map<String, AttributeValue> item =
        readItem(entityPk(realmId, securableId), grantOnSk(granteeId, privilegeCode));
    return item == null ? null : GrantItem.toGrantRecord(item);
  }

  @Override
  public @NonNull List<PolarisGrantRecord> loadAllGrantRecordsOnSecurable(
      @NonNull PolarisCallContext callCtx, long securableCatalogId, long securableId) {
    return queryGrants(entityPk(realmId, securableId), SK_GRANT_ON_PREFIX);
  }

  @Override
  public @NonNull List<PolarisGrantRecord> loadAllGrantRecordsOnGrantee(
      @NonNull PolarisCallContext callCtx, long granteeCatalogId, long granteeId) {
    return queryGrants(entityPk(realmId, granteeId), SK_GRANT_TO_PREFIX);
  }

  @Override
  public boolean hasChildren(
      @NonNull PolarisCallContext callContext,
      @Nullable PolarisEntityType optionalEntityType,
      long catalogId,
      long parentId) {
    // Any child record under the parent means the parent is not empty. "Any type" checks every
    // type; each type checks its subtype partitions. NULL_TYPE and ROOT are never stored as
    // children. One strongly consistent Limit-1 query per (type, subtype) partition is enough.
    List<PolarisEntityType> types =
        optionalEntityType == null
            ? Arrays.stream(PolarisEntityType.values())
                .filter(t -> t != PolarisEntityType.NULL_TYPE && t != PolarisEntityType.ROOT)
                .toList()
            : List.of(optionalEntityType);
    for (PolarisEntityType type : types) {
      for (int subTypeCode : childSubtypes(type)) {
        boolean any =
            client
                    .query(b ->
                        b.tableName(tableName)
                            .keyConditionExpression("#pk = :pk")
                            .expressionAttributeNames(Map.of("#pk", PK))
                            .expressionAttributeValues(
                                Map.of(
                                    ":pk",
                                    AttributeValue.fromS(
                                        childPk(
                                            realmId,
                                            catalogId,
                                            parentId,
                                            type.getCode(),
                                            subTypeCode))))
                            .consistentRead(true)
                            .limit(1))
                    .count()
                > 0;
        if (any) {
          return true;
        }
      }
    }
    return false;
  }

  /**
   * Streams a parent's children from the child records, in id order, strongly consistent. A
   * concrete subtype is one base-table partition. {@code ANY_SUBTYPE} reads each subtype partition
   * of the type and merges them by id, so the combined stream stays in id order and pages with a
   * single {@link EntityIdToken}.
   *
   * <p>The stream is lazy. Each partition's DynamoDB query uses a per-request {@code Limit} of
   * {@code pageSize + 1}, and the paginator keeps fetching as the caller consumes. The ids are then
   * read into entities a chunk at a time with {@code TransactGetItems} (one snapshot per chunk),
   * flat-mapped so the read stays lazy: a filter applied after it (as {@code listFullEntities}
   * does) can keep pulling and never leaves a page short.
   *
   * <p>A child's entity is read separately from its child record, so a concurrent re-parent could
   * return an entity that has moved to another parent. Each entity is therefore re-checked against
   * the query's catalog, parent and type (and subtype when concrete) and dropped if it moved out.
   * Missing a child that moved in after the query is fine; that is just a later write.
   */
  private Stream<PolarisBaseEntity> queryChildren(
      long catalogId,
      long parentId,
      PolarisEntityType entityType,
      PolarisEntitySubType entitySubType,
      PageToken pageToken) {
    int[] subtypes =
        entitySubType == PolarisEntitySubType.ANY_SUBTYPE
            ? childSubtypes(entityType)
            : new int[] {entitySubType.getCode()};

    Stream<Long> ids;
    if (subtypes.length == 1) {
      ids = queryChildIds(catalogId, parentId, entityType.getCode(), subtypes[0], pageToken);
    } else {
      // Lazily merge the per-subtype id streams by id. Each stream is already in id order and
      // resumes after the page token, so a k-way merge keeps the combined stream id-ordered and
      // lets a single EntityIdToken page across subtypes, without draining any partition.
      List<Iterator<Long>> iterators = new ArrayList<>();
      for (int subTypeCode : subtypes) {
        iterators.add(
            queryChildIds(catalogId, parentId, entityType.getCode(), subTypeCode, pageToken)
                .iterator());
      }
      ids = mergeById(iterators);
    }

    // Read ids a chunk at a time, one TransactGetItems per chunk, flat-mapped so the read stays
    // lazy. Chunk size is pageSize + 1, matching what one page needs; unpaged reads use the
    // TransactGetItems item cap. Guard each entity so one that moved out is not listed here.
    OptionalInt pageSize = pageToken.pageSize();
    int chunkSize =
        pageSize.isPresent() && pageSize.getAsInt() < MAX_TRANSACT_GET_ITEMS
            ? pageSize.getAsInt() + 1
            : MAX_TRANSACT_GET_ITEMS;
    Integer concreteSubtype =
        entitySubType == PolarisEntitySubType.ANY_SUBTYPE ? null : entitySubType.getCode();
    return chunked(ids.iterator(), chunkSize)
        .flatMap(chunk -> readEntitiesInOrder(catalogId, chunk).stream())
        .filter(
            e -> belongsToParent(e, catalogId, parentId, entityType.getCode(), concreteSubtype));
  }

  /** Reads a chunk of ids into entities with one snapshot, returned in the chunk's id order. */
  private List<PolarisBaseEntity> readEntitiesInOrder(long catalogId, List<Long> ids) {
    List<PolarisEntityId> entityIds =
        ids.stream().map(id -> new PolarisEntityId(catalogId, id)).toList();
    Map<Long, PolarisBaseEntity> byId = new HashMap<>();
    for (Map<String, AttributeValue> item : batchReadEntities(entityIds, null)) {
      PolarisBaseEntity entity = EntityItem.toEntity(item);
      byId.put(entity.getId(), entity);
    }
    List<PolarisBaseEntity> ordered = new ArrayList<>(ids.size());
    for (long id : ids) {
      PolarisBaseEntity entity = byId.get(id);
      if (entity != null) {
        ordered.add(entity);
      }
    }
    return ordered;
  }

  /**
   * True when the entity still sits under the queried parent. Guards against a concurrent re-parent
   * between the child-record query and the entity read: the record said the entity was a child, but
   * the entity may have moved. Subtype is checked only for a concrete-subtype query.
   */
  private static boolean belongsToParent(
      PolarisBaseEntity entity,
      long catalogId,
      long parentId,
      int typeCode,
      @Nullable Integer subTypeCode) {
    return entity.getCatalogId() == catalogId
        && entity.getParentId() == parentId
        && entity.getTypeCode() == typeCode
        && (subTypeCode == null || entity.getSubTypeCode() == subTypeCode);
  }

  /** Groups a lazy id iterator into lazily-pulled chunks of at most {@code size}. */
  private static Stream<List<Long>> chunked(Iterator<Long> ids, int size) {
    Iterator<List<Long>> chunks =
        new Iterator<>() {
          @Override
          public boolean hasNext() {
            return ids.hasNext();
          }

          @Override
          public List<Long> next() {
            List<Long> chunk = new ArrayList<>(size);
            while (ids.hasNext() && chunk.size() < size) {
              chunk.add(ids.next());
            }
            return chunk;
          }
        };
    return StreamSupport.stream(
        Spliterators.spliteratorUnknownSize(chunks, Spliterator.ORDERED), false);
  }

  /** Lazily merges several id-ordered streams into one id-ordered stream. */
  private static Stream<Long> mergeById(List<Iterator<Long>> iterators) {
    // A small heap of (nextId, iterator), popping the smallest id each step.
    PriorityQueue<long[]> heap = new PriorityQueue<>(Comparator.comparingLong(a -> a[0]));
    for (int i = 0; i < iterators.size(); i++) {
      if (iterators.get(i).hasNext()) {
        heap.add(new long[] {iterators.get(i).next(), i});
      }
    }
    Iterator<Long> merged =
        new Iterator<>() {
          @Override
          public boolean hasNext() {
            return !heap.isEmpty();
          }

          @Override
          public Long next() {
            long[] top = heap.poll();
            int source = (int) top[1];
            if (iterators.get(source).hasNext()) {
              heap.add(new long[] {iterators.get(source).next(), source});
            }
            return top[0];
          }
        };
    return StreamSupport.stream(
        Spliterators.spliteratorUnknownSize(merged, Spliterator.ORDERED), false);
  }

  /**
   * Streams one (type, subtype) partition's child ids in id order. The DynamoDB query carries a
   * per-request {@code Limit} of {@code pageSize + 1}, but the paginator keeps fetching as the
   * stream is consumed, so the stream itself is not bounded and a later filter cannot under-fill a
   * page.
   */
  private Stream<Long> queryChildIds(
      long catalogId, long parentId, int typeCode, int subTypeCode, PageToken pageToken) {
    // One more than the page size, so a single request can still tell whether a next page exists.
    OptionalInt pageSize = pageToken.pageSize();
    Integer queryLimit =
        pageSize.isPresent() && pageSize.getAsInt() < Integer.MAX_VALUE
            ? pageSize.getAsInt() + 1
            : null;
    Map<String, AttributeValue> values = new HashMap<>();
    values.put(
        ":pk", AttributeValue.fromS(childPk(realmId, catalogId, parentId, typeCode, subTypeCode)));
    String keyCondition = "#pk = :pk";
    Optional<EntityIdToken> after =
        pageToken.paginationRequested() ? pageToken.valueAs(EntityIdToken.class) : Optional.empty();
    if (after.isPresent()) {
      keyCondition += " AND #sk > :sk";
      values.put(":sk", AttributeValue.fromS(childSk(after.get().entityId())));
    }
    QueryRequest request =
        QueryRequest.builder()
            .tableName(tableName)
            .keyConditionExpression(keyCondition)
            .expressionAttributeNames(
                after.isPresent() ? Map.of("#pk", PK, "#sk", SK) : Map.of("#pk", PK))
            .expressionAttributeValues(values)
            .consistentRead(true)
            .limit(queryLimit)
            .build();
    return client.queryPaginator(request).items().stream().map(ChildItem::entityId);
  }

  /**
   * The subtype codes that children of this type can have. Derived from {@link
   * PolarisEntitySubType}, so a newly added subtype of this type is picked up automatically. Only
   * {@code TABLE_LIKE} has real subtypes; every other type stores its children under {@code
   * NULL_SUBTYPE} (0).
   */
  private static int[] childSubtypes(PolarisEntityType entityType) {
    int[] subtypes =
        Arrays.stream(PolarisEntitySubType.values())
            .filter(s -> s.getParentType() == entityType)
            .mapToInt(PolarisEntitySubType::getCode)
            .toArray();
    return subtypes.length == 0
        ? new int[] {PolarisEntitySubType.NULL_SUBTYPE.getCode()}
        : subtypes;
  }

  // ---- Helpers ---------------------------------------------------------------------------------

  private @Nullable PolarisBaseEntity readEntity(long entityId) {
    Map<String, AttributeValue> item = readItem(entityPk(realmId, entityId), SK_ENTITY);
    return item == null ? null : EntityItem.toEntity(item);
  }

  /** Strongly consistent single-item read; {@code null} when the item is absent. */
  private @Nullable Map<String, AttributeValue> readItem(String pk, String sk) {
    Map<String, AttributeValue> item =
        client.getItem(b -> b.tableName(tableName).key(key(pk, sk)).consistentRead(true)).item();
    return item == null || item.isEmpty() ? null : item;
  }

  /**
   * Reads entity items as a consistent snapshot with {@code TransactGetItems}, in chunks of {@value
   * #MAX_TRANSACT_GET_ITEMS}. Each chunk is its own snapshot, so a lookup of more ids than that is
   * consistent per chunk only. A {@code null} projection returns whole items. Ids are
   * de-duplicated, since {@code TransactGetItems} rejects repeated keys.
   */
  private List<Map<String, AttributeValue>> batchReadEntities(
      List<PolarisEntityId> entityIds, @Nullable String projection) {
    Map<Long, Map<String, AttributeValue>> keysById = new LinkedHashMap<>();
    for (PolarisEntityId id : entityIds) {
      keysById.computeIfAbsent(id.id(), i -> key(entityPk(realmId, i), SK_ENTITY));
    }
    List<Map<String, AttributeValue>> keys = new ArrayList<>(keysById.values());
    List<Map<String, AttributeValue>> items = new ArrayList<>();
    for (int start = 0; start < keys.size(); start += MAX_TRANSACT_GET_ITEMS) {
      List<TransactGetItem> gets = new ArrayList<>();
      for (Map<String, AttributeValue> key :
          keys.subList(start, Math.min(start + MAX_TRANSACT_GET_ITEMS, keys.size()))) {
        Get.Builder get = Get.builder().tableName(tableName).key(key);
        if (projection != null) {
          get.projectionExpression(projection)
              .expressionAttributeNames(
                  Map.of(
                      "#id", A_ID,
                      "#cid", A_CATALOG_ID,
                      "#ev", A_ENTITY_VERSION,
                      "#grv", A_GRANT_RECORDS_VERSION));
        }
        gets.add(TransactGetItem.builder().get(get.build()).build());
      }
      for (ItemResponse response : transactGet(gets)) {
        if (response.hasItem() && !response.item().isEmpty()) {
          items.add(response.item());
        }
      }
    }
    return items;
  }

  /** Runs one snapshot read, retrying when a concurrent write transaction cancels it. */
  private List<ItemResponse> transactGet(List<TransactGetItem> gets) {
    for (int attempt = 1; ; attempt++) {
      try {
        return client.transactGetItems(b -> b.transactItems(gets)).responses();
      } catch (TransactionCanceledException e) {
        if (!onlyConflicts(e)) {
          throw e;
        }
        if (attempt == MAX_TRANSACT_GET_ATTEMPTS) {
          throw new RetryOnConcurrencyException(
              e,
              "Snapshot read of %s entities kept conflicting with concurrent writes",
              gets.size());
        }
        backOff(attempt);
      }
    }
  }

  /** Waits a random time, so that competing requests do not retry in lockstep. */
  private void backOff(int attempt) {
    // Limit the shift so that it cannot overflow; the delay is capped long before that.
    int shift = Math.min(attempt - 1, 10);
    long maxMillis = Math.min(MAX_BACKOFF_MILLIS, BASE_BACKOFF_MILLIS << shift);
    try {
      sleeper.sleep(ThreadLocalRandom.current().nextLong(maxMillis / 2, maxMillis + 1));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Interrupted while backing off a DynamoDB retry", e);
    }
  }

  private Map<String, AttributeValue> sentinelItem(PolarisBaseEntity entity) {
    return NameSentinelItem.toItem(
        realmId,
        entity.getCatalogId(),
        entity.getParentId(),
        entity.getTypeCode(),
        entity.getName(),
        entity.getId());
  }

  private static boolean sameSentinel(PolarisBaseEntity a, PolarisBaseEntity b) {
    return a.getCatalogId() == b.getCatalogId()
        && a.getParentId() == b.getParentId()
        && a.getTypeCode() == b.getTypeCode()
        && a.getName().equals(b.getName());
  }

  private Map<String, AttributeValue> childItem(PolarisBaseEntity entity) {
    return ChildItem.toItem(
        realmId,
        entity.getCatalogId(),
        entity.getParentId(),
        entity.getTypeCode(),
        entity.getSubTypeCode(),
        entity.getId());
  }

  /** True when a rename also re-parents, so the child record's partition key changes. */
  private static boolean childKeyChanged(PolarisBaseEntity a, PolarisBaseEntity b) {
    return a.getCatalogId() != b.getCatalogId()
        || a.getParentId() != b.getParentId()
        || a.getTypeCode() != b.getTypeCode();
  }

  /**
   * Deletes the entity's child record. The record is keyed by the parent's coordinates and the
   * child id, so it is removed on delete and on a re-parent (under the old parent). No condition:
   * an absent record is fine, so a delete never gets stuck on a child record already gone.
   */
  private TransactWriteItem deleteChild(PolarisBaseEntity entity) {
    return TransactWriteItem.builder()
        .delete(
            Delete.builder()
                .tableName(tableName)
                .key(
                    key(
                        childPk(
                            realmId,
                            entity.getCatalogId(),
                            entity.getParentId(),
                            entity.getTypeCode(),
                            entity.getSubTypeCode()),
                        childSk(entity.getId())))
                .build())
        .build();
  }

  private TransactWriteItem putIfAbsent(Map<String, AttributeValue> item) {
    return TransactWriteItem.builder()
        .put(
            Put.builder()
                .tableName(tableName)
                .item(item)
                .conditionExpression(KEY_ABSENT)
                .expressionAttributeNames(Map.of("#pk", PK))
                .build())
        .build();
  }

  private TransactWriteItem deleteIfNameAndParentMatch(PolarisBaseEntity expected) {
    return TransactWriteItem.builder()
        .delete(
            Delete.builder()
                .tableName(tableName)
                .key(key(entityPk(realmId, expected.getId()), SK_ENTITY))
                .conditionExpression(NAME_AND_PARENT_MATCH)
                .expressionAttributeNames(Map.of("#name", A_NAME, "#parentId", A_PARENT_ID))
                .expressionAttributeValues(
                    Map.of(
                        ":name", AttributeValue.fromS(expected.getName()),
                        ":parentId", numberValue(expected.getParentId())))
                .build())
        .build();
  }

  private TransactWriteItem putIfVersionsMatch(
      Map<String, AttributeValue> item, PolarisBaseEntity expected) {
    return TransactWriteItem.builder()
        .put(
            Put.builder()
                .tableName(tableName)
                .item(item)
                .conditionExpression(VERSIONS_MATCH)
                .expressionAttributeNames(versionNames())
                .expressionAttributeValues(versionValues(expected))
                .build())
        .build();
  }

  /**
   * Deletes the entity's name sentinel unless another entity owns it. An absent sentinel is
   * allowed, so a delete never gets stuck on a sentinel that is already gone.
   */
  private TransactWriteItem deleteSentinelIfOwned(PolarisBaseEntity entity) {
    return TransactWriteItem.builder()
        .delete(
            Delete.builder()
                .tableName(tableName)
                .key(
                    key(
                        sentinelPk(
                            realmId,
                            entity.getCatalogId(),
                            entity.getParentId(),
                            entity.getTypeCode(),
                            entity.getName()),
                        SK_NAME))
                .conditionExpression(SENTINEL_ABSENT_OR_OWNED)
                .expressionAttributeNames(Map.of("#pk", PK, "#id", A_ID))
                .expressionAttributeValues(Map.of(":id", numberValue(entity.getId())))
                .build())
        .build();
  }

  private static Map<String, String> versionNames() {
    return Map.of("#ev", A_ENTITY_VERSION, "#grv", A_GRANT_RECORDS_VERSION);
  }

  private static Map<String, AttributeValue> versionValues(PolarisBaseEntity expected) {
    return Map.of(
        ":ev", numberValue(expected.getEntityVersion()),
        ":grv", numberValue(expected.getGrantRecordsVersion()));
  }

  /**
   * The two items a grant is stored as: the securable-side item ({@code GRANT#ON#}) and the
   * grantee-side mirror ({@code GRANT#TO#}). Always two, even for a self-grant (securableId ==
   * granteeId): the {@code ON}/{@code TO} sort-key prefixes keep them distinct, which is what
   * {@code loadAllGrantRecordsOnGrantee} relies on to find a self-grant's grantee side.
   */
  private List<Map<String, AttributeValue>> grantItems(PolarisGrantRecord grant) {
    return List.of(GrantItem.securableItem(realmId, grant), GrantItem.granteeItem(realmId, grant));
  }

  /** The {@code (PK, SK)} keys of a grant's two items. */
  private List<Map<String, AttributeValue>> grantKeys(PolarisGrantRecord grant) {
    return List.of(
        key(
            entityPk(realmId, grant.getSecurableId()),
            grantOnSk(grant.getGranteeId(), grant.getPrivilegeCode())),
        key(
            entityPk(realmId, grant.getGranteeId()),
            grantToSk(grant.getSecurableId(), grant.getPrivilegeCode())));
  }

  /**
   * Strongly-consistent query of one partition for its grant items under {@code prefix}, each
   * rebuilt into a {@link PolarisGrantRecord}. The securable side ({@code GRANT#ON#}) serves
   * "grants on a securable" and the grantee side ({@code GRANT#TO#}) "grants held by a grantee";
   * the prefix keeps the two apart when one entity's partition holds both.
   */
  private List<PolarisGrantRecord> queryGrants(String partitionKey, String prefix) {
    QueryRequest request =
        QueryRequest.builder()
            .tableName(tableName)
            .keyConditionExpression("#pk = :pk AND begins_with(#sk, :grant)")
            .expressionAttributeNames(Map.of("#pk", PK, "#sk", SK))
            .expressionAttributeValues(
                Map.of(
                    ":pk", AttributeValue.fromS(partitionKey),
                    ":grant", AttributeValue.fromS(prefix)))
            .consistentRead(true)
            .build();
    return client.queryPaginator(request).items().stream().map(GrantItem::toGrantRecord).toList();
  }

  /**
   * Deletes up to {@value #MAX_BATCH_WRITE_ITEMS} keys with one {@code BatchWriteItem},
   * re-submitting any {@code UnprocessedItems} with backoff. A hard failure after {@value
   * #MAX_BATCH_WRITE_ATTEMPTS} attempts throws. For grant cleanup the owning entity is already
   * gone, so a leftover grant is an ignorable orphan. For realm teardown a partial failure leaves
   * live realm data that reads still return, so the caller re-runs {@code deleteAll} to finish.
   */
  private void batchDelete(List<Map<String, AttributeValue>> keys) {
    List<WriteRequest> writes =
        keys.stream()
            .map(k ->
                WriteRequest.builder()
                    .deleteRequest(DeleteRequest.builder().key(k).build())
                    .build())
            .toList();
    Map<String, List<WriteRequest>> pending = new HashMap<>();
    pending.put(tableName, new ArrayList<>(writes));
    for (int attempt = 1; attempt <= MAX_BATCH_WRITE_ATTEMPTS; attempt++) {
      Map<String, List<WriteRequest>> request = pending;
      BatchWriteItemResponse response = client.batchWriteItem(b -> b.requestItems(request));
      if (!response.hasUnprocessedItems() || response.unprocessedItems().isEmpty()) {
        return;
      }
      pending = new HashMap<>(response.unprocessedItems());
      if (attempt < MAX_BATCH_WRITE_ATTEMPTS) {
        backOff(attempt);
      }
    }
    int unprocessed = pending.getOrDefault(tableName, List.of()).size();
    throw new RuntimeException(
        "Failed to delete "
            + unprocessed
            + " key(s) after "
            + MAX_BATCH_WRITE_ATTEMPTS
            + " attempts");
  }

  private static RetryOnConcurrencyException concurrentModification(
      Exception cause, PolarisBaseEntity expected) {
    return new RetryOnConcurrencyException(
        cause,
        "Entity '%s' id '%s' concurrently modified; expected entityVersion=%s, grantRecordsVersion=%s",
        expected.getName(),
        expected.getId(),
        expected.getEntityVersion(),
        expected.getGrantRecordsVersion());
  }

  private static UnsupportedOperationException notYetImplemented(String operation) {
    return new UnsupportedOperationException(
        operation + " is not yet implemented by the DynamoDB persistence backend");
  }

  private static Map<String, AttributeValue> key(String pk, String sk) {
    return Map.of(PK, AttributeValue.fromS(pk), SK, AttributeValue.fromS(sk));
  }

  private static AttributeValue numberValue(long value) {
    return AttributeValue.fromN(Long.toString(value));
  }

  private static long number(Map<String, AttributeValue> item, String attribute) {
    AttributeValue value = item.get(attribute);
    return value == null || value.n() == null ? 0L : Long.parseLong(value.n());
  }
}
