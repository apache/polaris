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
package org.apache.polaris.service.catalog.iceberg;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.apache.polaris.service.admin.PolarisAuthzTestBase.SCHEMA;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import jakarta.ws.rs.core.Response;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.rest.requests.CommitTransactionRequest;
import org.apache.iceberg.rest.requests.CreateNamespaceRequest;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.types.Types;
import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.admin.model.Catalog;
import org.apache.polaris.core.admin.model.CatalogProperties;
import org.apache.polaris.core.admin.model.CreateCatalogRequest;
import org.apache.polaris.core.admin.model.FileStorageConfigInfo;
import org.apache.polaris.core.admin.model.StorageConfigInfo;
import org.apache.polaris.core.entity.PolarisBaseEntity;
import org.apache.polaris.core.entity.PolarisEntityId;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.persistence.PolarisMetaStoreManager;
import org.apache.polaris.core.persistence.ResolvedPolarisEntity;
import org.apache.polaris.core.persistence.cache.EntityCache;
import org.apache.polaris.core.persistence.cache.EntityCacheByNameKey;
import org.apache.polaris.core.persistence.cache.EntityCacheLookupResult;
import org.apache.polaris.core.persistence.dao.entity.BaseResult;
import org.apache.polaris.core.persistence.dao.entity.EntitiesResult;
import org.apache.polaris.service.TestServices;
import org.apache.polaris.service.catalog.AccessDelegationMode;
import org.apache.polaris.service.events.EventAttributes;
import org.apache.polaris.service.events.PolarisEvent;
import org.apache.polaris.service.events.PolarisEventType;
import org.apache.polaris.service.events.listeners.InMemoryEventCollector;
import org.apache.polaris.service.idempotency.IdempotencyRequestContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

/**
 * End-to-end coverage of entity-property idempotency for {@code commitTransaction}.
 *
 * <p>A successful transaction stamps the request key onto every table whose metadata changed. A
 * retry that carries the same live key must replay the original success (HTTP 204) without applying
 * the transaction again, including when the first request invalidated its own requirements.
 */
public class EntityIdempotencyCommitTransactionTest {

  private static final String CATALOG = "test-catalog";
  private static final String NAMESPACE = "ns";
  private static final UUID IDEMPOTENCY_KEY =
      UUID.fromString("0190f7f4-21d9-7e8b-9c8a-3c4f0a3e8b21");
  private static final UUID OTHER_KEY = UUID.fromString("0190f7f4-21d9-7e8b-9c8a-3c4f0a3e8b22");

  // SCHEMA uses field IDs 3 and 4; the extra column takes the next unused ID.
  private static final Schema SCHEMA_WITH_EXTRA_COLUMN =
      new Schema(
          required(3, "id", Types.IntegerType.get()),
          required(4, "data", Types.StringType.get()),
          optional(5, "extra", Types.StringType.get()));

  @Test
  void retryWithSameKeyDoesNotReapply(@TempDir Path tmpDir) {
    TestServices services = newServicesWithIdempotency();
    setUpCatalogAndNamespace(services, tmpDir);
    TableIdentifier tableId = newTableId();
    createTable(services, tableId.name());

    CommitTransactionRequest request = setPropertiesRequest(tableId, Map.of("p", "v"));
    commitTransaction(services, request, IDEMPOTENCY_KEY);
    String versionAfterFirst = currentMetadataVersion(services, tableId);
    assertThat(loadTable(services, tableId).tableMetadata().properties()).containsEntry("p", "v");

    commitTransaction(services, request, IDEMPOTENCY_KEY);
    assertThat(currentMetadataVersion(services, tableId)).isEqualTo(versionAfterFirst);
    assertThat(loadTable(services, tableId).tableMetadata().properties()).containsEntry("p", "v");
  }

  @Test
  void retryWithSameKeyDoesNotConflictOnInvalidatedRequirements(@TempDir Path tmpDir) {
    TestServices services = newServicesWithIdempotency();
    setUpCatalogAndNamespace(services, tmpDir);
    TableIdentifier tableId = newTableId();
    createTable(services, tableId.name());

    CommitTransactionRequest request = addSchemaRequest(tableId);
    commitTransaction(services, request, IDEMPOTENCY_KEY);
    String versionAfterFirst = currentMetadataVersion(services, tableId);
    assertThat(loadTable(services, tableId).tableMetadata().currentSchemaId()).isEqualTo(1);

    // The first request was applied, so assert-current-schema-id 0 no longer holds. The resend
    // must replay success instead of returning 409, which tells the client the commit failed.
    assertThatCode(() -> commitTransaction(services, request, IDEMPOTENCY_KEY))
        .doesNotThrowAnyException();
    assertThat(currentMetadataVersion(services, tableId)).isEqualTo(versionAfterFirst);
    assertThat(loadTable(services, tableId).tableMetadata().currentSchemaId()).isEqualTo(1);
  }

  @Test
  void retryOfMultiTableTransactionDoesNotReapply(@TempDir Path tmpDir) {
    TestServices services = newServicesWithIdempotency();
    setUpCatalogAndNamespace(services, tmpDir);
    TableIdentifier tableA = TableIdentifier.of(Namespace.of(NAMESPACE), "tbl_a");
    TableIdentifier tableB = TableIdentifier.of(Namespace.of(NAMESPACE), "tbl_b");
    createTable(services, tableA.name());
    createTable(services, tableB.name());

    CommitTransactionRequest request =
        new CommitTransactionRequest(
            List.of(
                UpdateTableRequest.create(
                    tableA, List.of(), List.of(new MetadataUpdate.SetProperties(Map.of("p", "a")))),
                UpdateTableRequest.create(
                    tableB,
                    List.of(),
                    List.of(new MetadataUpdate.SetProperties(Map.of("p", "b"))))));
    commitTransaction(services, request, IDEMPOTENCY_KEY);
    String versionA = currentMetadataVersion(services, tableA);
    String versionB = currentMetadataVersion(services, tableB);

    commitTransaction(services, request, IDEMPOTENCY_KEY);
    assertThat(currentMetadataVersion(services, tableA)).isEqualTo(versionA);
    assertThat(currentMetadataVersion(services, tableB)).isEqualTo(versionB);
    assertThat(loadTable(services, tableA).tableMetadata().properties()).containsEntry("p", "a");
    assertThat(loadTable(services, tableB).tableMetadata().properties()).containsEntry("p", "b");
  }

  @Test
  void retryAfterNewerUpdateDoesNotUndoNewerState(@TempDir Path tmpDir) {
    TestServices services = newServicesWithIdempotency();
    setUpCatalogAndNamespace(services, tmpDir);
    TableIdentifier tableId = newTableId();
    createTable(services, tableId.name());

    CommitTransactionRequest first = setPropertiesRequest(tableId, Map.of("p", "older"));
    commitTransaction(services, first, IDEMPOTENCY_KEY);
    commitTransaction(services, setPropertiesRequest(tableId, Map.of("p", "newer")), OTHER_KEY);
    String versionAfterNewer = currentMetadataVersion(services, tableId);

    commitTransaction(services, first, IDEMPOTENCY_KEY);
    assertThat(currentMetadataVersion(services, tableId)).isEqualTo(versionAfterNewer);
    assertThat(loadTable(services, tableId).tableMetadata().properties())
        .containsEntry("p", "newer");
  }

  @Test
  void differentKeyIsNotReplayed(@TempDir Path tmpDir) {
    TestServices services = newServicesWithIdempotency();
    setUpCatalogAndNamespace(services, tmpDir);
    TableIdentifier tableId = newTableId();
    createTable(services, tableId.name());

    commitTransaction(
        services, setPropertiesRequest(tableId, Map.of("p", "first")), IDEMPOTENCY_KEY);
    String versionAfterFirst = currentMetadataVersion(services, tableId);

    commitTransaction(services, setPropertiesRequest(tableId, Map.of("p", "second")), OTHER_KEY);
    assertThat(currentMetadataVersion(services, tableId)).isNotEqualTo(versionAfterFirst);
    assertThat(loadTable(services, tableId).tableMetadata().properties())
        .containsEntry("p", "second");
  }

  @Test
  void retryWithoutKeyStillConflictsOnInvalidatedRequirements(@TempDir Path tmpDir) {
    TestServices services = newServicesWithIdempotency();
    setUpCatalogAndNamespace(services, tmpDir);
    TableIdentifier tableId = newTableId();
    createTable(services, tableId.name());

    CommitTransactionRequest request = addSchemaRequest(tableId);
    commitTransaction(services, request, null);

    assertThatThrownBy(() -> commitTransaction(services, request, null))
        .isInstanceOf(CommitFailedException.class)
        .hasMessageContaining("current schema changed");
  }

  @Test
  void genuineConflictWithDifferentKeyStillFails(@TempDir Path tmpDir) {
    TestServices services = newServicesWithIdempotency();
    setUpCatalogAndNamespace(services, tmpDir);
    TableIdentifier tableId = newTableId();
    createTable(services, tableId.name());

    commitTransaction(services, addSchemaRequest(tableId), IDEMPOTENCY_KEY);

    // A different request whose requirements no longer hold is a real conflict, not a replay.
    assertThatThrownBy(() -> commitTransaction(services, addSchemaRequest(tableId), OTHER_KEY))
        .isInstanceOf(CommitFailedException.class)
        .hasMessageContaining("current schema changed");
  }

  @Test
  void expiredKeyIsNotReplayed(@TempDir Path tmpDir) throws InterruptedException {
    TestServices services = newServicesWithIdempotency("PT1S");
    setUpCatalogAndNamespace(services, tmpDir);
    TableIdentifier tableId = newTableId();
    createTable(services, tableId.name());

    CommitTransactionRequest request = setPropertiesRequest(tableId, Map.of("p", "v"));
    commitTransaction(services, request, IDEMPOTENCY_KEY);
    String versionAfterFirst = currentMetadataVersion(services, tableId);

    Thread.sleep(1500);

    commitTransaction(services, request, IDEMPOTENCY_KEY);
    assertThat(currentMetadataVersion(services, tableId)).isNotEqualTo(versionAfterFirst);
  }

  @Test
  void commitFailedAfterSameKeyLandedReplaysSuccess(@TempDir Path tmpDir) {
    AtomicBoolean loseRace = new AtomicBoolean(false);
    AtomicBoolean persistAttempted = new AtomicBoolean(false);
    AtomicReference<TestServices> servicesRef = new AtomicReference<>();
    AtomicReference<CommitTransactionRequest> requestRef = new AtomicReference<>();
    AtomicReference<String> versionAfterWinner = new AtomicReference<>();

    TestServices services =
        newServicesBuilderWithIdempotency(null, false)
            .metaStoreManagerDecorator(msm -> {
              PolarisMetaStoreManager spy = Mockito.spy(msm);
              Mockito.doAnswer(
                      invocation -> {
                        if (loseRace.compareAndSet(true, false)) {
                          persistAttempted.set(true);
                          // Same-key winner lands after this attempt already passed the
                          // pre-commit lookup, then this persist loses the race.
                          commitTransaction(servicesRef.get(), requestRef.get(), IDEMPOTENCY_KEY);
                          versionAfterWinner.set(
                              currentMetadataVersion(
                                  servicesRef.get(),
                                  requestRef.get().tableChanges().getFirst().identifier()));
                          return new EntitiesResult(
                              BaseResult.ReturnStatus.ENTITY_CANNOT_BE_RESOLVED,
                              "simulated concurrent commit");
                        }
                        return invocation.callRealMethod();
                      })
                  .when(spy)
                  .updateEntitiesPropertiesIfNotChanged(Mockito.any(), Mockito.any());
              return spy;
            })
            .build();
    servicesRef.set(services);
    setUpCatalogAndNamespace(services, tmpDir);
    TableIdentifier tableId = newTableId();
    createTable(services, tableId.name());

    CommitTransactionRequest request = addSchemaRequest(tableId);
    requestRef.set(request);
    loseRace.set(true);

    // The losing attempt fails with CommitFailedException after the workspace metastore was
    // swapped in; the catch-block recheck must restore the real manager and replay success.
    assertThatCode(() -> commitTransaction(services, request, IDEMPOTENCY_KEY))
        .doesNotThrowAnyException();
    assertThat(persistAttempted).isTrue();
    assertThat(currentMetadataVersion(services, tableId)).isEqualTo(versionAfterWinner.get());
    assertThat(loadTable(services, tableId).tableMetadata().currentSchemaId()).isEqualTo(1);
  }

  @Test
  void overlappingSameKeySetPropertiesDoesNotCommitTwice(@TempDir Path tmpDir) throws Exception {
    AtomicBoolean armRace = new AtomicBoolean(false);
    AtomicBoolean winnerLanded = new AtomicBoolean(false);
    AtomicBoolean initialLookupResolved = new AtomicBoolean(false);
    AtomicReference<TestServices> servicesRef = new AtomicReference<>();
    AtomicReference<CommitTransactionRequest> requestRef = new AtomicReference<>();
    AtomicReference<String> tableNameRef = new AtomicReference<>();
    AtomicReference<String> versionAfterWinner = new AtomicReference<>();

    TestServices services =
        newServicesBuilderWithIdempotency(null, false)
            .entityCacheDecorator(cache ->
                new RacingEntityCache(
                    cache,
                    armRace,
                    winnerLanded,
                    initialLookupResolved,
                    servicesRef,
                    requestRef,
                    tableNameRef,
                    versionAfterWinner,
                    null))
            .build();
    servicesRef.set(services);
    setUpCatalogAndNamespace(services, tmpDir);
    TableIdentifier tableId = newTableId();
    tableNameRef.set(tableId.name());
    createTable(services, tableId.name());

    CommitTransactionRequest request = setPropertiesRequest(tableId, Map.of("p", "v"));
    requestRef.set(request);
    armRace.set(true);

    // The overlapping duplicate's initial lookup resolved the table before the winner committed.
    // loadTable then sees the winner's state; without a pre-persist recheck, set-properties would
    // write 00002 on top of the winner's 00001.
    assertThatCode(() -> commitTransaction(services, request, IDEMPOTENCY_KEY))
        .doesNotThrowAnyException();
    assertThat(winnerLanded).isTrue();
    assertThat(versionAfterWinner.get()).isNotNull();
    assertThat(currentMetadataVersion(services, tableId)).isEqualTo(versionAfterWinner.get());
    assertThat(loadTable(services, tableId).tableMetadata().properties()).containsEntry("p", "v");
    assertThat(metadataFiles(tmpDir))
        .filteredOn(path -> path.getFileName().toString().startsWith("00002-"))
        .isEmpty();
    assertThat(versionAfterWinner.get()).contains("00001-");
  }

  @Test
  void overlappingSameKeyStagedSnapshotReplaysSuccess(@TempDir Path tmpDir) throws Exception {
    AtomicBoolean armRace = new AtomicBoolean(false);
    AtomicBoolean winnerLanded = new AtomicBoolean(false);
    AtomicBoolean initialLookupResolved = new AtomicBoolean(false);
    AtomicReference<TestServices> servicesRef = new AtomicReference<>();
    AtomicReference<CommitTransactionRequest> requestRef = new AtomicReference<>();
    AtomicReference<String> tableNameRef = new AtomicReference<>();
    AtomicReference<String> versionAfterWinner = new AtomicReference<>();

    TestServices services =
        newServicesBuilderWithIdempotency(null, false)
            .entityCacheDecorator(cache ->
                new RacingEntityCache(
                    cache,
                    armRace,
                    winnerLanded,
                    initialLookupResolved,
                    servicesRef,
                    requestRef,
                    tableNameRef,
                    versionAfterWinner,
                    null))
            .build();
    servicesRef.set(services);
    setUpCatalogAndNamespace(services, tmpDir);
    TableIdentifier tableId = newTableId();
    tableNameRef.set(tableId.name());
    createTable(services, tableId.name());

    CommitTransactionRequest request = stagedSnapshotRequest(services, tableId, 42L);
    requestRef.set(request);
    armRace.set(true);

    // The winner stages snapshot 42 after the duplicate's initial lookup. loadTable then sees
    // that snapshot, and re-applying add-snapshot throws ValidationException rather than
    // CommitFailedException. The catch-block recheck must still replay success.
    assertThatCode(() -> commitTransaction(services, request, IDEMPOTENCY_KEY))
        .doesNotThrowAnyException();
    assertThat(winnerLanded).isTrue();
    assertThat(currentMetadataVersion(services, tableId)).isEqualTo(versionAfterWinner.get());
    assertThat(loadTable(services, tableId).tableMetadata().snapshot(42L)).isNotNull();
    assertThat(metadataFiles(tmpDir))
        .filteredOn(path -> path.getFileName().toString().startsWith("00002-"))
        .isEmpty();
  }

  @Test
  void overlappingSameKeyDropAfterCommitReplaysSuccess(@TempDir Path tmpDir) {
    AtomicBoolean armRace = new AtomicBoolean(false);
    AtomicBoolean winnerLanded = new AtomicBoolean(false);
    AtomicBoolean initialLookupResolved = new AtomicBoolean(false);
    AtomicReference<TestServices> servicesRef = new AtomicReference<>();
    AtomicReference<CommitTransactionRequest> requestRef = new AtomicReference<>();
    AtomicReference<String> tableNameRef = new AtomicReference<>();
    AtomicReference<String> versionAfterWinner = new AtomicReference<>();
    TableIdentifier tableA = TableIdentifier.of(Namespace.of(NAMESPACE), "tbl_a");
    TableIdentifier tableB = TableIdentifier.of(Namespace.of(NAMESPACE), "tbl_b");

    TestServices services =
        newServicesBuilderWithIdempotency(null, false)
            .entityCacheDecorator(cache ->
                new RacingEntityCache(
                    cache,
                    armRace,
                    winnerLanded,
                    initialLookupResolved,
                    servicesRef,
                    requestRef,
                    tableNameRef,
                    versionAfterWinner,
                    () -> {
                      servicesRef.get().idempotencyRequestContext().clearPending();
                      servicesRef
                          .get()
                          .catalogAdapter()
                          .newHandler(servicesRef.get().securityContext(), CATALOG)
                          .dropTableWithoutPurge(tableA);
                    }))
            .build();
    servicesRef.set(services);
    setUpCatalogAndNamespace(services, tmpDir);
    tableNameRef.set(tableA.name());
    createTable(services, tableA.name());
    createTable(services, tableB.name());

    CommitTransactionRequest request =
        new CommitTransactionRequest(
            List.of(
                UpdateTableRequest.create(
                    tableA, List.of(), List.of(new MetadataUpdate.SetProperties(Map.of("p", "a")))),
                UpdateTableRequest.create(
                    tableB,
                    List.of(),
                    List.of(new MetadataUpdate.SetProperties(Map.of("p", "b"))))));
    requestRef.set(request);
    armRace.set(true);

    // The winner commits both tables, then the first table is dropped before the duplicate
    // loads it. loadTable throws NoSuchTableException, but the key is still live on table B.
    assertThatCode(() -> commitTransaction(services, request, IDEMPOTENCY_KEY))
        .doesNotThrowAnyException();
    assertThat(winnerLanded).isTrue();
    assertThat(currentMetadataVersion(services, tableB)).isEqualTo(versionAfterWinner.get());
    assertThat(loadTable(services, tableB).tableMetadata().properties()).containsEntry("p", "b");
  }

  private static final class RacingEntityCache implements EntityCache {
    private final EntityCache delegate;
    private final AtomicBoolean armRace;
    private final AtomicBoolean winnerLanded;
    private final AtomicBoolean initialLookupResolved;
    private final AtomicReference<TestServices> servicesRef;
    private final AtomicReference<CommitTransactionRequest> requestRef;
    private final AtomicReference<String> tableNameRef;
    private final AtomicReference<String> versionAfterWinner;
    private final Runnable afterWinner;

    private RacingEntityCache(
        EntityCache delegate,
        AtomicBoolean armRace,
        AtomicBoolean winnerLanded,
        AtomicBoolean initialLookupResolved,
        AtomicReference<TestServices> servicesRef,
        AtomicReference<CommitTransactionRequest> requestRef,
        AtomicReference<String> tableNameRef,
        AtomicReference<String> versionAfterWinner,
        Runnable afterWinner) {
      this.delegate = delegate;
      this.armRace = armRace;
      this.winnerLanded = winnerLanded;
      this.initialLookupResolved = initialLookupResolved;
      this.servicesRef = servicesRef;
      this.requestRef = requestRef;
      this.tableNameRef = tableNameRef;
      this.versionAfterWinner = versionAfterWinner;
      this.afterWinner = afterWinner;
    }

    @Override
    public void removeCacheEntry(ResolvedPolarisEntity cacheEntry) {
      delegate.removeCacheEntry(cacheEntry);
    }

    @Override
    public ResolvedPolarisEntity getAndRefreshIfNeeded(
        PolarisCallContext callContext,
        PolarisBaseEntity entityToValidate,
        int entityMinVersion,
        int entityGrantRecordsMinVersion) {
      return delegate.getAndRefreshIfNeeded(
          callContext, entityToValidate, entityMinVersion, entityGrantRecordsMinVersion);
    }

    @Override
    public EntityCacheLookupResult getOrLoadEntityById(
        PolarisCallContext callContext,
        long entityCatalogId,
        long entityId,
        PolarisEntityType entityType) {
      return delegate.getOrLoadEntityById(callContext, entityCatalogId, entityId, entityType);
    }

    @Override
    public EntityCacheLookupResult getOrLoadEntityByName(
        PolarisCallContext callContext, EntityCacheByNameKey entityNameKey) {
      EntityCacheLookupResult result = delegate.getOrLoadEntityByName(callContext, entityNameKey);
      boolean tableLookup =
          armRace.get()
              && entityNameKey.getType() == PolarisEntityType.TABLE_LIKE
              && tableNameRef.get() != null
              && tableNameRef.get().equals(entityNameKey.getName());
      if (tableLookup && calledFromInitialIdempotencyLookup() && !winnerLanded.get()) {
        // Return the pre-commit entity so the initial lookup misses the key. The winner lands on
        // the next table lookup, which is loadTable.
        initialLookupResolved.set(true);
        return result;
      }
      if (tableLookup && initialLookupResolved.get() && winnerLanded.compareAndSet(false, true)) {
        commitTransaction(servicesRef.get(), requestRef.get(), IDEMPOTENCY_KEY);
        versionAfterWinner.set(
            currentMetadataVersion(
                servicesRef.get(),
                requestRef.get().tableChanges().stream()
                    .map(UpdateTableRequest::identifier)
                    .filter(identifier -> !identifier.name().equals(tableNameRef.get()))
                    .findFirst()
                    .orElse(requestRef.get().tableChanges().getFirst().identifier())));
        if (afterWinner != null) {
          afterWinner.run();
        }
      }
      if (winnerLanded.get() && result != null && result.cacheEntry() != null) {
        // The nested winner commit can leave this request's cache holding the pre-commit entity.
        // Drop it and reload so loadTable observes the winner's committed state.
        delegate.removeCacheEntry(result.cacheEntry());
        result = delegate.getOrLoadEntityByName(callContext, entityNameKey);
      }
      return result;
    }

    @Override
    public List<EntityCacheLookupResult> getOrLoadResolvedEntities(
        PolarisCallContext callCtx, PolarisEntityType entityType, List<PolarisEntityId> entityIds) {
      return delegate.getOrLoadResolvedEntities(callCtx, entityType, entityIds);
    }

    private static boolean calledFromInitialIdempotencyLookup() {
      for (StackTraceElement frame : Thread.currentThread().getStackTrace()) {
        if ("replayCommitTransactionIfKeyLive".equals(frame.getMethodName())) {
          return true;
        }
      }
      return false;
    }
  }

  private static Set<Path> metadataFiles(Path directory) throws Exception {
    try (Stream<Path> files = Files.walk(directory)) {
      return files.filter(p -> p.toString().endsWith(".metadata.json")).collect(Collectors.toSet());
    }
  }

  @Test
  void retryAfterDroppingOneTableStillReplays(@TempDir Path tmpDir) {
    TestServices services = newServicesWithIdempotency(null, true);
    setUpCatalogAndNamespace(services, tmpDir);
    TableIdentifier tableA = TableIdentifier.of(Namespace.of(NAMESPACE), "tbl_a");
    TableIdentifier tableB = TableIdentifier.of(Namespace.of(NAMESPACE), "tbl_b");
    createTable(services, tableA.name());
    createTable(services, tableB.name());

    CommitTransactionRequest request =
        new CommitTransactionRequest(
            List.of(
                UpdateTableRequest.create(
                    tableA, List.of(), List.of(new MetadataUpdate.SetProperties(Map.of("p", "a")))),
                UpdateTableRequest.create(
                    tableB,
                    List.of(),
                    List.of(new MetadataUpdate.SetProperties(Map.of("p", "b"))))));
    commitTransaction(services, request, IDEMPOTENCY_KEY);
    String versionB = currentMetadataVersion(services, tableB);

    services.idempotencyRequestContext().clearPending();
    services
        .catalogAdapter()
        .newHandler(services.securityContext(), CATALOG)
        .dropTableWithoutPurge(tableA);

    assertThatCode(() -> commitTransaction(services, request, IDEMPOTENCY_KEY))
        .doesNotThrowAnyException();
    assertThat(currentMetadataVersion(services, tableB)).isEqualTo(versionB);
    assertThat(loadTable(services, tableB).tableMetadata().properties()).containsEntry("p", "b");

    try (Response replay = commitTransactionOverRest(services, request, IDEMPOTENCY_KEY)) {
      assertThat(replay.getStatus()).isEqualTo(Response.Status.NO_CONTENT.getStatusCode());
    }
    assertThat(currentMetadataVersion(services, tableB)).isEqualTo(versionB);

    InMemoryEventCollector events = (InMemoryEventCollector) services.polarisEventDispatcher();
    PolarisEvent afterUpdate = events.getLatest(PolarisEventType.AFTER_UPDATE_TABLE);
    assertThat(afterUpdate.attributes().getRequired(EventAttributes.TABLE_NAME))
        .isEqualTo(tableB.name());
    assertThat(afterUpdate.attributes().getRequired(EventAttributes.TABLE_METADATA).properties())
        .containsEntry("p", "b");
  }

  @Test
  void retryAfterDropWithoutLiveKeyStillNotFound(@TempDir Path tmpDir) {
    TestServices services = newServicesWithIdempotency();
    setUpCatalogAndNamespace(services, tmpDir);
    TableIdentifier tableA = TableIdentifier.of(Namespace.of(NAMESPACE), "tbl_a");
    TableIdentifier tableB = TableIdentifier.of(Namespace.of(NAMESPACE), "tbl_b");
    createTable(services, tableA.name());
    createTable(services, tableB.name());

    CommitTransactionRequest request =
        new CommitTransactionRequest(
            List.of(
                UpdateTableRequest.create(
                    tableA, List.of(), List.of(new MetadataUpdate.SetProperties(Map.of("p", "a")))),
                UpdateTableRequest.create(
                    tableB,
                    List.of(),
                    List.of(new MetadataUpdate.SetProperties(Map.of("p", "b"))))));
    commitTransaction(services, request, IDEMPOTENCY_KEY);

    services.idempotencyRequestContext().clearPending();
    services
        .catalogAdapter()
        .newHandler(services.securityContext(), CATALOG)
        .dropTableWithoutPurge(tableA);

    assertThatThrownBy(() -> commitTransaction(services, request, OTHER_KEY))
        .isInstanceOf(NoSuchTableException.class)
        .hasMessageContaining(tableA.name());
  }

  @Test
  void restRetryWithSameKeyReturnsNoContent(@TempDir Path tmpDir) {
    TestServices services = newServicesWithIdempotency(null, true);
    setUpCatalogAndNamespace(services, tmpDir);
    TableIdentifier tableId = newTableId();
    createTable(services, tableId.name());

    CommitTransactionRequest request = addSchemaRequest(tableId);
    try (Response first = commitTransactionOverRest(services, request, IDEMPOTENCY_KEY)) {
      assertThat(first.getStatus()).isEqualTo(Response.Status.NO_CONTENT.getStatusCode());
    }
    String versionAfterFirst = currentMetadataVersion(services, tableId);

    try (Response replay = commitTransactionOverRest(services, request, IDEMPOTENCY_KEY)) {
      assertThat(replay.getStatus()).isEqualTo(Response.Status.NO_CONTENT.getStatusCode());
    }
    assertThat(currentMetadataVersion(services, tableId)).isEqualTo(versionAfterFirst);

    InMemoryEventCollector events = (InMemoryEventCollector) services.polarisEventDispatcher();
    PolarisEvent afterUpdate = events.getLatest(PolarisEventType.AFTER_UPDATE_TABLE);
    assertThat(afterUpdate.attributes().getRequired(EventAttributes.TABLE_NAME))
        .isEqualTo(tableId.name());
    assertThat(
            afterUpdate.attributes().getRequired(EventAttributes.TABLE_METADATA).currentSchemaId())
        .isEqualTo(1);
  }

  private static TableIdentifier newTableId() {
    return TableIdentifier.of(Namespace.of(NAMESPACE), "tbl_" + UUID.randomUUID());
  }

  private static CommitTransactionRequest setPropertiesRequest(
      TableIdentifier tableId, Map<String, String> properties) {
    return new CommitTransactionRequest(
        List.of(
            UpdateTableRequest.create(
                tableId, List.of(), List.of(new MetadataUpdate.SetProperties(properties)))));
  }

  private static CommitTransactionRequest stagedSnapshotRequest(
      TestServices services, TableIdentifier tableId, long snapshotId) {
    LoadTableResponse loaded = loadTable(services, tableId);
    String metadataLocation = loaded.tableMetadata().metadataFileLocation();
    String metadataDir = metadataLocation.substring(0, metadataLocation.lastIndexOf('/'));
    Snapshot snapshot =
        new StagedSnapshot(snapshotId, metadataDir + "/snap-" + snapshotId + ".avro");
    return new CommitTransactionRequest(
        List.of(
            UpdateTableRequest.create(
                tableId,
                List.of(new UpdateRequirement.AssertTableUUID(loaded.tableMetadata().uuid())),
                List.of(new MetadataUpdate.AddSnapshot(snapshot)))));
  }

  @SuppressWarnings("deprecation")
  private record StagedSnapshot(long snapshotId, String manifestListLocation) implements Snapshot {
    @Override
    public long sequenceNumber() {
      return 1L;
    }

    @Override
    public Long parentId() {
      return null;
    }

    @Override
    public long timestampMillis() {
      return 1L;
    }

    @Override
    public List<ManifestFile> allManifests(FileIO io) {
      return List.of();
    }

    @Override
    public List<ManifestFile> dataManifests(FileIO io) {
      return List.of();
    }

    @Override
    public List<ManifestFile> deleteManifests(FileIO io) {
      return List.of();
    }

    @Override
    public String operation() {
      return "append";
    }

    @Override
    public Map<String, String> summary() {
      return Map.of();
    }

    @Override
    public Iterable<DataFile> addedDataFiles(FileIO io) {
      return List.of();
    }

    @Override
    public Iterable<DataFile> removedDataFiles(FileIO io) {
      return List.of();
    }
  }

  private static CommitTransactionRequest addSchemaRequest(TableIdentifier tableId) {
    return new CommitTransactionRequest(
        List.of(
            UpdateTableRequest.create(
                tableId,
                List.of(new UpdateRequirement.AssertCurrentSchemaID(0)),
                List.of(
                    new MetadataUpdate.AddSchema(SCHEMA_WITH_EXTRA_COLUMN),
                    new MetadataUpdate.SetCurrentSchema(-1)))));
  }

  private static void commitTransaction(
      TestServices services, CommitTransactionRequest request, UUID key) {
    prepareIdempotencyContext(services, key);
    services
        .catalogAdapter()
        .newHandler(services.securityContext(), CATALOG)
        .commitTransaction(request);
  }

  private static Response commitTransactionOverRest(
      TestServices services, CommitTransactionRequest request, UUID key) {
    prepareIdempotencyContext(services, key);
    return services
        .restApi()
        .commitTransaction(
            CATALOG, request, key, services.realmContext(), services.securityContext());
  }

  private static void prepareIdempotencyContext(TestServices services, UUID key) {
    // Each call models a distinct HTTP request. In production every request gets a fresh
    // @RequestScoped IdempotencyRequestContext populated by IdempotencyKeyFilter; this direct-call
    // harness bypasses the filter chain, so reset the shared context and populate it here.
    IdempotencyRequestContext context = services.idempotencyRequestContext();
    context.clearPending();
    if (key != null) {
      context.setPendingKey(key);
    }
  }

  private static LoadTableResponse loadTable(TestServices services, TableIdentifier tableId) {
    services.idempotencyRequestContext().clearPending();
    return services
        .catalogAdapter()
        .newHandler(services.securityContext(), CATALOG)
        .loadTable(
            tableId, "all", null, EnumSet.noneOf(AccessDelegationMode.class), Optional.empty())
        .get();
  }

  private static String currentMetadataVersion(TestServices services, TableIdentifier tableId) {
    return loadTable(services, tableId).tableMetadata().metadataFileLocation();
  }

  private static void createTable(TestServices services, String tableName) {
    services.idempotencyRequestContext().clearPending();
    CreateTableRequest request =
        CreateTableRequest.builder().withName(tableName).withSchema(SCHEMA).build();
    try (Response response =
        services
            .restApi()
            .createTable(
                CATALOG,
                NAMESPACE,
                request,
                null,
                null,
                services.realmContext(),
                services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
    }
  }

  private static TestServices newServicesWithIdempotency() {
    return newServicesWithIdempotency(null, false);
  }

  private static TestServices newServicesWithIdempotency(String ttl) {
    return newServicesWithIdempotency(ttl, false);
  }

  private static TestServices newServicesWithIdempotency(String ttl, boolean withEventDelegator) {
    return newServicesBuilderWithIdempotency(ttl, withEventDelegator).build();
  }

  private static TestServices.Builder newServicesBuilderWithIdempotency(
      String ttl, boolean withEventDelegator) {
    Map<String, Object> config = new HashMap<>();
    config.put("ALLOW_INSECURE_STORAGE_TYPES", "true");
    config.put("SUPPORTED_CATALOG_STORAGE_TYPES", List.of("FILE"));
    config.put("ALLOW_NAMESPACE_CUSTOM_LOCATION", "true");
    config.put("polaris.idempotency.enabled", "true");
    if (ttl != null) {
      config.put("polaris.idempotency.ttl", ttl);
    }
    return TestServices.builder().config(config).withEventDelegator(withEventDelegator);
  }

  private static void setUpCatalogAndNamespace(TestServices services, Path tmpDir) {
    String catalogLocation = tmpDir.resolve(CATALOG).toAbsolutePath().toUri().toString();
    createCatalog(services, catalogLocation);
    createNamespace(services, catalogLocation + "/" + NAMESPACE);
  }

  private static void createCatalog(TestServices services, String catalogLocation) {
    StorageConfigInfo storageConfig =
        FileStorageConfigInfo.builder()
            .setStorageType(StorageConfigInfo.StorageTypeEnum.FILE)
            .setAllowedLocations(List.of(catalogLocation))
            .build();
    Catalog catalogObject =
        new Catalog(
            Catalog.TypeEnum.INTERNAL,
            CATALOG,
            CatalogProperties.builder()
                .setDefaultBaseLocation(String.format("%s/%s", catalogLocation, CATALOG))
                .build(),
            1725487592064L,
            1725487592064L,
            1,
            storageConfig);
    try (Response response =
        services
            .catalogsApi()
            .createCatalog(
                new CreateCatalogRequest(catalogObject),
                services.realmContext(),
                services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.CREATED.getStatusCode());
    }
  }

  private static void createNamespace(TestServices services, String location) {
    Map<String, String> properties = new HashMap<>();
    properties.put("location", location);
    CreateNamespaceRequest request =
        CreateNamespaceRequest.builder()
            .withNamespace(Namespace.of(NAMESPACE))
            .setProperties(properties)
            .build();
    try (Response response =
        services
            .restApi()
            .createNamespace(
                CATALOG, request, null, services.realmContext(), services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
    }
  }
}
