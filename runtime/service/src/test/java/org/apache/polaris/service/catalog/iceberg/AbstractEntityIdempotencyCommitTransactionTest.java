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

import static org.apache.polaris.service.admin.PolarisAuthzTestBase.SCHEMA;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import jakarta.ws.rs.core.Response;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SnapshotParser;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.rest.requests.CommitTransactionRequest;
import org.apache.iceberg.rest.requests.CreateNamespaceRequest;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.ImmutableRegisterTableRequest;
import org.apache.iceberg.rest.requests.RenameTableRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.types.Types;
import org.apache.polaris.core.admin.model.Catalog;
import org.apache.polaris.core.admin.model.CatalogProperties;
import org.apache.polaris.core.admin.model.CreateCatalogRequest;
import org.apache.polaris.core.admin.model.FileStorageConfigInfo;
import org.apache.polaris.core.admin.model.StorageConfigInfo;
import org.apache.polaris.core.auth.AuthorizationDecision;
import org.apache.polaris.core.auth.AuthorizationRequest;
import org.apache.polaris.core.auth.AuthorizationState;
import org.apache.polaris.core.auth.PolarisAuthorizer;
import org.apache.polaris.core.persistence.MetaStoreManagerFactory;
import org.apache.polaris.core.persistence.PolarisMetaStoreManager;
import org.apache.polaris.service.TestServices;
import org.apache.polaris.service.catalog.AccessDelegationMode;
import org.apache.polaris.service.catalog.io.MeasuredFileIOFactory;
import org.apache.polaris.service.events.EventAttributes;
import org.apache.polaris.service.events.PolarisEventType;
import org.apache.polaris.service.events.listeners.InMemoryEventCollector;
import org.apache.polaris.service.idempotency.IdempotencyRequestContext;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.AdditionalAnswers;
import org.mockito.Mockito;
import org.threeten.extra.MutableClock;

/**
 * Entity-property idempotency for {@code commitTransaction}: a retry whose {@code Idempotency-Key}
 * was already committed succeeds without applying the transaction again, whether it is sent after
 * the first request or overlaps it.
 *
 * <p>Every request uses its own {@link TestServices}, and so its own persistence session, on shared
 * data.
 */
abstract class AbstractEntityIdempotencyCommitTransactionTest {

  private static final String CATALOG = "test-catalog";
  private static final Namespace NAMESPACE = Namespace.of("ns");
  static final TableIdentifier TABLE = TableIdentifier.of(NAMESPACE, "tbl");
  static final TableIdentifier OTHER_TABLE = TableIdentifier.of(NAMESPACE, "other");
  static final UUID KEY = UUID.fromString("0190f7f4-21d9-7e8b-9c8a-3c4f0a3e8b21");
  private static final UUID OTHER_KEY = UUID.fromString("0190f7f4-21d9-7e8b-9c8a-3c4f0a3e8b22");

  @TempDir private Path tempDir;

  private String realm;
  private MetaStoreManagerFactory metaStoreManagerFactory;

  /** Returns the persistence under test, with {@code realm} bootstrapped. */
  protected abstract MetaStoreManagerFactory createMetaStoreManagerFactory(String realm);

  /** What the transaction does to each table, and how a retry goes wrong without the key. */
  enum Change {
    /** The retry is applied again. */
    SET_PROPERTIES(metadata -> List.of(), metadata -> setProperties(Map.of("p", "v"))),
    /** The retry fails with 409, because the first request has changed the current schema. */
    ADD_SCHEMA(
        metadata -> List.of(new UpdateRequirement.AssertCurrentSchemaID(0)),
        metadata ->
            List.of(
                new MetadataUpdate.AddSchema(
                    new Schema(
                        Types.NestedField.required(3, "id", Types.IntegerType.get()),
                        Types.NestedField.required(4, "data", Types.StringType.get()),
                        Types.NestedField.optional(5, "extra", Types.StringType.get()))),
                new MetadataUpdate.SetCurrentSchema(-1))),
    /** The retry fails with 400: its requirements hold, but the snapshot already exists. */
    STAGE_SNAPSHOT(
        metadata -> List.of(new UpdateRequirement.AssertTableUUID(metadata.uuid())),
        metadata ->
            List.of(
                new MetadataUpdate.AddSnapshot(
                    SnapshotParser.fromJson(
                        """
                        {"snapshot-id": 42, "sequence-number": 1, "timestamp-ms": %d,
                         "summary": {"operation": "append"}, "schema-id": 0,
                         "manifest-list": "%s/metadata/snap-42.avro"}
                        """
                            .formatted(metadata.lastUpdatedMillis(), metadata.location())))));

    private final Function<TableMetadata, List<UpdateRequirement>> requirements;
    private final Function<TableMetadata, List<MetadataUpdate>> updates;

    Change(
        Function<TableMetadata, List<UpdateRequirement>> requirements,
        Function<TableMetadata, List<MetadataUpdate>> updates) {
      this.requirements = requirements;
      this.updates = updates;
    }
  }

  @BeforeEach
  void setUp() {
    realm = "realm-" + UUID.randomUUID();
    metaStoreManagerFactory = createMetaStoreManagerFactory(realm);
    createCatalog(CATALOG, Catalog.TypeEnum.INTERNAL);
    createNamespace(CATALOG);
    createTable(TABLE);
    createTable(OTHER_TABLE);
  }

  @ParameterizedTest
  @EnumSource
  void retryIsNotAppliedAgain(Change change) {
    CommitTransactionRequest request = transaction(change, TABLE, OTHER_TABLE);
    commit(newRequest(), request, KEY);
    Set<Path> committed = metadataFiles();

    commit(newRequest(), request, KEY);

    assertThat(metadataFiles()).isEqualTo(committed);
  }

  @ParameterizedTest
  @EnumSource
  void overlappingRetryIsNotAppliedAgain(Change change) {
    FirstRequest first = new FirstRequest(transaction(change, TABLE, OTHER_TABLE));

    commit(newRequestWithHookAfterAuthorization(first), first.request, KEY);

    first.assertRetryLeftNoTrace();
  }

  @ParameterizedTest
  @EnumSource
  void overlappingRetryThatLosesCompareAndSetIsNotAppliedAgain(Change change) {
    FirstRequest first = new FirstRequest(transaction(change, TABLE, OTHER_TABLE));

    commit(newRequestWithHookBeforePersist(first), first.request, KEY);

    first.assertRetryLeftNoTrace();
  }

  @Test
  void overlappingRetryWhoseRequirementOnlyHeldForTheFirstRequest() {
    // Schema 1 is current when the retry starts. Another writer goes back to schema 0, and then the
    // first request commits.
    commit(newRequest(), transaction(Change.ADD_SCHEMA, TABLE), null);
    FirstRequest first =
        new FirstRequest(
            () -> commit(newRequest(), update(TABLE, new MetadataUpdate.SetCurrentSchema(0)), null),
            new CommitTransactionRequest(
                List.of(
                    UpdateTableRequest.create(
                        TABLE,
                        List.of(new UpdateRequirement.AssertCurrentSchemaID(0)),
                        setProperties(Map.of("p", "v"))))),
            () -> {});
    TestServices retry = newRequestWithHookAfterAuthorization(first);

    commit(retry, first.request, KEY);

    first.assertRetryLeftNoTrace();
    // The event shows the committed transaction, not the state in which the retry started.
    assertThat(tablesInUpdateEvents(retry)).containsOnlyKeys(TABLE);
    assertThat(tablesInUpdateEvents(retry).get(TABLE).properties()).containsEntry("p", "v");
  }

  @Test
  void overlappingRetryWhoseMetadataFileWasDeleted() {
    commit(
        newRequest(),
        update(
            TABLE,
            new MetadataUpdate.SetProperties(
                Map.of(
                    TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED,
                    "true",
                    TableProperties.METADATA_PREVIOUS_VERSIONS_MAX,
                    "1"))),
        null);
    FirstRequest first =
        new FirstRequest(
            () -> {},
            transaction(Change.SET_PROPERTIES, TABLE),
            () -> commit(newRequest(), update(TABLE, property("other", "v")), null));

    commit(newRequestWithHookAfterAuthorization(first), first.request, KEY);

    first.assertRetryLeftNoTrace();
  }

  @Test
  void overlappingRetryAfterOneTableWasDropped() {
    FirstRequest first =
        new FirstRequest(
            () -> {},
            transaction(Change.SET_PROPERTIES, OTHER_TABLE, TABLE),
            () -> dropTable(OTHER_TABLE));
    TestServices retry = newRequestWithHookAfterAuthorization(first);

    commit(retry, first.request, KEY);

    first.assertRetryLeftNoTrace();
    assertThat(tablesInUpdateEvents(retry)).containsOnlyKeys(TABLE);
  }

  @Test
  void retryAfterOneTableWasDropped() {
    CommitTransactionRequest request = transaction(Change.SET_PROPERTIES, OTHER_TABLE, TABLE);
    commit(newRequest(), request, KEY);
    dropTable(OTHER_TABLE);
    Set<Path> committed = metadataFiles();
    TestServices retry = newRequest();

    commit(retry, request, KEY);

    assertThat(metadataFiles()).isEqualTo(committed);
    assertThat(tablesInUpdateEvents(retry)).containsOnlyKeys(TABLE);
  }

  @Test
  void retryAfterOneTableWasRenamed() {
    CommitTransactionRequest request = transaction(Change.SET_PROPERTIES, OTHER_TABLE, TABLE);
    commit(newRequest(), request, KEY);
    asHandler(
        newRequest(),
        handler ->
            handler.renameTable(
                RenameTableRequest.builder()
                    .withSource(OTHER_TABLE)
                    .withDestination(TableIdentifier.of(NAMESPACE, "renamed"))
                    .build()));
    Set<Path> committed = metadataFiles();

    commit(newRequest(), request, KEY);

    assertThat(metadataFiles()).isEqualTo(committed);
  }

  @Test
  void retryAfterOneTableWasRecreated() {
    CommitTransactionRequest request = transaction(Change.SET_PROPERTIES, OTHER_TABLE, TABLE);
    commit(newRequest(), request, KEY);
    dropTable(OTHER_TABLE);
    createTable(OTHER_TABLE);
    Set<Path> committed = metadataFiles();
    TestServices retry = newRequest();

    commit(retry, request, KEY);

    // The new table comes first and does not carry the key, but the retry must not even prepare an
    // update for it.
    assertThat(fileIO(retry).getNumOutputFiles()).isZero();
    assertThat(metadataFiles()).isEqualTo(committed);
    assertThat(load(OTHER_TABLE).properties()).doesNotContainKey("p");
  }

  @Test
  void overlappingRetryThatHasAlreadyWrittenMetadataOfTheFirstTable() {
    FirstRequest first = new FirstRequest(transaction(Change.SET_PROPERTIES, TABLE, OTHER_TABLE));
    TestServices retry =
        withHookOnFirstMetadataWrite(requestBuilder(), first, new ArrayList<>()).build();

    commit(retry, first.request, KEY);

    first.assertRetryLeftNoTrace();
    assertThat(tablesInUpdateEvents(retry)).containsOnlyKeys(TABLE, OTHER_TABLE);
  }

  @Test
  void keyThatExpiresDuringTheRequestIsRecognized() {
    MutableClock clock = MutableClock.of(Instant.now(), ZoneOffset.UTC);
    FirstRequest first =
        new FirstRequest(
            () -> {},
            transaction(Change.SET_PROPERTIES, TABLE),
            () -> clock.add(Duration.ofMinutes(10)));

    commit(
        requestBuilder().clock(clock).authorizer(authorizerWithHook(first)).build(),
        first.request,
        KEY);

    first.assertRetryLeftNoTrace();
  }

  @Test
  void recognizedRetrySucceedsWithoutAnotherPersistenceSession() {
    CommitTransactionRequest request = transaction(Change.SET_PROPERTIES, TABLE, OTHER_TABLE);
    commit(newRequest(), request, KEY);
    AtomicBoolean noNewSessions = new AtomicBoolean();
    TestServices retry = withoutNewSessionsWhen(noNewSessions, requestBuilder()).build();
    noNewSessions.set(true);

    commit(retry, request, KEY);

    assertThat(tablesInUpdateEvents(retry)).containsOnlyKeys(TABLE, OTHER_TABLE);
  }

  @Test
  void recognizedRetrySucceedsIfATableCannotBeLoaded() throws IOException {
    CommitTransactionRequest request = transaction(Change.SET_PROPERTIES, TABLE, OTHER_TABLE);
    commit(newRequest(), request, KEY);
    Files.delete(Path.of(URI.create(load(TABLE).metadataFileLocation())));
    TestServices retry = newRequest();

    commit(retry, request, KEY);

    assertThat(tablesInUpdateEvents(retry)).containsOnlyKeys(OTHER_TABLE);
  }

  @Test
  void missingTablesAreNotFoundWithoutAnotherPersistenceSession() {
    CommitTransactionRequest request = transaction(Change.SET_PROPERTIES, TABLE, OTHER_TABLE);
    dropTable(TABLE);
    dropTable(OTHER_TABLE);
    AtomicBoolean noNewSessions = new AtomicBoolean();
    TestServices services = withoutNewSessionsWhen(noNewSessions, requestBuilder()).build();
    noNewSessions.set(true);

    assertThatThrownBy(() -> commit(services, request, KEY))
        .isInstanceOf(NoSuchTableException.class);
  }

  @Test
  void retryWithDuplicateTableAuthorizesTheRemainingTableOnce() {
    CommitTransactionRequest request =
        transaction(Change.SET_PROPERTIES, OTHER_TABLE, TABLE, TABLE);
    commit(newRequest(), request, KEY);
    dropTable(OTHER_TABLE);
    AtomicReference<AuthorizationRequest> authorized = new AtomicReference<>();

    commit(requestBuilder().authorizer(recordingAuthorizer(authorized)).build(), request, KEY);

    assertThat(authorized.get().intents()).hasSize(1);
  }

  @Test
  void missingTableIsNotFoundWithoutLiveKey() {
    CommitTransactionRequest request = transaction(Change.SET_PROPERTIES, OTHER_TABLE, TABLE);
    commit(newRequest(), request, KEY);
    dropTable(OTHER_TABLE);

    assertThatThrownBy(() -> commit(newRequest(), request, OTHER_KEY))
        .isInstanceOf(NoSuchTableException.class);
    assertThatThrownBy(() -> commit(newRequest(), request, null))
        .isInstanceOf(NoSuchTableException.class);

    // No table that carries the key is left.
    dropTable(TABLE);
    assertThatThrownBy(() -> commit(newRequest(), request, KEY))
        .isInstanceOf(NoSuchTableException.class);
  }

  @Test
  void keyOfRegisteredTableDoesNotMakeTransactionsOnStaticFacadeSucceed() {
    String facade = "facade";
    createCatalog(facade, Catalog.TypeEnum.EXTERNAL);
    createNamespace(facade);
    String metadataLocation = load(TABLE).metadataFileLocation();
    // Tables can be registered in a static facade, but transactions cannot change them.
    TestServices register = newRequest();
    register.idempotencyRequestContext().setPendingKey(KEY);
    asHandler(
        register,
        facade,
        handler ->
            handler.registerTable(
                NAMESPACE,
                ImmutableRegisterTableRequest.builder()
                    .name(TABLE.name())
                    .metadataLocation(metadataLocation)
                    .build(),
                EnumSet.noneOf(AccessDelegationMode.class),
                Optional.empty()));
    TestServices services = newRequest();
    services.idempotencyRequestContext().setPendingKey(KEY);
    CommitTransactionRequest registered = transaction(Change.SET_PROPERTIES, TABLE);
    CommitTransactionRequest withMissing = transaction(Change.SET_PROPERTIES, OTHER_TABLE, TABLE);

    assertThatThrownBy(
            () -> asHandler(services, facade, handler -> handler.commitTransaction(registered)))
        .isInstanceOf(BadRequestException.class);
    assertThatThrownBy(
            () -> asHandler(services, facade, handler -> handler.commitTransaction(withMissing)))
        .isInstanceOf(NoSuchTableException.class);
  }

  @Test
  void retryAfterOneTableWasDroppedNeedsPrivilegesOnTheOther() {
    CommitTransactionRequest request = transaction(Change.SET_PROPERTIES, OTHER_TABLE, TABLE);
    commit(newRequest(), request, KEY);
    dropTable(OTHER_TABLE);
    TestServices retry =
        requestBuilder().authorizer(authorizer(() -> AuthorizationDecision.deny("denied"))).build();

    assertThatThrownBy(() -> commit(retry, request, KEY)).isInstanceOf(ForbiddenException.class);
  }

  @Test
  void retryReportsCurrentMetadataInEvents() {
    CommitTransactionRequest request = transaction(Change.SET_PROPERTIES, TABLE, OTHER_TABLE);
    commit(newRequest(), request, KEY);
    commit(newRequest(), update(TABLE, property("p", "newer")), null);
    TestServices retry = newRequest();

    commit(retry, request, KEY);

    Map<TableIdentifier, TableMetadata> tables = tablesInUpdateEvents(retry);
    assertThat(tables).containsOnlyKeys(TABLE, OTHER_TABLE);
    assertThat(tables.get(TABLE).properties()).containsEntry("p", "newer");
    assertThat(tables.get(OTHER_TABLE).properties()).containsEntry("p", "v");
  }

  @Test
  void requestsWithoutTheSameKeyAreApplied() {
    CommitTransactionRequest request = transaction(Change.SET_PROPERTIES, TABLE);
    commit(newRequest(), request, KEY);
    int committed = metadataFiles().size();

    commit(newRequest(), request, null);
    assertThat(metadataFiles()).hasSize(committed + 1);

    commit(newRequest(), request, OTHER_KEY);
    assertThat(metadataFiles()).hasSize(committed + 2);
  }

  @Test
  void expiredKeyIsNotRecognized() {
    CommitTransactionRequest request = transaction(Change.ADD_SCHEMA, TABLE);
    commit(newRequest(), request, KEY);
    TestServices lateRetry =
        requestBuilder().clock(Clock.offset(Clock.systemUTC(), Duration.ofMinutes(10))).build();

    assertThatThrownBy(() -> commit(lateRetry, request, KEY))
        .isInstanceOf(CommitFailedException.class);
  }

  @Test
  void conflictIsNotReportedIfTheKeyCannotBeLookedUp() {
    CommitTransactionRequest request = transaction(Change.SET_PROPERTIES, TABLE);
    AtomicBoolean noNewSessions = new AtomicBoolean();
    TestServices retry =
        withoutNewSessionsWhen(
                noNewSessions,
                withHookBeforePersist(
                    requestBuilder(),
                    () -> {
                      commit(newRequest(), request, KEY);
                      noNewSessions.set(true);
                    }))
            .build();

    // The transaction is committed, so the client must not take it for failed.
    assertThatThrownBy(() -> commit(retry, request, KEY))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("no new session expected");
  }

  @Test
  void conflictWithAnotherRequestStillFails() {
    AtomicBoolean otherCommitted = new AtomicBoolean();
    TestServices loser =
        newRequestWithHookBeforePersist(() -> {
          commit(newRequest(), update(TABLE, property("other", "v")), OTHER_KEY);
          otherCommitted.set(true);
        });
    int before = metadataFiles().size();

    assertThatThrownBy(
            () -> commit(loser, transaction(Change.SET_PROPERTIES, OTHER_TABLE, TABLE), KEY))
        .isInstanceOf(CommitFailedException.class);

    assertThat(otherCommitted).isTrue();
    assertThat(metadataFiles()).hasSize(before + 1);
    assertThat(load(OTHER_TABLE).properties()).doesNotContainKey("p");
  }

  /** Commits the first request in the middle of its retry, optionally between other changes. */
  final class FirstRequest implements Runnable {
    private final Runnable before;
    final CommitTransactionRequest request;
    private final Runnable after;
    private final Set<Path> initialFiles = metadataFiles();
    private Set<Path> committed;

    FirstRequest(CommitTransactionRequest request) {
      this(() -> {}, request, () -> {});
    }

    FirstRequest(Runnable before, CommitTransactionRequest request, Runnable after) {
      this.before = before;
      this.request = request;
      this.after = after;
    }

    @Override
    public void run() {
      Set<Path> filesOfRetry = metadataFiles();
      before.run();
      Set<Path> beforeCommit = metadataFiles();
      commit(newRequest(), request, KEY);
      assertThat(metadataFiles()).isNotEqualTo(beforeCommit);
      after.run();
      committed = metadataFiles();
      // What the retry has written up to now must be gone in the end.
      filesOfRetry.removeAll(initialFiles);
      committed.removeAll(filesOfRetry);
    }

    void assertRetryLeftNoTrace() {
      assertThat(committed).as("files after the first request").isNotNull();
      assertThat(metadataFiles()).isEqualTo(committed);
    }
  }

  TestServices.Builder requestBuilder() {
    return TestServices.builder()
        .realmContext(() -> realm)
        .metaStoreManagerFactory(metaStoreManagerFactory)
        .withEventDelegator(true)
        .config(
            Map.of(
                "ALLOW_INSECURE_STORAGE_TYPES",
                "true",
                "SUPPORTED_CATALOG_STORAGE_TYPES",
                List.of("FILE"),
                "polaris.idempotency.enabled",
                "true",
                "polaris.idempotency.ttl",
                "PT5M",
                "ALLOW_OVERLAPPING_CATALOG_URLS",
                "true"));
  }

  private TestServices newRequest() {
    return requestBuilder().build();
  }

  /** The hook runs when the tables are resolved and authorized, but not loaded yet. */
  private TestServices newRequestWithHookAfterAuthorization(Runnable hook) {
    return requestBuilder().authorizer(authorizerWithHook(hook)).build();
  }

  private static PolarisAuthorizer authorizerWithHook(Runnable hook) {
    return authorizer(() -> {
      hook.run();
      return AuthorizationDecision.allow();
    });
  }

  private static PolarisAuthorizer recordingAuthorizer(AtomicReference<AuthorizationRequest> last) {
    PolarisAuthorizer authorizer = Mockito.spy(authorizer(AuthorizationDecision::allow));
    Mockito.doAnswer(
            invocation -> {
              last.set(invocation.getArgument(1));
              return AuthorizationDecision.allow();
            })
        .when(authorizer)
        .authorize(Mockito.any(), Mockito.any(AuthorizationRequest.class));
    return authorizer;
  }

  /** The hook runs when the first table is loaded and checked, but not the others. */
  static TestServices.Builder withHookOnFirstMetadataWrite(
      TestServices.Builder builder, Runnable hook, List<String> deletedFiles) {
    AtomicBoolean written = new AtomicBoolean();
    MeasuredFileIOFactory fileIOFactory = new MeasuredFileIOFactory();
    return builder.fileIOFactorySupplier(() ->
        (accessConfig, ioImplClassName, properties) -> {
          FileIO io =
              Mockito.spy(fileIOFactory.loadFileIO(accessConfig, ioImplClassName, properties));
          Mockito.doAnswer(
                  invocation -> {
                    if (written.compareAndSet(false, true)) {
                      hook.run();
                    }
                    return invocation.callRealMethod();
                  })
              .when(io)
              .newOutputFile(Mockito.anyString());
          Mockito.doAnswer(
                  invocation -> {
                    deletedFiles.add(invocation.getArgument(0));
                    return invocation.callRealMethod();
                  })
              .when(io)
              .deleteFile(Mockito.anyString());
          return io;
        });
  }

  /** From the moment the flag is set, the request cannot open another persistence session. */
  TestServices.Builder withoutNewSessionsWhen(AtomicBoolean flag, TestServices.Builder builder) {
    MetaStoreManagerFactory factory =
        Mockito.mock(
            MetaStoreManagerFactory.class, AdditionalAnswers.delegatesTo(metaStoreManagerFactory));
    Mockito.doAnswer(
            invocation -> {
              if (flag.get()) {
                throw new IllegalStateException("no new session expected");
              }
              return metaStoreManagerFactory.getOrCreateSession(invocation.getArgument(0));
            })
        .when(factory)
        .getOrCreateSession(Mockito.any());
    return builder.metaStoreManagerFactory(factory);
  }

  private static MeasuredFileIOFactory fileIO(TestServices services) {
    return (MeasuredFileIOFactory) services.fileIOFactory();
  }

  /** The hook runs when all updates are prepared, right before they are persisted. */
  private static TestServices.Builder withHookBeforePersist(
      TestServices.Builder builder, Runnable hook) {
    return builder.metaStoreManagerDecorator(metaStoreManager -> {
      PolarisMetaStoreManager spy = Mockito.spy(metaStoreManager);
      Mockito.doAnswer(
              invocation -> {
                hook.run();
                return invocation.callRealMethod();
              })
          .when(spy)
          .updateEntitiesPropertiesIfNotChanged(Mockito.any(), Mockito.any());
      return spy;
    });
  }

  private TestServices newRequestWithHookBeforePersist(Runnable hook) {
    return withHookBeforePersist(requestBuilder(), hook).build();
  }

  private static PolarisAuthorizer authorizer(Supplier<AuthorizationDecision> decision) {
    return new PolarisAuthorizer() {
      @Override
      public void resolveAuthorizationInputs(
          AuthorizationState authzState, AuthorizationRequest request) {
        authzState.resolve();
      }

      @Override
      public AuthorizationDecision authorize(
          AuthorizationState authzState, AuthorizationRequest request) {
        return decision.get();
      }
    };
  }

  static void commit(TestServices services, CommitTransactionRequest request, UUID key) {
    IdempotencyRequestContext context = services.idempotencyRequestContext();
    context.clearPending();
    context.setPendingKey(key);
    try (Response response =
        services
            .restApi()
            .commitTransaction(
                CATALOG, request, key, services.realmContext(), services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.NO_CONTENT.getStatusCode());
    }
  }

  CommitTransactionRequest transaction(Change change, TableIdentifier... tables) {
    return new CommitTransactionRequest(
        Stream.of(tables)
            .map(table -> {
              TableMetadata metadata = load(table);
              return UpdateTableRequest.create(
                  table, change.requirements.apply(metadata), change.updates.apply(metadata));
            })
            .toList());
  }

  private static CommitTransactionRequest update(TableIdentifier table, MetadataUpdate update) {
    return new CommitTransactionRequest(
        List.of(UpdateTableRequest.create(table, List.of(), List.of(update))));
  }

  private static MetadataUpdate property(String key, String value) {
    return new MetadataUpdate.SetProperties(Map.of(key, value));
  }

  private static List<MetadataUpdate> setProperties(Map<String, String> properties) {
    return List.of(new MetadataUpdate.SetProperties(properties));
  }

  private static Map<TableIdentifier, TableMetadata> tablesInUpdateEvents(TestServices services) {
    Map<TableIdentifier, TableMetadata> tables = new HashMap<>();
    ((InMemoryEventCollector) services.polarisEventDispatcher())
        .getAll(PolarisEventType.AFTER_UPDATE_TABLE)
        .forEach(event ->
            tables.put(
                TableIdentifier.of(
                    event.attributes().getRequired(EventAttributes.NAMESPACE),
                    event.attributes().getRequired(EventAttributes.TABLE_NAME)),
                event.attributes().getRequired(EventAttributes.TABLE_METADATA)));
    return tables;
  }

  private Set<Path> metadataFiles() {
    try (Stream<Path> files = Files.walk(tempDir)) {
      return files
          .filter(file -> file.getFileName().toString().endsWith(".metadata.json"))
          .collect(Collectors.toSet());
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static void asHandler(TestServices services, Consumer<IcebergCatalogHandler> action) {
    asHandler(services, CATALOG, action);
  }

  private static void asHandler(
      TestServices services, String catalog, Consumer<IcebergCatalogHandler> action) {
    action.accept(services.catalogAdapter().newHandler(services.securityContext(), catalog));
  }

  private TableMetadata load(TableIdentifier table) {
    TestServices services = newRequest();
    return services
        .catalogAdapter()
        .newHandler(services.securityContext(), CATALOG)
        .loadTable(table, "all", null, EnumSet.noneOf(AccessDelegationMode.class), Optional.empty())
        .orElseThrow()
        .tableMetadata();
  }

  private void dropTable(TableIdentifier table) {
    asHandler(newRequest(), handler -> handler.dropTableWithoutPurge(table));
  }

  private void createTable(TableIdentifier table) {
    asHandler(
        newRequest(),
        handler ->
            handler.createTableDirect(
                NAMESPACE,
                CreateTableRequest.builder().withName(table.name()).withSchema(SCHEMA).build(),
                EnumSet.noneOf(AccessDelegationMode.class),
                Optional.empty()));
  }

  private void createNamespace(String catalog) {
    asHandler(
        newRequest(),
        catalog,
        handler ->
            handler.createNamespace(
                CreateNamespaceRequest.builder().withNamespace(NAMESPACE).build()));
  }

  private void createCatalog(String name, Catalog.TypeEnum type) {
    String location = tempDir.toUri().toString();
    Catalog catalog =
        new Catalog(
            type,
            name,
            CatalogProperties.builder().setDefaultBaseLocation(location).build(),
            0L,
            0L,
            1,
            FileStorageConfigInfo.builder()
                .setStorageType(StorageConfigInfo.StorageTypeEnum.FILE)
                .setAllowedLocations(List.of(location))
                .build());
    TestServices services = newRequest();
    try (Response response =
        services
            .catalogsApi()
            .createCatalog(
                new CreateCatalogRequest(catalog),
                services.realmContext(),
                services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.CREATED.getStatusCode());
    }
  }
}
