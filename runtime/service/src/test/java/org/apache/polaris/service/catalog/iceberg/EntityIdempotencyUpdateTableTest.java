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
import java.nio.file.Path;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.rest.requests.CreateNamespaceRequest;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.ImmutableRegisterTableRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.polaris.core.admin.model.Catalog;
import org.apache.polaris.core.admin.model.CatalogProperties;
import org.apache.polaris.core.admin.model.CreateCatalogRequest;
import org.apache.polaris.core.admin.model.FileStorageConfigInfo;
import org.apache.polaris.core.admin.model.StorageConfigInfo;
import org.apache.polaris.core.exceptions.CommitConflictException;
import org.apache.polaris.core.persistence.PolarisMetaStoreManager;
import org.apache.polaris.service.TestServices;
import org.apache.polaris.service.catalog.AccessDelegationMode;
import org.apache.polaris.service.catalog.io.FileIOFactory;
import org.apache.polaris.service.catalog.io.MeasuredFileIO;
import org.apache.polaris.service.catalog.io.MeasuredFileIOFactory;
import org.apache.polaris.service.idempotency.IdempotencyRequestContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

/**
 * End-to-end coverage of entity-property (single-transaction) idempotency for {@code updateTable}.
 *
 * <p>The idempotency key is stamped onto the table entity's internal properties atomically with the
 * metadata change, so a retry carrying the same key replays the original success from current
 * catalog state instead of re-applying the update (which could fail the request's requirements
 * against the already-advanced table).
 */
public class EntityIdempotencyUpdateTableTest {

  private static final String CATALOG = "test-catalog";
  private static final String NAMESPACE = "ns";
  private static final UUID IDEMPOTENCY_KEY =
      UUID.fromString("0190f7f4-21d9-7e8b-9c8a-3c4f0a3e8b21");

  @Test
  void retryWithSameKeyReplaysWithoutReapplying(@TempDir Path tmpDir) {
    TestServices services = newServicesWithIdempotency();
    setUpCatalogAndNamespace(services, tmpDir);

    String tableName = "tbl_" + UUID.randomUUID();
    TableIdentifier tableId = TableIdentifier.of(Namespace.of(NAMESPACE), tableName);
    createTable(services, tableName);
    String versionBeforeUpdate = currentMetadataVersion(services, tableId);

    // First keyed update applies the change, stamps the key onto the entity, and advances the table
    // to a new metadata version.
    LoadTableResponse first =
        updateTableProperties(services, tableId, Map.of("p", "v"), IDEMPOTENCY_KEY);
    String versionAfterFirst = first.tableMetadata().metadataFileLocation();
    assertThat(first.tableMetadata().properties()).containsEntry("p", "v");
    assertThat(versionAfterFirst).isNotEqualTo(versionBeforeUpdate);

    // Spec-legal retry: same key AND same payload. The request replays the earlier success instead
    // of committing a second time, so the table version (metadata file) does not advance.
    LoadTableResponse replay =
        updateTableProperties(services, tableId, Map.of("p", "v"), IDEMPOTENCY_KEY);
    assertThat(replay.tableMetadata().metadataFileLocation()).isEqualTo(versionAfterFirst);
    assertThat(replay.tableMetadata().properties()).containsEntry("p", "v");
  }

  @Test
  void retryAfterRegistrationDoesNotUndoNewerUpdate(@TempDir Path tmpDir) {
    TestServices services = newServicesWithIdempotency();
    setUpCatalogAndNamespace(services, tmpDir);
    TableIdentifier tableId = TableIdentifier.of(Namespace.of(NAMESPACE), "registered-table");
    createTable(services, tableId.name());
    updateTableProperties(services, tableId, Map.of("p", "older"), IDEMPOTENCY_KEY);
    LoadTableResponse newer = updateTableProperties(services, tableId, Map.of("p", "newer"), null);
    services.idempotencyRequestContext().clearPending();
    try (Response response =
        services
            .restApi()
            .registerTable(
                CATALOG,
                NAMESPACE,
                ImmutableRegisterTableRequest.builder()
                    .name(tableId.name())
                    .metadataLocation(newer.metadataLocation())
                    .overwrite(true)
                    .build(),
                null,
                null,
                services.realmContext(),
                services.securityContext())) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
      LoadTableResponse registered = (LoadTableResponse) response.getEntity();
      assertThat(registered.metadataLocation()).isEqualTo(newer.metadataLocation());
      assertThat(registered.tableMetadata().uuid()).isEqualTo(newer.tableMetadata().uuid());
      assertThat(registered.tableMetadata().properties()).containsEntry("p", "newer");
    }
    LoadTableResponse replay =
        updateTableProperties(services, tableId, Map.of("p", "older"), IDEMPOTENCY_KEY);
    assertThat(replay.tableMetadata().properties()).containsEntry("p", "newer");
    assertThat(replay.metadataLocation()).isEqualTo(newer.metadataLocation());
  }

  @Test
  void updateWithoutKeyAppliesEachAttempt(@TempDir Path tmpDir) {
    TestServices services = newServicesWithIdempotency();
    setUpCatalogAndNamespace(services, tmpDir);

    String tableName = "tbl_" + UUID.randomUUID();
    TableIdentifier tableId = TableIdentifier.of(Namespace.of(NAMESPACE), tableName);
    createTable(services, tableName);

    // No key supplied: idempotency does not kick in, so each update applies as usual.
    LoadTableResponse first = updateTableProperties(services, tableId, Map.of("p", "first"), null);
    assertThat(first.tableMetadata().properties()).containsEntry("p", "first");

    LoadTableResponse second =
        updateTableProperties(services, tableId, Map.of("p", "second"), null);
    assertThat(second.tableMetadata().properties()).containsEntry("p", "second");
  }

  @Test
  void differentKeyIsNotReplayed(@TempDir Path tmpDir) {
    TestServices services = newServicesWithIdempotency();
    setUpCatalogAndNamespace(services, tmpDir);

    String tableName = "tbl_" + UUID.randomUUID();
    TableIdentifier tableId = TableIdentifier.of(Namespace.of(NAMESPACE), tableName);
    createTable(services, tableName);

    LoadTableResponse first =
        updateTableProperties(services, tableId, Map.of("p", "first"), IDEMPOTENCY_KEY);
    assertThat(first.tableMetadata().properties()).containsEntry("p", "first");

    // A different key is not live on the entity, so this is a genuine new update, not a replay.
    UUID otherKey = UUID.fromString("0190f7f4-21d9-7e8b-9c8a-3c4f0a3e8b22");
    LoadTableResponse other =
        updateTableProperties(services, tableId, Map.of("p", "second"), otherKey);
    assertThat(other.tableMetadata().properties()).containsEntry("p", "second");
  }

  // 0: the compare-and-set conflict escapes the commit loop; 4 (default): it is retried inside it.
  @ParameterizedTest
  @ValueSource(ints = {0, 4})
  void sameKeyRaceLostAtCompareAndSetIsReplayed(int maxCommitRetries, @TempDir Path tmpDir) {
    AtomicReference<Runnable> beforeNextEntityUpdate = new AtomicReference<>();
    TestServices services =
        servicesWithIdempotency(Map.of("ICEBERG_COMMIT_MAX_RETRIES", maxCommitRetries))
            .metaStoreManagerDecorator(msm -> interceptEntityUpdates(msm, beforeNextEntityUpdate))
            .build();
    setUpCatalogAndNamespace(services, tmpDir);
    TableIdentifier tableId =
        TableIdentifier.of(Namespace.of(NAMESPACE), "tbl_" + UUID.randomUUID());
    createTable(services, tableId.name());

    AtomicReference<LoadTableResponse> first = new AtomicReference<>();
    beforeNextEntityUpdate.set(() ->
        first.set(
            inOtherThread(() ->
                updateTableProperties(services, tableId, Map.of("p", "v"), IDEMPOTENCY_KEY))));
    LoadTableResponse second =
        updateTableProperties(services, tableId, Map.of("p", "v"), IDEMPOTENCY_KEY);

    assertThat(second.metadataLocation()).isEqualTo(first.get().metadataLocation());
    assertThat(currentMetadataVersion(services, tableId)).isEqualTo(first.get().metadataLocation());
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 4})
  void sameKeyRaceDetectedBeforeWriteIsReplayed(int maxCommitRetries, @TempDir Path tmpDir) {
    AtomicReference<Runnable> beforeNextFileRead = new AtomicReference<>();
    TestServices services =
        servicesWithIdempotency(Map.of("ICEBERG_COMMIT_MAX_RETRIES", maxCommitRetries))
            .fileIOFactorySupplier(() -> readHookingFileIOFactory(beforeNextFileRead))
            .build();
    setUpCatalogAndNamespace(services, tmpDir);
    TableIdentifier tableId =
        TableIdentifier.of(Namespace.of(NAMESPACE), "tbl_" + UUID.randomUUID());
    createTable(services, tableId.name());

    AtomicReference<LoadTableResponse> first = new AtomicReference<>();
    beforeNextFileRead.set(() ->
        first.set(
            inOtherThread(() ->
                updateTableProperties(services, tableId, Map.of("p", "v"), IDEMPOTENCY_KEY))));
    LoadTableResponse second =
        updateTableProperties(services, tableId, Map.of("p", "v"), IDEMPOTENCY_KEY);

    assertThat(second.metadataLocation()).isEqualTo(first.get().metadataLocation());
    assertThat(currentMetadataVersion(services, tableId)).isEqualTo(first.get().metadataLocation());
  }

  @Test
  void sameKeyRaceDoesNotOverwriteLaterWriter(@TempDir Path tmpDir) {
    AtomicReference<Runnable> beforeNextEntityUpdate = new AtomicReference<>();
    TestServices services =
        servicesWithIdempotency(Map.of())
            .metaStoreManagerDecorator(msm -> interceptEntityUpdates(msm, beforeNextEntityUpdate))
            .build();
    setUpCatalogAndNamespace(services, tmpDir);
    TableIdentifier tableId =
        TableIdentifier.of(Namespace.of(NAMESPACE), "tbl_" + UUID.randomUUID());
    createTable(services, tableId.name());

    AtomicReference<LoadTableResponse> later = new AtomicReference<>();
    beforeNextEntityUpdate.set(() ->
        inOtherThread(() -> {
          updateTableProperties(services, tableId, Map.of("p", "first"), IDEMPOTENCY_KEY);
          later.set(updateTableProperties(services, tableId, Map.of("p", "later"), null));
          return null;
        }));
    LoadTableResponse replay =
        updateTableProperties(services, tableId, Map.of("p", "first"), IDEMPOTENCY_KEY);

    assertThat(replay.metadataLocation()).isEqualTo(later.get().metadataLocation());
    assertThat(replay.tableMetadata().properties()).containsEntry("p", "later");
    assertThat(currentMetadataVersion(services, tableId)).isEqualTo(later.get().metadataLocation());
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 4})
  void differentKeyRaceRetriesOrConflicts(int maxCommitRetries, @TempDir Path tmpDir) {
    AtomicReference<Runnable> beforeNextEntityUpdate = new AtomicReference<>();
    TestServices services =
        servicesWithIdempotency(Map.of("ICEBERG_COMMIT_MAX_RETRIES", maxCommitRetries))
            .metaStoreManagerDecorator(msm -> interceptEntityUpdates(msm, beforeNextEntityUpdate))
            .build();
    setUpCatalogAndNamespace(services, tmpDir);
    TableIdentifier tableId =
        TableIdentifier.of(Namespace.of(NAMESPACE), "tbl_" + UUID.randomUUID());
    createTable(services, tableId.name());

    UUID otherKey = UUID.fromString("0190f7f4-21d9-7e8b-9c8a-3c4f0a3e8b22");
    beforeNextEntityUpdate.set(() ->
        inOtherThread(() -> {
          updateTableProperties(services, tableId, Map.of("c", "from-other"), otherKey);
          // Restore the in-flight request's key in the shared test context so its retry
          // models production's per-request @RequestScoped IdempotencyRequestContext.
          services.idempotencyRequestContext().clearPending();
          services.idempotencyRequestContext().setPendingKey(IDEMPOTENCY_KEY);
          return null;
        }));

    if (maxCommitRetries == 0) {
      assertThatThrownBy(() ->
              updateTableProperties(
                  services, tableId, Map.of("b", "from-retried"), IDEMPOTENCY_KEY))
          .isInstanceOf(CommitConflictException.class);
    } else {
      LoadTableResponse result =
          updateTableProperties(services, tableId, Map.of("b", "from-retried"), IDEMPOTENCY_KEY);
      assertThat(result.tableMetadata().properties())
          .containsEntry("c", "from-other")
          .containsEntry("b", "from-retried");

      LoadTableResponse replay =
          updateTableProperties(services, tableId, Map.of("b", "from-retried"), IDEMPOTENCY_KEY);
      assertThat(replay.metadataLocation()).isEqualTo(result.metadataLocation());
    }
  }

  private static LoadTableResponse updateTableProperties(
      TestServices services, TableIdentifier tableId, Map<String, String> properties, UUID key) {
    // Each call models a distinct HTTP request. In production every request gets a fresh
    // @RequestScoped IdempotencyRequestContext populated by IdempotencyKeyFilter; this direct-call
    // harness bypasses the filter chain, so reset the shared context and populate it here.
    IdempotencyRequestContext context = services.idempotencyRequestContext();
    context.clearPending();
    if (key != null) {
      context.setPendingKey(key);
    }
    UpdateTableRequest request =
        UpdateTableRequest.create(
            tableId, List.of(), List.of(new MetadataUpdate.SetProperties(properties)));
    return services
        .catalogAdapter()
        .newHandler(services.securityContext(), CATALOG)
        .updateTable(tableId, request);
  }

  private static PolarisMetaStoreManager interceptEntityUpdates(
      PolarisMetaStoreManager delegate, AtomicReference<Runnable> beforeNextUpdate) {
    PolarisMetaStoreManager spy = Mockito.spy(delegate);
    Mockito.doAnswer(
            invocation -> {
              runOnce(beforeNextUpdate);
              return invocation.callRealMethod();
            })
        .when(spy)
        .updateEntityPropertiesIfNotChanged(Mockito.any(), Mockito.any(), Mockito.any());
    return spy;
  }

  private static void runOnce(AtomicReference<Runnable> action) {
    Runnable pending = action.getAndSet(null);
    if (pending != null) {
      pending.run();
    }
  }

  private static <T> T inOtherThread(Callable<T> task) {
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      return executor.submit(task).get();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    } catch (ExecutionException e) {
      throw new IllegalStateException(e.getCause());
    } finally {
      executor.shutdownNow();
    }
  }

  private static FileIOFactory readHookingFileIOFactory(AtomicReference<Runnable> beforeNextRead) {
    FileIOFactory delegate = new MeasuredFileIOFactory();
    return (storageAccessConfig, ioImplClassName, properties) ->
        new MeasuredFileIO(
            delegate.loadFileIO(storageAccessConfig, ioImplClassName, properties),
            Optional.empty(),
            Optional.empty(),
            Optional.empty()) {
          @Override
          public InputFile newInputFile(String path) {
            runOnce(beforeNextRead);
            return super.newInputFile(path);
          }
        };
  }

  private static String currentMetadataVersion(TestServices services, TableIdentifier tableId) {
    services.idempotencyRequestContext().clearPending();
    return services
        .catalogAdapter()
        .newHandler(services.securityContext(), CATALOG)
        .loadTable(
            tableId, "all", null, EnumSet.noneOf(AccessDelegationMode.class), Optional.empty())
        .get()
        .tableMetadata()
        .metadataFileLocation();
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
    return servicesWithIdempotency(Map.of()).build();
  }

  private static TestServices.Builder servicesWithIdempotency(Map<String, Object> extraConfig) {
    Map<String, Object> config = new HashMap<>();
    config.put("ALLOW_INSECURE_STORAGE_TYPES", "true");
    config.put("SUPPORTED_CATALOG_STORAGE_TYPES", List.of("FILE"));
    config.put("ALLOW_NAMESPACE_CUSTOM_LOCATION", "true");
    config.put("polaris.idempotency.enabled", "true");
    config.putAll(extraConfig);
    return TestServices.builder().config(config);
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
