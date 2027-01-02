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

import static org.apache.polaris.core.config.FeatureConfiguration.SKIP_CREDENTIAL_SUBSCOPING_INDIRECTION;
import static org.apache.polaris.service.admin.PolarisAuthzTestBase.SCHEMA;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.Iterables;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.logs.SdkLoggerProvider;
import io.opentelemetry.sdk.logs.data.LogRecordData;
import io.opentelemetry.sdk.logs.export.LogRecordExporter;
import io.opentelemetry.sdk.logs.export.SimpleLogRecordProcessor;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.Response;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Stream;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.rest.requests.CreateNamespaceRequest;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.ImmutableRegisterTableRequest;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.admin.model.AwsStorageConfigInfo;
import org.apache.polaris.core.admin.model.Catalog;
import org.apache.polaris.core.admin.model.CatalogProperties;
import org.apache.polaris.core.admin.model.CreateCatalogRequest;
import org.apache.polaris.core.admin.model.PolarisCatalog;
import org.apache.polaris.core.admin.model.StorageConfigInfo;
import org.apache.polaris.core.auth.AuthorizationDecision;
import org.apache.polaris.core.auth.AuthorizationRequest;
import org.apache.polaris.core.auth.AuthorizationState;
import org.apache.polaris.core.auth.PolarisAuthorizableOperation;
import org.apache.polaris.core.auth.PolarisAuthorizer;
import org.apache.polaris.core.collection.AttributeMap.Attribute;
import org.apache.polaris.core.collection.AttributeMap.AttributeKey;
import org.apache.polaris.core.entity.EventEntity;
import org.apache.polaris.core.entity.PolarisBaseEntity;
import org.apache.polaris.core.entity.PolarisEntityCore;
import org.apache.polaris.core.entity.PolarisEntitySubType;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.entity.table.IcebergTableLikeEntity;
import org.apache.polaris.core.storage.StorageAccessConfig;
import org.apache.polaris.core.storage.StorageAccessProperty;
import org.apache.polaris.service.TestServices;
import org.apache.polaris.service.catalog.io.FileIOFactory;
import org.apache.polaris.service.events.CloudEventsEventJsonMapper;
import org.apache.polaris.service.events.EventAttributes;
import org.apache.polaris.service.events.PolarisEvent;
import org.apache.polaris.service.events.PolarisEventType;
import org.apache.polaris.service.events.listeners.InMemoryEventCollector;
import org.apache.polaris.service.events.listeners.PolarisPersistenceEventListener;
import org.apache.polaris.service.events.listeners.opentelemetry.OpenTelemetryEventListener;
import org.apache.polaris.service.types.CommitTableRequest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;
import software.amazon.awssdk.services.sts.model.AssumeRoleResponse;
import software.amazon.awssdk.services.sts.model.Credentials;

/**
 * Checks which requests send {@link PolarisEventType#AFTER_VEND_CREDENTIALS} and what the event
 * contains. The requests run through the event delegator, the catalog handler and the storage
 * integration; only STS, or the whole vending mechanism, is a fake.
 */
class VendedCredentialEventsTest {

  private static final String CATALOG = "cat";
  private static final Namespace NAMESPACE = Namespace.of("ns");
  private static final String TABLE = "existing";
  private static final String NEW_TABLE = "new";
  private static final String BASE_LOCATION = "s3://bucket/base/" + CATALOG;
  private static final String TEST_MECHANISM = "TEST_MECHANISM";

  private static final List<String> VENDED_CREDENTIALS = List.of("vended-credentials");

  private static final String ACCESS_KEY_ID = "ASIATESTACCESSKEYID";
  private static final String SECRET_ACCESS_KEY = "test-secret-access-key";
  private static final String SESSION_TOKEN = "test-session-token";
  private static final Instant EXPIRES_AT = Instant.parse("2030-01-02T03:04:05Z");

  private static final Set<AttributeKey<?>> VENDED_CREDENTIAL_KEYS =
      Set.of(
          EventAttributes.STORAGE_ACTIONS,
          EventAttributes.CREDENTIAL_EXPIRES_AT_MS,
          EventAttributes.CREDENTIAL_ID);

  /** The requests that can return storage credentials. */
  private enum Operation {
    LOAD_TABLE(TABLE, PolarisEventType.AFTER_LOAD_TABLE) {
      @Override
      Response send(Fixture fixture, List<String> delegationModes) {
        return fixture.loadTable(TABLE, delegationModes, null);
      }
    },
    CREATE_TABLE(NEW_TABLE, PolarisEventType.AFTER_CREATE_TABLE) {
      @Override
      Response send(Fixture fixture, List<String> delegationModes) {
        return fixture.createTable(NEW_TABLE, delegationModes);
      }
    },
    STAGE_CREATE_TABLE(NEW_TABLE, null) {
      @Override
      Response send(Fixture fixture, List<String> delegationModes) {
        return fixture.stageCreateTable(NEW_TABLE, delegationModes);
      }
    },
    REGISTER_TABLE(NEW_TABLE, PolarisEventType.AFTER_REGISTER_TABLE) {
      @Override
      Response send(Fixture fixture, List<String> delegationModes) {
        return fixture.registerTable(NEW_TABLE, fixture.metadataLocation, delegationModes);
      }
    },
    LOAD_CREDENTIALS(TABLE, PolarisEventType.AFTER_LOAD_CREDENTIALS) {
      @Override
      Response send(Fixture fixture, List<String> delegationModes) {
        return fixture.loadCredentials(TABLE);
      }
    };

    private final String table;
    // null for a staged create, which has no after-event
    private final PolarisEventType afterEvent;

    Operation(String table, PolarisEventType afterEvent) {
      this.table = table;
      this.afterEvent = afterEvent;
    }

    abstract Response send(Fixture fixture, List<String> delegationModes);

    void sendSuccessfully(Fixture fixture, List<String> delegationModes) {
      try (Response response = send(fixture, delegationModes)) {
        assertThat(response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
      }
    }
  }

  // ------------------------------------------------------------------ requests that vend

  @ParameterizedTest
  @EnumSource(Operation.class)
  void everyVendingOperationSendsOneEvent(Operation operation) {
    Fixture fixture = new Fixture();

    operation.sendSuccessfully(fixture, VENDED_CREDENTIALS);

    PolarisEvent event = fixture.singleVendEvent();
    assertThat(event.attributes().get(EventAttributes.CATALOG_NAME)).isEqualTo(CATALOG);
    assertThat(event.attributes().get(EventAttributes.NAMESPACE)).isEqualTo(NAMESPACE);
    assertThat(event.attributes().get(EventAttributes.TABLE_NAME)).isEqualTo(operation.table);
    assertThat(event.attributes().get(EventAttributes.TABLE_IDENTIFIER))
        .isEqualTo(TableIdentifier.of(NAMESPACE, operation.table));
    assertThat(event.attributes().get(EventAttributes.STORAGE_ACTIONS))
        .isEqualTo(
            operation == Operation.STAGE_CREATE_TABLE
                ? List.of("READ", "LIST", "WRITE", "DELETE")
                : List.of("READ", "LIST", "WRITE"));
    assertThat(event.attributes().get(EventAttributes.CREDENTIAL_EXPIRES_AT_MS))
        .isEqualTo(EXPIRES_AT.toEpochMilli());
    assertThat(event.attributes().get(EventAttributes.CREDENTIAL_ID)).isEqualTo(ACCESS_KEY_ID);
  }

  @ParameterizedTest
  @EnumSource(
      value = Operation.class,
      names = {"LOAD_TABLE", "REGISTER_TABLE", "LOAD_CREDENTIALS"})
  void readDelegationIsRecordedWithoutWrite(Operation operation) {
    Fixture fixture = new Fixture();
    fixture.deniedOperations.addAll(
        EnumSet.of(
            PolarisAuthorizableOperation.LOAD_TABLE_WITH_WRITE_DELEGATION,
            PolarisAuthorizableOperation.REGISTER_TABLE_WITH_WRITE_DELEGATION));

    operation.sendSuccessfully(fixture, VENDED_CREDENTIALS);

    assertThat(fixture.singleVendEvent().attributes().get(EventAttributes.STORAGE_ACTIONS))
        .isEqualTo(List.of("READ", "LIST"));
  }

  /**
   * Without a location in the table entity, {@code loadCredentials} loads the whole table, which
   * vends the credentials in the code that {@code loadTable} uses.
   */
  @Test
  void loadCredentialsFallbackSendsOneEvent() {
    Fixture fixture = new Fixture();
    fixture.removeLocationFromEntity(TABLE);

    Operation.LOAD_CREDENTIALS.sendSuccessfully(fixture, VENDED_CREDENTIALS);

    // Only the fallback reads the table metadata.
    assertThat(fixture.events.getAll(PolarisEventType.AFTER_REFRESH_TABLE)).isNotEmpty();
    assertThat(fixture.singleVendEvent().attributes().get(EventAttributes.STORAGE_ACTIONS))
        .isEqualTo(List.of("READ", "LIST", "WRITE"));
  }

  @Test
  void optimizedLoadCredentialsDoesNotReadTheTableMetadata() {
    Fixture fixture = new Fixture();

    Operation.LOAD_CREDENTIALS.sendSuccessfully(fixture, VENDED_CREDENTIALS);

    assertThat(fixture.events.getAll(PolarisEventType.AFTER_REFRESH_TABLE)).isEmpty();
    fixture.singleVendEvent();
  }

  @ParameterizedTest
  @EnumSource(Operation.class)
  void otherEventsDoNotCarryTheCredentialAttributes(Operation operation) {
    Fixture fixture = new Fixture();

    operation.sendSuccessfully(fixture, VENDED_CREDENTIALS);

    fixture.singleVendEvent();
    List<PolarisEvent> otherEvents =
        fixture.allEvents().stream()
            .filter(event -> event.type() != PolarisEventType.AFTER_VEND_CREDENTIALS)
            .toList();
    if (operation.afterEvent != null) {
      assertThat(otherEvents).extracting(PolarisEvent::type).contains(operation.afterEvent);
    }
    assertThat(otherEvents)
        .isNotEmpty()
        .allSatisfy(event ->
            assertThat(event.attributes().keySet())
                .as("attributes of %s", event.type())
                .doesNotContainAnyElementsOf(VENDED_CREDENTIAL_KEYS));
  }

  /** A repeated create with the same idempotency key returns credentials again. */
  @Test
  void replayedCreateSendsOneEvent() {
    Fixture fixture = new Fixture(Map.of("polaris.idempotency.enabled", "true"), null);
    fixture.services.idempotencyRequestContext().setPendingKey(UUID.randomUUID());
    fixture.createTable(NEW_TABLE, List.of()).close();
    fixture.events.clear();

    Operation.CREATE_TABLE.sendSuccessfully(fixture, VENDED_CREDENTIALS);

    assertThat(fixture.singleVendEvent().attributes().get(EventAttributes.STORAGE_ACTIONS))
        .isEqualTo(List.of("READ", "LIST", "WRITE"));
  }

  /** Like {@link #replayedCreateSendsOneEvent()}, but the first create is not finished yet. */
  @Test
  void createThatLosesTheRaceAgainstTheSameKeySendsOneEvent() {
    Fixture fixture = new Fixture(Map.of("polaris.idempotency.enabled", "true"), null);
    fixture.services.idempotencyRequestContext().setPendingKey(UUID.randomUUID());
    fixture.beforeNextWrite = () -> fixture.createTable(NEW_TABLE, List.of()).close();

    Operation.CREATE_TABLE.sendSuccessfully(fixture, VENDED_CREDENTIALS);

    assertThat(fixture.beforeNextWrite).isNull();
    assertThat(fixture.events.getAll(PolarisEventType.AFTER_CREATE_TABLE)).hasSize(2);
    assertThat(fixture.singleVendEvent().attributes().get(EventAttributes.STORAGE_ACTIONS))
        .isEqualTo(List.of("READ", "LIST", "WRITE"));
  }

  // ------------------------------------------------------------------ providers

  static Stream<Arguments> providerCredentials() {
    String expiresAtMs = String.valueOf(EXPIRES_AT.toEpochMilli());
    return Stream.of(
        Arguments.of(
            "GCS",
            StorageAccessConfig.builder()
                .put(StorageAccessProperty.GCS_ACCESS_TOKEN, SESSION_TOKEN)
                .put(StorageAccessProperty.GCS_ACCESS_TOKEN_EXPIRES_AT_MS, expiresAtMs)
                .build(),
            true),
        Arguments.of(
            "Azure",
            StorageAccessConfig.builder()
                .put(StorageAccessProperty.AZURE_SAS_TOKEN_BARE, SESSION_TOKEN)
                .putCredential("adls.sas-token.account.dfs.core.windows.net", SESSION_TOKEN)
                .putCredential(
                    "adls.sas-token-expires-at-ms.account.dfs.core.windows.net", expiresAtMs)
                .expiresAt(EXPIRES_AT)
                .build(),
            true),
        // Like Cloudflare R2: the access key ID is the one of the long-lived parent token.
        Arguments.of(
            "shared access key ID",
            StorageAccessConfig.builder()
                .put(StorageAccessProperty.AWS_KEY_ID, "parent-token-id")
                .put(StorageAccessProperty.AWS_SECRET_KEY, SECRET_ACCESS_KEY)
                .put(StorageAccessProperty.AWS_TOKEN, SESSION_TOKEN)
                .put(StorageAccessProperty.AWS_SESSION_TOKEN_EXPIRES_AT_MS, expiresAtMs)
                .build(),
            true),
        Arguments.of(
            "no expiration",
            StorageAccessConfig.builder()
                .put(StorageAccessProperty.AWS_KEY_ID, ACCESS_KEY_ID)
                .put(StorageAccessProperty.AWS_SECRET_KEY, SECRET_ACCESS_KEY)
                .build(),
            false));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("providerCredentials")
  void providersWithoutCredentialIdLeaveItOut(
      String provider, StorageAccessConfig accessConfig, boolean hasExpiration) {
    Fixture fixture = new Fixture(Map.of(), accessConfig);

    Operation.LOAD_TABLE.sendSuccessfully(fixture, VENDED_CREDENTIALS);

    PolarisEvent event = fixture.singleVendEvent();
    assertThat(event.attributes().containsKey(EventAttributes.CREDENTIAL_ID)).isFalse();
    if (hasExpiration) {
      assertThat(event.attributes().get(EventAttributes.CREDENTIAL_EXPIRES_AT_MS))
          .isEqualTo(EXPIRES_AT.toEpochMilli());
    } else {
      assertThat(event.attributes().containsKey(EventAttributes.CREDENTIAL_EXPIRES_AT_MS))
          .isFalse();
    }
  }

  // ------------------------------------------------------------------ requests that don't vend

  static Stream<Arguments> requestsWithoutDelegation() {
    return Stream.of(
            Operation.LOAD_TABLE,
            Operation.CREATE_TABLE,
            Operation.STAGE_CREATE_TABLE,
            Operation.REGISTER_TABLE)
        .flatMap(operation ->
            Stream.of(
                Arguments.of(operation, List.of()),
                Arguments.of(operation, List.of("none")),
                Arguments.of(operation, List.of("none,vended-credentials"))));
  }

  @ParameterizedTest
  @MethodSource("requestsWithoutDelegation")
  void requestsWithoutDelegationSendNoEvent(Operation operation, List<String> delegationModes) {
    Fixture fixture = new Fixture();

    operation.sendSuccessfully(fixture, delegationModes);

    fixture.assertNoVendEvent();
  }

  @Test
  void notModifiedTableSendsNoEvent() {
    Fixture fixture = new Fixture();
    String etag;
    try (Response response = fixture.loadTable(TABLE, List.of(), null)) {
      etag = response.getHeaderString(HttpHeaders.ETAG);
    }

    try (Response response = fixture.loadTable(TABLE, VENDED_CREDENTIALS, etag)) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.NOT_MODIFIED.getStatusCode());
    }

    fixture.assertNoVendEvent();
  }

  @ParameterizedTest
  @EnumSource(Operation.class)
  void responsesWithoutCredentialsSendNoEventWhenSubscopingIsSkipped(Operation operation) {
    Fixture fixture = new Fixture(Map.of(SKIP_CREDENTIAL_SUBSCOPING_INDIRECTION.key(), true), null);

    operation.sendSuccessfully(fixture, VENDED_CREDENTIALS);

    fixture.assertNoVendEvent();
  }

  @ParameterizedTest
  @EnumSource(Operation.class)
  void storageWithoutCredentialsSendsNoEvent(Operation operation) {
    // Like an S3-compatible store with stsUnavailable: vending is supported, but has no result.
    Fixture fixture = new Fixture(Map.of(), StorageAccessConfig.builder().build());

    assertThatThrownBy(() -> operation.send(fixture, VENDED_CREDENTIALS))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("no credentials are available");

    fixture.assertNoVendEvent();
  }

  @ParameterizedTest
  @EnumSource(Operation.class)
  void deniedRequestsSendNoEvent(Operation operation) {
    Fixture fixture = new Fixture();
    fixture.deniedOperations.addAll(EnumSet.allOf(PolarisAuthorizableOperation.class));

    assertThatThrownBy(() -> operation.send(fixture, VENDED_CREDENTIALS))
        .isInstanceOf(ForbiddenException.class);

    fixture.assertNoVendEvent();
  }

  /** Polaris does not implement remote signing, so it rejects these requests. */
  @ParameterizedTest
  @EnumSource(value = Operation.class, mode = EnumSource.Mode.EXCLUDE, names = "LOAD_CREDENTIALS")
  void remoteSigningSendsNoEvent(Operation operation) {
    Fixture fixture = new Fixture();

    assertThatThrownBy(() -> operation.send(fixture, List.of("remote-signing")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("cannot vend credentials or sign requests");

    fixture.assertNoVendEvent();
  }

  /** The {@code snapshots} parameter is checked after the credentials were created. */
  @Test
  void requestsThatFailAfterVendingSendNoEvent() {
    Fixture fixture = new Fixture();

    assertThatThrownBy(() -> fixture.loadTable(TABLE, VENDED_CREDENTIALS, null, "unknown"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Unrecognized snapshots");

    fixture.assertNoVendEvent();
  }

  @Test
  void missingTablesSendNoEvent() {
    Fixture fixture = new Fixture();

    assertThatThrownBy(() -> fixture.loadTable("missing", VENDED_CREDENTIALS, null))
        .isInstanceOf(NoSuchTableException.class);
    assertThatThrownBy(() -> fixture.loadCredentials("missing"))
        .isInstanceOf(NoSuchTableException.class);

    fixture.assertNoVendEvent();
  }

  @Test
  void failedCreatesSendNoEvent() {
    Fixture fixture = new Fixture();

    assertThatThrownBy(() -> fixture.createTable(TABLE, VENDED_CREDENTIALS))
        .isInstanceOf(AlreadyExistsException.class);
    assertThatThrownBy(() -> fixture.stageCreateTable(TABLE, VENDED_CREDENTIALS))
        .isInstanceOf(AlreadyExistsException.class);
    assertThatThrownBy(
            () -> fixture.registerTable(TABLE, fixture.metadataLocation, VENDED_CREDENTIALS))
        .isInstanceOf(AlreadyExistsException.class);

    fixture.assertNoVendEvent();
  }

  /** Polaris gets its own credentials to read and write the table metadata. */
  @Test
  void metadataAccessOfTheServerSendsNoEvent() {
    Fixture fixture = new Fixture();
    int credentialsBefore = fixture.mintedCredentials.size();

    try (Response response = fixture.setTableProperty(TABLE)) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
    }

    assertThat(fixture.mintedCredentials).hasSizeGreaterThan(credentialsBefore);
    fixture.assertNoVendEvent();
  }

  // ------------------------------------------------------------------ secrets

  @ParameterizedTest
  @EnumSource(Operation.class)
  void secretsAreNotInTheEventOrInTheOutputOfListeners(Operation operation) {
    Fixture fixture = new Fixture();

    operation.sendSuccessfully(fixture, VENDED_CREDENTIALS);

    assertThat(fixture.singleVendEvent().attributes().entrySet())
        .extracting(Attribute::value)
        .allSatisfy(value -> assertNoSecret(String.valueOf(value)));
    for (PolarisEvent event : fixture.allEvents()) {
      assertNoSecret(new CloudEventsEventJsonMapper().eventToJson(event));
      assertNoSecret(persistedForm(event));
      assertNoSecret(openTelemetryForm(event));
    }
  }

  private static void assertNoSecret(String output) {
    assertThat(output).doesNotContain(SECRET_ACCESS_KEY).doesNotContain(SESSION_TOKEN);
  }

  private static String persistedForm(PolarisEvent event) {
    List<EventEntity> persisted = new ArrayList<>();
    new PolarisPersistenceEventListener() {
      @Override
      protected void processEvent(String realmId, EventEntity entity) {
        persisted.add(entity);
      }
    }.onEvent(event);
    EventEntity entity = Iterables.getOnlyElement(persisted);
    return entity.getResourceIdentifier() + entity.getAdditionalProperties();
  }

  private static String openTelemetryForm(PolarisEvent event) {
    List<LogRecordData> records = new ArrayList<>();
    LogRecordExporter exporter =
        new LogRecordExporter() {
          @Override
          public CompletableResultCode export(Collection<LogRecordData> logs) {
            records.addAll(logs);
            return CompletableResultCode.ofSuccess();
          }

          @Override
          public CompletableResultCode flush() {
            return CompletableResultCode.ofSuccess();
          }

          @Override
          public CompletableResultCode shutdown() {
            return CompletableResultCode.ofSuccess();
          }
        };
    try (OpenTelemetrySdk sdk =
        OpenTelemetrySdk.builder()
            .setLoggerProvider(
                SdkLoggerProvider.builder()
                    .addLogRecordProcessor(SimpleLogRecordProcessor.create(exporter))
                    .build())
            .build()) {
      new OpenTelemetryEventListener(sdk, new ObjectMapper()).onEvent(event);
    }
    LogRecordData record = Iterables.getOnlyElement(records);
    return record.getBodyValue() + " " + record.getAttributes();
  }

  // ------------------------------------------------------------------ fixture

  /**
   * A catalog with one table, {@link #TABLE}, and the metadata file of a dropped table, which can
   * be registered. The events of the setup are already cleared.
   */
  private static final class Fixture {
    private final TestServices services;
    private final InMemoryEventCollector events;
    private final Set<PolarisAuthorizableOperation> deniedOperations =
        EnumSet.noneOf(PolarisAuthorizableOperation.class);
    private final List<AssumeRoleRequest> mintedCredentials = new ArrayList<>();
    private final String metadataLocation;
    // Runs once, before the next file is written.
    private Runnable beforeNextWrite;

    private Fixture() {
      this(Map.of(), null);
    }

    /**
     * @param accessConfig what the storage integration returns, or null to use the STS integration
     *     with a fake STS client
     */
    private Fixture(Map<String, Object> extraConfig, StorageAccessConfig accessConfig) {
      Map<String, Object> config = new HashMap<>(extraConfig);
      config.put("SUPPORTED_S3_CREDENTIAL_VENDING_MECHANISMS", List.of("STS", TEST_MECHANISM));
      // All requests share the files, so closing the FileIO of one request must not affect the
      // next.
      InMemoryFileIO fileIO =
          new InMemoryFileIO() {
            @Override
            public OutputFile newOutputFile(String location) {
              if (beforeNextWrite != null) {
                Runnable action = beforeNextWrite;
                beforeNextWrite = null;
                action.run();
              }
              return super.newOutputFile(location);
            }

            @Override
            public void close() {}
          };
      TestServices.Builder builder =
          TestServices.builder()
              .config(config)
              .withEventDelegator(true)
              .stsClient(stsClient())
              .authorizer(authorizer())
              .fileIOFactorySupplier(() ->
                  (FileIOFactory) (storageAccessConfig, ioImplClassName, properties) -> fileIO);
      if (accessConfig != null) {
        builder.additionalVendingMechanisms(
            Map.of(
                TEST_MECHANISM,
                storageConfig -> (grants, refreshEndpoint, context) -> accessConfig));
      }
      services = builder.build();
      events = (InMemoryEventCollector) services.polarisEventDispatcher();

      createCatalog(accessConfig == null ? null : TEST_MECHANISM);
      services
          .restApi()
          .createNamespace(
              CATALOG,
              CreateNamespaceRequest.builder().withNamespace(NAMESPACE).build(),
              null,
              services.realmContext(),
              services.securityContext())
          .close();
      createTable(TABLE, List.of()).close();
      metadataLocation = createAndDropTable("dropped");
      events.clear();
    }

    private StsClient stsClient() {
      StsClient stsClient = mock(StsClient.class);
      when(stsClient.assumeRole(any(AssumeRoleRequest.class)))
          .thenAnswer(invocation -> {
            mintedCredentials.add(invocation.getArgument(0));
            return AssumeRoleResponse.builder()
                .credentials(
                    Credentials.builder()
                        .accessKeyId(ACCESS_KEY_ID)
                        .secretAccessKey(SECRET_ACCESS_KEY)
                        .sessionToken(SESSION_TOKEN)
                        .expiration(EXPIRES_AT)
                        .build())
                .build();
          });
      return stsClient;
    }

    private PolarisAuthorizer authorizer() {
      PolarisAuthorizer authorizer = mock(PolarisAuthorizer.class);
      doAnswer(
              invocation -> {
                invocation.<AuthorizationState>getArgument(0).resolve();
                return null;
              })
          .when(authorizer)
          .resolveAuthorizationInputs(any(), any(AuthorizationRequest.class));
      when(authorizer.authorize(any(), any(AuthorizationRequest.class)))
          .thenAnswer(invocation ->
              invocation.<AuthorizationRequest>getArgument(1).intents().stream()
                      .anyMatch(intent -> deniedOperations.contains(intent.operation()))
                  ? AuthorizationDecision.deny("denied by the test")
                  : AuthorizationDecision.allow());
      return authorizer;
    }

    private void createCatalog(String mechanism) {
      AwsStorageConfigInfo.Builder storageConfig =
          AwsStorageConfigInfo.builder(StorageConfigInfo.StorageTypeEnum.S3)
              .setRoleArn("arn:aws:iam::123456789012:role/r")
              .setAllowedLocations(List.of(BASE_LOCATION + "/"));
      if (mechanism != null) {
        storageConfig.setCredentialVendingMechanism(mechanism);
      }
      Catalog catalog =
          PolarisCatalog.builder()
              .setType(Catalog.TypeEnum.INTERNAL)
              .setName(CATALOG)
              .setProperties(new CatalogProperties(BASE_LOCATION))
              .setStorageConfigInfo(storageConfig.build())
              .build();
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

    private String createAndDropTable(String table) {
      String location;
      try (Response response = createTable(table, List.of())) {
        location =
            ((LoadTableResponse) response.getEntity()).tableMetadata().metadataFileLocation();
      }
      services
          .restApi()
          .dropTable(
              CATALOG,
              NAMESPACE.toString(),
              table,
              null,
              false,
              services.realmContext(),
              services.securityContext())
          .close();
      return location;
    }

    private Response loadTable(String table, List<String> delegationModes, String ifNoneMatch) {
      return loadTable(table, delegationModes, ifNoneMatch, null);
    }

    private Response loadTable(
        String table, List<String> delegationModes, String ifNoneMatch, String snapshots) {
      return services
          .restApi()
          .loadTable(
              CATALOG,
              NAMESPACE.toString(),
              table,
              delegationModes,
              ifNoneMatch,
              snapshots,
              null,
              services.realmContext(),
              services.securityContext());
    }

    private Response createTable(String table, List<String> delegationModes) {
      return createTable(
          CreateTableRequest.builder().withName(table).withSchema(SCHEMA).build(), delegationModes);
    }

    private Response stageCreateTable(String table, List<String> delegationModes) {
      return createTable(
          CreateTableRequest.builder().withName(table).withSchema(SCHEMA).stageCreate().build(),
          delegationModes);
    }

    private Response createTable(CreateTableRequest request, List<String> delegationModes) {
      return services
          .restApi()
          .createTable(
              CATALOG,
              NAMESPACE.toString(),
              request,
              delegationModes,
              null,
              services.realmContext(),
              services.securityContext());
    }

    private Response registerTable(
        String table, String metadataLocation, List<String> delegationModes) {
      return services
          .restApi()
          .registerTable(
              CATALOG,
              NAMESPACE.toString(),
              ImmutableRegisterTableRequest.builder()
                  .name(table)
                  .metadataLocation(metadataLocation)
                  .build(),
              delegationModes,
              null,
              services.realmContext(),
              services.securityContext());
    }

    private Response loadCredentials(String table) {
      return services
          .restApi()
          .loadCredentials(
              CATALOG,
              NAMESPACE.toString(),
              table,
              null,
              null,
              services.realmContext(),
              services.securityContext());
    }

    private Response setTableProperty(String table) {
      CommitTableRequest request = mock(CommitTableRequest.class);
      when(request.updates())
          .thenReturn(List.of(new MetadataUpdate.SetProperties(Map.of("key", "value"))));
      when(request.requirements()).thenReturn(List.of());
      return services
          .restApi()
          .updateTable(
              CATALOG,
              NAMESPACE.toString(),
              table,
              request,
              null,
              services.realmContext(),
              services.securityContext());
    }

    private void removeLocationFromEntity(String table) {
      PolarisCallContext callContext = services.newCallContext();
      PolarisBaseEntity catalog = readEntity(callContext, null, PolarisEntityType.CATALOG, CATALOG);
      PolarisBaseEntity namespace =
          readEntity(
              callContext, List.of(catalog), PolarisEntityType.NAMESPACE, NAMESPACE.toString());
      List<PolarisEntityCore> path = List.of(catalog, namespace);
      PolarisBaseEntity entity = readEntity(callContext, path, PolarisEntityType.TABLE_LIKE, table);
      Map<String, String> internalProperties = new HashMap<>(entity.getInternalPropertiesAsMap());
      assertThat(internalProperties.remove(IcebergTableLikeEntity.LOCATION)).isNotNull();
      assertThat(
              services
                  .metaStoreManager()
                  .updateEntityPropertiesIfNotChanged(
                      callContext,
                      path,
                      new PolarisBaseEntity.Builder(entity)
                          .internalPropertiesAsMap(internalProperties)
                          .build())
                  .isSuccess())
          .isTrue();
    }

    private PolarisBaseEntity readEntity(
        PolarisCallContext callContext,
        List<PolarisEntityCore> path,
        PolarisEntityType type,
        String name) {
      return services
          .metaStoreManager()
          .readEntityByName(callContext, path, type, PolarisEntitySubType.ANY_SUBTYPE, name)
          .getEntity();
    }

    private List<PolarisEvent> allEvents() {
      return Arrays.stream(PolarisEventType.values())
          .flatMap(type -> events.getAll(type).stream())
          .toList();
    }

    private PolarisEvent singleVendEvent() {
      List<PolarisEvent> vendEvents = events.getAll(PolarisEventType.AFTER_VEND_CREDENTIALS);
      assertThat(vendEvents).hasSize(1);
      return vendEvents.getFirst();
    }

    private void assertNoVendEvent() {
      assertThat(events.getAll(PolarisEventType.AFTER_VEND_CREDENTIALS)).isEmpty();
    }
  }
}
