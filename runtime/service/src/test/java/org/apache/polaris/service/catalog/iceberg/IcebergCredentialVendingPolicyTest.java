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

import static org.apache.polaris.core.config.FeatureConfiguration.ALLOW_CREDENTIAL_VENDING;
import static org.apache.polaris.core.config.FeatureConfiguration.SKIP_CREDENTIAL_SUBSCOPING_INDIRECTION;
import static org.apache.polaris.service.admin.PolarisAuthzTestBase.SCHEMA;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import jakarta.ws.rs.core.Response;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.rest.requests.CreateNamespaceRequest;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.ImmutableRegisterTableRequest;
import org.apache.iceberg.rest.responses.LoadCredentialsResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.polaris.core.admin.model.AwsStorageConfigInfo;
import org.apache.polaris.core.admin.model.Catalog;
import org.apache.polaris.core.admin.model.CatalogProperties;
import org.apache.polaris.core.admin.model.CreateCatalogRequest;
import org.apache.polaris.core.admin.model.ExternalCatalog;
import org.apache.polaris.core.admin.model.PolarisCatalog;
import org.apache.polaris.core.admin.model.StorageConfigInfo;
import org.apache.polaris.core.storage.StorageAccessConfig;
import org.apache.polaris.core.storage.StorageAccessProperty;
import org.apache.polaris.service.TestServices;
import org.apache.polaris.service.catalog.io.FileIOFactory;
import org.apache.polaris.service.exception.IcebergExceptionMapper;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.FieldSource;
import org.junit.jupiter.params.provider.MethodSource;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;
import software.amazon.awssdk.services.sts.model.AssumeRoleResponse;
import software.amazon.awssdk.services.sts.model.Credentials;

/**
 * Tests {@link org.apache.polaris.core.config.FeatureConfiguration#ALLOW_CREDENTIAL_VENDING}: which
 * requests receive storage credentials, and that Polaris keeps its own storage access.
 */
class IcebergCredentialVendingPolicyTest {

  private static final String CATALOG = "test-catalog";
  private static final String CATALOG_LOCATION = "s3://bucket/" + CATALOG;
  private static final Namespace NAMESPACE = Namespace.of("ns");
  private static final String EXISTING_TABLE = "existing";
  private static final String NEW_TABLE = "new";

  private static final String VENDING_NOT_ALLOWED =
      "Credential vending is not enabled for this catalog. Please consult applicable documentation "
          + "for the catalog config property 'polaris.config.allow-credential-vending'";
  private static final String NO_MECHANISM_AVAILABLE =
      "This catalog cannot vend credentials or sign requests; request without "
          + "X-Iceberg-Access-Delegation and configure storage credentials on the client";

  /** Header values that do not ask for delegated access; {@code null} omits the header. */
  private static final List<String> HEADERS_WITHOUT_DELEGATION =
      Arrays.asList(null, "none", "vended-credentials,none", "unknown");

  /** The realm default and the catalog override of the setting; {@code null} leaves it unset. */
  private enum Policy {
    UNSET(null, null, true),
    REALM_DISABLED(false, null, false),
    CATALOG_DISABLED(null, false, false),
    CATALOG_DISABLED_OVERRIDES_REALM(true, false, false),
    CATALOG_ENABLED_OVERRIDES_REALM(false, true, true);

    private final @Nullable Boolean realmValue;
    private final @Nullable Boolean catalogValue;
    private final boolean vendingAllowed;

    Policy(@Nullable Boolean realmValue, @Nullable Boolean catalogValue, boolean vendingAllowed) {
      this.realmValue = realmValue;
      this.catalogValue = catalogValue;
      this.vendingAllowed = vendingAllowed;
    }
  }

  private enum TableOperation {
    LOAD,
    CREATE,
    STAGED_CREATE,
    REGISTER
  }

  private final Map<String, Object> realmConfig = new HashMap<>();
  private final StsClient stsClient = mock(StsClient.class);
  private final List<StorageAccessConfig> serverStorageAccess = new ArrayList<>();
  private final InMemoryFileIO fileIO =
      new InMemoryFileIO() {
        @Override
        public void close() {
          // Shared by all requests of a test.
        }
      };

  private TestServices services;

  @BeforeEach
  void setUp() {
    when(stsClient.assumeRole(any(AssumeRoleRequest.class)))
        .thenReturn(
            AssumeRoleResponse.builder()
                .credentials(
                    Credentials.builder()
                        .accessKeyId("access-key-id")
                        .secretAccessKey("secret-access-key")
                        .sessionToken("session-token")
                        .build())
                .build());
    services =
        TestServices.builder()
            .config(realmConfig)
            .stsClient(stsClient)
            .fileIOFactorySupplier(() ->
                (FileIOFactory)
                    (storageAccessConfig, ioImplClassName, properties) -> {
                      serverStorageAccess.add(storageAccessConfig);
                      return fileIO;
                    })
            .build();
  }

  static Stream<Arguments> policiesAndOperations() {
    return Arrays.stream(Policy.values())
        .flatMap(policy ->
            Arrays.stream(TableOperation.values())
                .map(operation -> Arguments.of(policy, operation)));
  }

  @ParameterizedTest
  @MethodSource("policiesAndOperations")
  void testRequestWithoutDelegationSucceedsWithoutCredentials(
      Policy policy, TableOperation operation) {
    createCatalog(Catalog.TypeEnum.INTERNAL, policy);

    for (String header : HEADERS_WITHOUT_DELEGATION) {
      String newTable = NEW_TABLE + HEADERS_WITHOUT_DELEGATION.indexOf(header);
      assertThat(execute(operation, newTable, header))
          .as("header: %s", header)
          .satisfies(IcebergCredentialVendingPolicyTest::assertNoCredentials);
    }
  }

  static Stream<Arguments> delegationRequests() {
    return policiesAndOperations()
        .flatMap(arguments ->
            Stream.of("vended-credentials", "true", "vended-credentials,remote-signing")
                .map(header -> Arguments.of(arguments.get()[0], arguments.get()[1], header)));
  }

  @ParameterizedTest
  @MethodSource("delegationRequests")
  void testVendedCredentialsRequest(Policy policy, TableOperation operation, String header) {
    createCatalog(Catalog.TypeEnum.INTERNAL, policy);

    if (policy.vendingAllowed) {
      assertThat(execute(operation, NEW_TABLE, header).credentials())
          .singleElement()
          .satisfies(credential ->
              assertThat(credential.config())
                  .containsKey(StorageAccessProperty.AWS_KEY_ID.getPropertyName()));
    } else {
      assertBadRequest(
          () -> execute(operation, NEW_TABLE, header),
          header.contains("remote-signing") ? NO_MECHANISM_AVAILABLE : VENDING_NOT_ALLOWED);
      assertTableDoesNotExist(NEW_TABLE);
    }
  }

  @ParameterizedTest
  @MethodSource("policiesAndOperations")
  void testRemoteSigningRequestIsRejected(Policy policy, TableOperation operation) {
    createCatalog(Catalog.TypeEnum.INTERNAL, policy);

    assertBadRequest(() -> execute(operation, NEW_TABLE, "remote-signing"), NO_MECHANISM_AVAILABLE);
    assertTableDoesNotExist(NEW_TABLE);
  }

  @ParameterizedTest
  @EnumSource(Policy.class)
  void testLoadCredentials(Policy policy) {
    createCatalog(Catalog.TypeEnum.INTERNAL, policy);
    clearInvocations(stsClient);

    if (policy.vendingAllowed) {
      assertThat(loadCredentials(EXISTING_TABLE).credentials()).hasSize(1);
    } else {
      assertBadRequest(() -> loadCredentials(EXISTING_TABLE), VENDING_NOT_ALLOWED);
      verify(stsClient, never()).assumeRole(any(AssumeRoleRequest.class));
    }
  }

  @ParameterizedTest
  @EnumSource(
      value = Policy.class,
      names = {"REALM_DISABLED", "CATALOG_DISABLED"})
  void testVendingDisabledForExternalCatalog(Policy policy) {
    createCatalog(Catalog.TypeEnum.EXTERNAL, policy);

    for (TableOperation operation : List.of(TableOperation.LOAD, TableOperation.REGISTER)) {
      assertBadRequest(
          () -> execute(operation, NEW_TABLE, "vended-credentials"), VENDING_NOT_ALLOWED);
      assertBadRequest(
          () -> execute(operation, NEW_TABLE, "vended-credentials,remote-signing"),
          NO_MECHANISM_AVAILABLE);
      assertTableDoesNotExist(NEW_TABLE);
    }
    assertBadRequest(() -> loadCredentials(EXISTING_TABLE), VENDING_NOT_ALLOWED);

    assertNoCredentials(execute(TableOperation.LOAD, NEW_TABLE, null));
    assertNoCredentials(execute(TableOperation.REGISTER, NEW_TABLE, "none"));
  }

  @ParameterizedTest
  @FieldSource("HEADERS_WITHOUT_DELEGATION")
  void testServerKeepsConfiguredStorageIdentity(@Nullable String header) {
    createCatalog(Catalog.TypeEnum.INTERNAL, Policy.CATALOG_DISABLED);

    for (TableOperation operation :
        List.of(TableOperation.LOAD, TableOperation.REGISTER, TableOperation.CREATE)) {
      serverStorageAccess.clear();
      assertNoCredentials(execute(operation, NEW_TABLE + operation, header));

      assertThat(serverStorageAccess)
          .as("storage access of the server: %s", operation)
          .isNotEmpty()
          .allSatisfy(storageAccessConfig ->
              assertThat(storageAccessConfig.credentials())
                  .containsEntry(
                      StorageAccessProperty.AWS_KEY_ID.getPropertyName(), "access-key-id"));
    }
  }

  @Test
  void testVendingDisabledWhenCredentialSubscopingIsSkipped() {
    realmConfig.put(SKIP_CREDENTIAL_SUBSCOPING_INDIRECTION.key(), true);
    createCatalog(Catalog.TypeEnum.INTERNAL, Policy.CATALOG_DISABLED);

    assertBadRequest(
        () -> execute(TableOperation.LOAD, NEW_TABLE, "vended-credentials"), VENDING_NOT_ALLOWED);
    assertBadRequest(() -> loadCredentials(EXISTING_TABLE), VENDING_NOT_ALLOWED);
  }

  @Test
  void testMissingTableIsReportedBeforeVendingIsChecked() {
    createCatalog(Catalog.TypeEnum.INTERNAL, Policy.CATALOG_DISABLED);

    assertThatThrownBy(() -> loadTable("missing", "vended-credentials"))
        .isInstanceOf(NoSuchTableException.class);
    assertThatThrownBy(() -> loadCredentials("missing")).isInstanceOf(NoSuchTableException.class);
  }

  /** Creates the catalog with one table in it. */
  private void createCatalog(Catalog.TypeEnum type, Policy policy) {
    if (policy.realmValue != null) {
      realmConfig.put(ALLOW_CREDENTIAL_VENDING.key(), policy.realmValue);
    }
    CatalogProperties.Builder properties = CatalogProperties.builder(CATALOG_LOCATION);
    if (policy.catalogValue != null) {
      properties.addProperty(
          ALLOW_CREDENTIAL_VENDING.catalogConfig(), policy.catalogValue.toString());
    }
    StorageConfigInfo storageConfig =
        AwsStorageConfigInfo.builder(StorageConfigInfo.StorageTypeEnum.S3)
            .setRoleArn("arn:aws:iam::123456789012:role/polaris")
            .setAllowedLocations(List.of(CATALOG_LOCATION))
            .build();
    Catalog catalog =
        type == Catalog.TypeEnum.INTERNAL
            ? PolarisCatalog.builder()
                .setType(type)
                .setName(CATALOG)
                .setProperties(properties.build())
                .setStorageConfigInfo(storageConfig)
                .build()
            : ExternalCatalog.builder()
                .setType(type)
                .setName(CATALOG)
                .setProperties(properties.build())
                .setStorageConfigInfo(storageConfig)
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
    services
        .catalogAdapter()
        .newHandler(services.securityContext(), CATALOG)
        .createNamespace(CreateNamespaceRequest.builder().withNamespace(NAMESPACE).build());
    registerTable(EXISTING_TABLE, null);
  }

  /** Executes the operation: on the existing table for a load, otherwise for a new table. */
  private LoadTableResponse execute(
      TableOperation operation, String newTable, @Nullable String header) {
    return switch (operation) {
      case LOAD -> loadTable(EXISTING_TABLE, header);
      case CREATE -> createTable(newTable, false, header);
      case STAGED_CREATE -> createTable(newTable, true, header);
      case REGISTER -> registerTable(newTable, header);
    };
  }

  private LoadTableResponse loadTable(String table, @Nullable String header) {
    return entity(
        LoadTableResponse.class,
        () ->
            services
                .restApi()
                .loadTable(
                    CATALOG,
                    NAMESPACE.toString(),
                    table,
                    headerValues(header),
                    null,
                    "all",
                    null,
                    services.realmContext(),
                    services.securityContext()));
  }

  private LoadTableResponse createTable(String table, boolean staged, @Nullable String header) {
    CreateTableRequest.Builder request =
        CreateTableRequest.builder().withName(table).withSchema(SCHEMA);
    if (staged) {
      request.stageCreate();
    }
    return entity(
        LoadTableResponse.class,
        () ->
            services
                .restApi()
                .createTable(
                    CATALOG,
                    NAMESPACE.toString(),
                    request.build(),
                    headerValues(header),
                    null,
                    services.realmContext(),
                    services.securityContext()));
  }

  private LoadTableResponse registerTable(String table, @Nullable String header) {
    String tableLocation = CATALOG_LOCATION + "/" + NAMESPACE + "/" + table;
    String metadataLocation = tableLocation + "/metadata/v1.metadata.json";
    if (!fileIO.fileExists(metadataLocation)) {
      TableMetadataParser.write(
          TableMetadata.newTableMetadata(
              SCHEMA, PartitionSpec.unpartitioned(), tableLocation, Map.of()),
          fileIO.newOutputFile(metadataLocation));
    }
    return entity(
        LoadTableResponse.class,
        () ->
            services
                .restApi()
                .registerTable(
                    CATALOG,
                    NAMESPACE.toString(),
                    ImmutableRegisterTableRequest.builder()
                        .name(table)
                        .metadataLocation(metadataLocation)
                        .build(),
                    headerValues(header),
                    null,
                    services.realmContext(),
                    services.securityContext()));
  }

  private LoadCredentialsResponse loadCredentials(String table) {
    return entity(
        LoadCredentialsResponse.class,
        () ->
            services
                .restApi()
                .loadCredentials(
                    CATALOG,
                    NAMESPACE.toString(),
                    table,
                    null,
                    null,
                    services.realmContext(),
                    services.securityContext()));
  }

  private static @Nullable List<String> headerValues(@Nullable String header) {
    return header == null ? null : List.of(header);
  }

  private static <T> T entity(Class<T> type, Supplier<Response> request) {
    try (Response response = request.get()) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.OK.getStatusCode());
      return type.cast(response.getEntity());
    }
  }

  private static void assertNoCredentials(LoadTableResponse response) {
    assertThat(response.credentials()).isEmpty();
    assertThat(response.config())
        .doesNotContainKey(StorageAccessProperty.AWS_KEY_ID.getPropertyName());
  }

  private static void assertBadRequest(Runnable request, String message) {
    Throwable thrown = catchThrowable(request::run);
    assertThat(thrown).isInstanceOf(IllegalArgumentException.class).hasMessage(message);
    try (Response response = new IcebergExceptionMapper().toResponse((RuntimeException) thrown)) {
      assertThat(response.getStatus()).isEqualTo(Response.Status.BAD_REQUEST.getStatusCode());
    }
  }

  private void assertTableDoesNotExist(String table) {
    assertThatThrownBy(() ->
            services
                .catalogAdapter()
                .newHandler(services.securityContext(), CATALOG)
                .tableExists(TableIdentifier.of(NAMESPACE, table)))
        .isInstanceOf(NoSuchTableException.class);
  }
}
