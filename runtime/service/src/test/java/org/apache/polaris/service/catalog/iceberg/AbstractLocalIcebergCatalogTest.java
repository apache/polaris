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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Fail.fail;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.azure.core.exception.HttpResponseException;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.cloud.storage.StorageException;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import com.google.common.collect.Streams;
import io.quarkus.test.junit.QuarkusMock;
import io.smallrye.common.annotation.Identifier;
import jakarta.inject.Inject;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Method;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.ContentScanTask;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.NullOrder;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RetryableValidationException;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.UpdateRequirements;
import org.apache.iceberg.UpdateSchema;
import org.apache.iceberg.catalog.CatalogTests;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.ServiceFailureException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.CharSequenceSet;
import org.apache.iceberg.util.JsonUtil;
import org.apache.iceberg.util.LocationUtil;
import org.apache.iceberg.view.ImmutableSQLViewRepresentation;
import org.apache.iceberg.view.ImmutableViewVersion;
import org.apache.iceberg.view.ViewMetadata;
import org.apache.iceberg.view.ViewMetadataParser;
import org.apache.iceberg.view.ViewOperations;
import org.apache.iceberg.view.ViewProperties;
import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.PolarisDiagnostics;
import org.apache.polaris.core.admin.model.AwsStorageConfigInfo;
import org.apache.polaris.core.admin.model.CreateCatalogRequest;
import org.apache.polaris.core.admin.model.StorageConfigInfo;
import org.apache.polaris.core.admin.model.UpdateCatalogRequest;
import org.apache.polaris.core.auth.PolarisAuthorizer;
import org.apache.polaris.core.auth.PolarisPrincipal;
import org.apache.polaris.core.config.FeatureConfiguration;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.context.CallContext;
import org.apache.polaris.core.entity.CatalogEntity;
import org.apache.polaris.core.entity.NamespaceEntity;
import org.apache.polaris.core.entity.PolarisBaseEntity;
import org.apache.polaris.core.entity.PolarisEntity;
import org.apache.polaris.core.entity.PolarisEntityCore;
import org.apache.polaris.core.entity.PolarisEntitySubType;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.entity.PolarisTaskConstants;
import org.apache.polaris.core.entity.TaskEntity;
import org.apache.polaris.core.entity.table.IcebergTableLikeEntity;
import org.apache.polaris.core.exceptions.CommitConflictException;
import org.apache.polaris.core.exceptions.PolarisServiceUnavailableException;
import org.apache.polaris.core.identity.provider.ServiceIdentityProvider;
import org.apache.polaris.core.persistence.MetaStoreManagerFactory;
import org.apache.polaris.core.persistence.PersistenceCommitStateUnknownException;
import org.apache.polaris.core.persistence.PolarisMetaStoreManager;
import org.apache.polaris.core.persistence.SoftDeletedTableExpiration;
import org.apache.polaris.core.persistence.TransactionWorkspaceMetaStoreManager;
import org.apache.polaris.core.persistence.dao.entity.BaseResult;
import org.apache.polaris.core.persistence.dao.entity.DropEntityResult;
import org.apache.polaris.core.persistence.dao.entity.EntityResult;
import org.apache.polaris.core.persistence.pagination.Page;
import org.apache.polaris.core.persistence.pagination.PageToken;
import org.apache.polaris.core.persistence.resolver.ResolutionManifestFactory;
import org.apache.polaris.core.persistence.resolver.ResolverFactory;
import org.apache.polaris.core.secrets.UserSecretsManager;
import org.apache.polaris.core.storage.CredentialVendingContext;
import org.apache.polaris.core.storage.LocationGrant;
import org.apache.polaris.core.storage.PolarisStorageActions;
import org.apache.polaris.core.storage.PolarisStorageIntegrationProvider;
import org.apache.polaris.core.storage.StorageAccessConfig;
import org.apache.polaris.core.storage.StorageAccessProperty;
import org.apache.polaris.core.storage.StorageUtil;
import org.apache.polaris.core.storage.aws.AwsCredentialsStorageIntegration;
import org.apache.polaris.core.storage.aws.AwsStorageConfigurationInfo;
import org.apache.polaris.core.storage.cache.StorageCredentialCache;
import org.apache.polaris.service.admin.PolarisAdminService;
import org.apache.polaris.service.admin.PolarisAdminServiceTestSupport;
import org.apache.polaris.service.catalog.PolarisPassthroughResolutionView;
import org.apache.polaris.service.catalog.io.ExceptionMappingFileIO;
import org.apache.polaris.service.catalog.io.FileIOFactory;
import org.apache.polaris.service.catalog.io.MeasuredFileIOFactory;
import org.apache.polaris.service.catalog.io.StorageAccessConfigProvider;
import org.apache.polaris.service.config.ReservedProperties;
import org.apache.polaris.service.context.catalog.RealmContextHolder;
import org.apache.polaris.service.events.EventAttributes;
import org.apache.polaris.service.events.PolarisEvent;
import org.apache.polaris.service.events.PolarisEventDispatcher;
import org.apache.polaris.service.events.PolarisEventMetadataFactory;
import org.apache.polaris.service.events.PolarisEventType;
import org.apache.polaris.service.events.listeners.PolarisEventListener;
import org.apache.polaris.service.events.listeners.TestPolarisEventListener;
import org.apache.polaris.service.exception.FakeAzureHttpResponse;
import org.apache.polaris.service.exception.IcebergExceptionMapper;
import org.apache.polaris.service.storage.PolarisStorageIntegrationProviderImpl;
import org.apache.polaris.service.task.TableCleanupTaskHandler;
import org.apache.polaris.service.task.TaskExecutor;
import org.apache.polaris.service.task.TaskFileIOSupplier;
import org.apache.polaris.service.task.TaskUtils;
import org.apache.polaris.service.test.TestData;
import org.apache.polaris.service.types.NotificationRequest;
import org.apache.polaris.service.types.NotificationType;
import org.apache.polaris.service.types.TableUpdateNotification;
import org.assertj.core.api.AbstractCollectionAssert;
import org.assertj.core.api.Assertions;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.assertj.core.api.ListAssert;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.assertj.core.configuration.PreferredAssumptionException;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import software.amazon.awssdk.core.exception.NonRetryableException;
import software.amazon.awssdk.core.exception.RetryableException;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;
import software.amazon.awssdk.services.sts.model.AssumeRoleResponse;
import software.amazon.awssdk.services.sts.model.Credentials;

public abstract class AbstractLocalIcebergCatalogTest extends CatalogTests<LocalIcebergCatalog> {
  static {
    org.assertj.core.api.Assumptions.setPreferredAssumptionException(
        PreferredAssumptionException.JUNIT5);
  }

  DeleteFile FILE_A_DELETES =
      FileMetadata.deleteFileBuilder(SPEC)
          .ofPositionDeletes()
          .withPath("/path/to/data-a-deletes.parquet")
          .withFileSizeInBytes(10)
          .withPartitionPath("id_bucket=0") // easy way to set partition data for now
          .withRecordCount(1)
          .build();

  private static final String VIEW_QUERY = "select * from ns1.layer1_table";

  public static final String CATALOG_NAME = "polaris-catalog";
  public static final String STORAGE_LOCATION = "s3://my-bucket/path/to/data";
  public static final String TEST_ACCESS_KEY = "test_access_key";
  public static final String SECRET_ACCESS_KEY = "secret_access_key";
  public static final String SESSION_TOKEN = "session_token";

  public static Map<String, String> TABLE_PREFIXES =
      Map.of(
          CatalogProperties.TABLE_DEFAULT_PREFIX + "default-key1",
          "catalog-default-key1",
          CatalogProperties.TABLE_DEFAULT_PREFIX + "default-key2",
          "catalog-default-key2",
          CatalogProperties.TABLE_DEFAULT_PREFIX + "override-key3",
          "catalog-default-key3",
          CatalogProperties.TABLE_OVERRIDE_PREFIX + "override-key3",
          "catalog-override-key3",
          CatalogProperties.TABLE_OVERRIDE_PREFIX + "override-key4",
          "catalog-override-key4");

  @Inject Clock clock;
  @Inject MetaStoreManagerFactory metaStoreManagerFactory;
  @Inject StorageCredentialCache storageCredentialCache;
  @Inject PolarisStorageIntegrationProvider storageIntegrationProvider;
  @Inject ServiceIdentityProvider serviceIdentityProvider;
  @Inject PolarisDiagnostics diagServices;

  @Inject
  @Identifier("test")
  PolarisEventListener polarisEventListener;

  @Inject PolarisEventMetadataFactory eventMetadataFactory;
  @Inject PolarisMetaStoreManager metaStoreManager;
  @Inject CallContext callContext;
  @Inject RealmConfig realmConfig;
  @Inject RealmContextHolder realmContextHolder;
  @Inject ResolutionManifestFactory resolutionManifestFactory;
  @Inject StorageAccessConfigProvider storageAccessConfigProvider;
  @Inject FileIOFactory fileIOFactory;
  @Inject TaskFileIOSupplier taskFileIOSupplier;
  @Inject PolarisPrincipal authenticatedRoot;
  @Inject UserSecretsManager userSecretsManager;
  @Inject PolarisAuthorizer authorizer;
  @Inject ReservedProperties reservedProperties;
  @Inject ResolverFactory resolverFactory;
  @Inject PolarisEventDispatcher polarisEventDispatcher;

  private LocalIcebergCatalog catalog;
  private String realmName;
  private PolarisCallContext polarisContext;
  private InMemoryFileIO fileIO;
  private PolarisEntity catalogEntity;

  private TestPolarisEventListener testPolarisEventListener;

  @BeforeAll
  public static void setUpMocks() {
    PolarisStorageIntegrationProviderImpl mock =
        Mockito.mock(PolarisStorageIntegrationProviderImpl.class);
    QuarkusMock.installMockForType(mock, PolarisStorageIntegrationProviderImpl.class);
  }

  protected void bootstrapRealm(String realmName) {}

  protected PolarisAdminService newAdminService() {
    return PolarisAdminServiceTestSupport.newAdminService(
        callContext,
        resolutionManifestFactory,
        metaStoreManager,
        userSecretsManager,
        serviceIdentityProvider,
        authenticatedRoot,
        authorizer,
        reservedProperties);
  }

  @BeforeEach
  @SuppressWarnings("unchecked")
  public void before(TestInfo testInfo) {
    storageCredentialCache.invalidateAll();

    realmName =
        "realm_%s_%s"
            .formatted(
                testInfo.getTestMethod().map(Method::getName).orElse("test"), System.nanoTime());
    bootstrapRealm(realmName);

    realmContextHolder.set(() -> realmName);
    polarisContext = callContext.getPolarisCallContext();

    AwsStorageConfigInfo storageConfigModel =
        AwsStorageConfigInfo.builder()
            .setRoleArn("arn:aws:iam::012345678901:role/jdoe")
            .setExternalId("externalId")
            .setUserArn("aws::a:user:arn")
            .setStorageType(StorageConfigInfo.StorageTypeEnum.S3)
            .setAllowedLocations(List.of(STORAGE_LOCATION, "s3://externally-owned-bucket"))
            .build();
    catalogEntity =
        newAdminService()
            .createCatalog(
                new CreateCatalogRequest(
                    new CatalogEntity.Builder()
                        .setName(CATALOG_NAME)
                        .setDefaultBaseLocation(STORAGE_LOCATION)
                        .addProperty(
                            FeatureConfiguration.ALLOW_EXTERNAL_METADATA_FILE_LOCATION
                                .catalogConfig(),
                            "true")
                        .addProperty(
                            FeatureConfiguration.ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(),
                            "true")
                        .addProperty(
                            FeatureConfiguration.DROP_WITH_PURGE_ENABLED.catalogConfig(), "true")
                        .addProperty(
                            FeatureConfiguration.PURGE_VIEW_METADATA_ON_DROP.catalogConfig(),
                            "true")
                        .setStorageConfigurationInfo(realmConfig, storageConfigModel)
                        .build()
                        .asCatalog(serviceIdentityProvider)));

    StsClient stsClient = Mockito.mock(StsClient.class);
    when(stsClient.assumeRole(isA(AssumeRoleRequest.class)))
        .thenReturn(
            AssumeRoleResponse.builder()
                .credentials(
                    Credentials.builder()
                        .accessKeyId(TEST_ACCESS_KEY)
                        .secretAccessKey(SECRET_ACCESS_KEY)
                        .sessionToken(SESSION_TOKEN)
                        .build())
                .build());
    AwsStorageConfigurationInfo mockAwsConfig =
        AwsStorageConfigurationInfo.builder()
            .roleARN("arn:aws:iam::012345678901:role/mock")
            .build();
    AwsCredentialsStorageIntegration storageIntegration =
        new AwsCredentialsStorageIntegration(
            destination -> stsClient,
            config -> Optional.empty(),
            storageCredentialCache,
            mockAwsConfig,
            callContext.getRealmConfig());
    when(storageIntegrationProvider.getStorageIntegration(Mockito.anyList()))
        .thenReturn(storageIntegration);

    this.catalog = initCatalog("my-catalog", ImmutableMap.of());
    testPolarisEventListener = (TestPolarisEventListener) polarisEventListener;
    testPolarisEventListener.clear();
  }

  @AfterEach
  public void after() throws IOException {
    catalog().close();
    metaStoreManager.purge(polarisContext);
  }

  @Override
  protected LocalIcebergCatalog catalog() {
    return catalog;
  }

  /**
   * Initialize a IcebergCatalog for testing.
   *
   * @param catalogName this parameter is currently unused.
   * @param additionalProperties additional properties to apply on top of the default test settings
   * @return a configured instance of IcebergCatalog
   */
  @Override
  protected LocalIcebergCatalog initCatalog(
      String catalogName, Map<String, String> additionalProperties) {
    LocalIcebergCatalog icebergCatalog = newIcebergCatalog(CATALOG_NAME);
    fileIO = new InMemoryFileIO();
    icebergCatalog.setCatalogFileIo(fileIO);
    ImmutableMap.Builder<String, String> propertiesBuilder =
        ImmutableMap.<String, String>builder()
            .put(CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO")
            .putAll(TABLE_PREFIXES)
            .putAll(additionalProperties);
    icebergCatalog.initialize(CATALOG_NAME, propertiesBuilder.buildKeepingLast());
    return icebergCatalog;
  }

  @Override
  protected boolean requiresNamespaceCreate() {
    return true;
  }

  @Override
  protected boolean supportsNestedNamespaces() {
    return true;
  }

  @Override
  protected boolean overridesRequestedLocation() {
    return true;
  }

  @Override
  protected String baseTableLocation(TableIdentifier identifier) {
    // Override the file:/tmp default used by CatalogTests so inherited tests pass locations that
    // fall inside this catalog's allowed S3 locations.
    return STORAGE_LOCATION
        + "/baseTableLocation/"
        + String.join("/", identifier.namespace().levels())
        + "/"
        + identifier.name();
  }

  @Override
  protected boolean supportsNamesWithSlashes() {
    return false;
  }

  protected boolean supportsNotifications() {
    return true;
  }

  protected LocalIcebergCatalog newIcebergCatalog(String catalogName) {
    return newIcebergCatalog(catalogName, metaStoreManager);
  }

  protected LocalIcebergCatalog newIcebergCatalog(
      String catalogName, PolarisMetaStoreManager metaStoreManager) {
    return newIcebergCatalog(catalogName, metaStoreManager, fileIOFactory);
  }

  protected LocalIcebergCatalog newIcebergCatalog(
      String catalogName, PolarisMetaStoreManager metaStoreManager, FileIOFactory fileIOFactory) {
    PolarisPassthroughResolutionView passthroughView =
        new PolarisPassthroughResolutionView(
            resolutionManifestFactory, authenticatedRoot, catalogName);
    TaskExecutor taskExecutor = Mockito.mock(TaskExecutor.class);
    return new LocalIcebergCatalog(
        diagServices,
        resolverFactory,
        metaStoreManager,
        polarisContext,
        passthroughView,
        authenticatedRoot,
        taskExecutor,
        storageAccessConfigProvider,
        fileIOFactory,
        polarisEventDispatcher,
        eventMetadataFactory);
  }

  @Test
  public void testEmptyNamespace() {
    LocalIcebergCatalog catalog = catalog();
    TableIdentifier tableInRootNs = TableIdentifier.of("table");
    String expectedMessage = "Namespace does not exist: ''";

    ThrowingCallable createEmptyNamespace = () -> catalog.createNamespace(Namespace.empty());
    Assertions.assertThatThrownBy(createEmptyNamespace)
        .isInstanceOf(AlreadyExistsException.class)
        .hasMessage("Cannot create root namespace, as it already exists implicitly.");

    ThrowingCallable dropEmptyNamespace = () -> catalog.dropNamespace(Namespace.empty());
    Assertions.assertThatThrownBy(dropEmptyNamespace)
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Cannot drop root namespace");

    ThrowingCallable createTable = () -> catalog.createTable(tableInRootNs, SCHEMA);
    Assertions.assertThatThrownBy(createTable)
        .isInstanceOf(NoSuchNamespaceException.class)
        .hasMessageContaining(expectedMessage);

    ThrowingCallable createView =
        () ->
            catalog
                .buildView(tableInRootNs)
                .withSchema(SCHEMA)
                .withDefaultNamespace(Namespace.empty())
                .withQuery("spark", VIEW_QUERY)
                .create();
    Assertions.assertThatThrownBy(createView)
        .isInstanceOf(NoSuchNamespaceException.class)
        .hasMessageContaining(expectedMessage);

    ThrowingCallable listTables = () -> catalog.listTables(Namespace.empty());
    Assertions.assertThatThrownBy(listTables)
        .isInstanceOf(NoSuchNamespaceException.class)
        .hasMessageContaining(expectedMessage);

    ThrowingCallable listViews = () -> catalog.listViews(Namespace.empty());
    Assertions.assertThatThrownBy(listViews)
        .isInstanceOf(NoSuchNamespaceException.class)
        .hasMessageContaining(expectedMessage);
  }

  @Test
  public void testRenameTableMissingDestinationNamespace() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");

    LocalIcebergCatalog catalog = catalog();
    catalog.createNamespace(NS);

    Assertions.assertThat(catalog.tableExists(TABLE))
        .as("Source table should not exist before create")
        .isFalse();

    catalog.buildTable(TABLE, SCHEMA).create();
    Assertions.assertThat(catalog.tableExists(TABLE))
        .as("Table should exist after create")
        .isTrue();

    Namespace newNamespace = Namespace.of("nonexistent_namespace");
    TableIdentifier renamedTable = TableIdentifier.of(newNamespace, "table_renamed");

    Assertions.assertThat(catalog.namespaceExists(newNamespace))
        .as("Destination namespace should not exist before rename")
        .isFalse();

    Assertions.assertThat(catalog.tableExists(renamedTable))
        .as("Destination table should not exist before rename")
        .isFalse();

    Assertions.assertThatThrownBy(() -> catalog.renameTable(TABLE, renamedTable))
        .isInstanceOf(NoSuchNamespaceException.class)
        .hasMessageContaining("Namespace does not exist");

    Assertions.assertThat(catalog.namespaceExists(newNamespace))
        .as("Destination namespace should not exist after failed rename")
        .isFalse();

    Assertions.assertThat(catalog.tableExists(renamedTable))
        .as("Table should not exist after failed rename")
        .isFalse();
  }

  @Test
  public void testCreateNestedNamespaceUnderMissingParent() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");
    Assumptions.assumeTrue(
        supportsNestedNamespaces(), "Only applicable if nested namespaces are supoprted");

    LocalIcebergCatalog catalog = catalog();

    Namespace child1 = Namespace.of("parent", "child1");

    Assertions.assertThatThrownBy(() -> catalog.createNamespace(child1))
        .isInstanceOf(NoSuchNamespaceException.class)
        .hasMessageContaining("Parent");
  }

  @Test
  public void testConcurrentWritesWithRollbackNonEmptyTable() {
    LocalIcebergCatalog catalog = this.catalog();
    if (this.requiresNamespaceCreate()) {
      catalog.createNamespace(NS);
    }

    Table table = catalog.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC).create();
    this.assertNoFiles(table);

    // commit FILE_A
    catalog.loadTable(TABLE).newFastAppend().appendFile(FILE_A).commit();
    this.assertFiles(catalog.loadTable(TABLE), FILE_A);
    table.refresh();

    long lastSnapshotId = table.currentSnapshot().snapshotId();

    // Apply the deletes based on FILE_A
    // this should conflict when we try to commit without the change.
    RowDelta originalRowDelta =
        table
            .newRowDelta()
            .addDeletes(FILE_A_DELETES)
            .validateFromSnapshot(lastSnapshotId)
            .validateDataFilesExist(List.of(FILE_A.location()));
    // Make client ready with updates, don't reach out to IRC server yet
    Snapshot s = originalRowDelta.apply();
    TableOperations ops = ((BaseTable) catalog.loadTable(TABLE)).operations();
    TableMetadata base = ops.current();
    TableMetadata.Builder update = TableMetadata.buildFrom(base);
    update.setBranchSnapshot(s, "main");
    TableMetadata updatedMetadata = update.build();
    List<MetadataUpdate> updates = updatedMetadata.changes();
    List<UpdateRequirement> requirements = UpdateRequirements.forUpdateTable(base, updates);
    UpdateTableRequest request = UpdateTableRequest.create(TABLE, requirements, updates);

    // replace FILE_A with FILE_B
    // set the snapshot property in the summary to make this snapshot
    // rollback-able.
    catalog
        .loadTable(TABLE)
        .newRewrite()
        .addFile(FILE_B)
        .deleteFile(FILE_A)
        .set("polaris.internal.conflict-resolution.by-operation-type.replace", "rollback")
        .commit();

    try {
      // Now call IRC server to commit delete operation.
      CatalogHandlerUtils catalogHandlerUtils = new CatalogHandlerUtils(5, true);
      catalogHandlerUtils.commit(((BaseTable) catalog.loadTable(TABLE)).operations(), request);
    } catch (Exception e) {
      fail("Rollback Compaction on conflict feature failed : " + e);
    }

    table.refresh();

    // Assert only 2 snapshots and no snapshot of REPLACE left.
    Snapshot currentSnapshot = table.snapshot(table.refs().get("main").snapshotId());
    int totalSnapshots = 1;
    while (currentSnapshot.parentId() != null) {
      // no snapshot in the hierarchy for REPLACE operations
      assertThat(currentSnapshot.operation()).isNotEqualTo(DataOperations.REPLACE);
      currentSnapshot = table.snapshot(currentSnapshot.parentId());
      totalSnapshots += 1;
    }
    assertThat(totalSnapshots).isEqualTo(2);

    // Inspect the files 1 DELETE file i.e. FILE_A_DELETES and 1 DATA FILE FILE_A
    try {
      try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
        List<CharSequence> dataFilePaths =
            Streams.stream(tasks)
                .map(ContentScanTask::file)
                .map(ContentFile::location)
                .collect(Collectors.toList());
        List<CharSequence> deleteFilePaths =
            Streams.stream(tasks)
                .flatMap(t -> t.deletes().stream().map(ContentFile::location))
                .collect(Collectors.toList());
        ((ListAssert)
                Assertions.assertThat(dataFilePaths)
                    .as("Should contain expected number of data files", new Object[0]))
            .hasSize(1);
        ((ListAssert)
                Assertions.assertThat(deleteFilePaths)
                    .as("Should contain expected number of delete files", new Object[0]))
            .hasSize(1);
        ((AbstractCollectionAssert)
                Assertions.assertThat(CharSequenceSet.of(dataFilePaths))
                    .as("Should contain correct file paths", new Object[0]))
            .isEqualTo(
                CharSequenceSet.of(
                    Iterables.transform(Arrays.asList(FILE_A), ContentFile::location)));
        ((AbstractCollectionAssert)
                Assertions.assertThat(CharSequenceSet.of(deleteFilePaths))
                    .as("Should contain correct file paths", new Object[0]))
            .isEqualTo(
                CharSequenceSet.of(
                    Iterables.transform(Arrays.asList(FILE_A_DELETES), ContentFile::location)));
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @Test
  public void commitSurfacesRetryableValidationFailureAsRetryableCommitConflict() {
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    TableMetadata base =
        TableMetadata.newTableMetadata(
            schema, PartitionSpec.unpartitioned(), "file:///tmp/t", Map.of());
    TableOperations ops = mock(TableOperations.class);
    when(ops.current()).thenReturn(base);

    // Stands in for the RetryableValidationException addSnapshot raises under a concurrent commit.
    MetadataUpdate retryableUpdate =
        new MetadataUpdate() {
          @Override
          public void applyTo(TableMetadata.Builder metadataBuilder) {
            throw new RetryableValidationException(
                "Cannot add snapshot with sequence number 6 older than last sequence number 6");
          }

          @Override
          public void applyTo(ViewMetadata.Builder viewMetadataBuilder) {
            throw new UnsupportedOperationException();
          }
        };

    UpdateTableRequest request = new UpdateTableRequest(List.of(), List.of(retryableUpdate));
    CatalogHandlerUtils catalogHandlerUtils = new CatalogHandlerUtils(5, false);

    assertThatThrownBy(() -> catalogHandlerUtils.commit(ops, request))
        .isInstanceOf(CommitFailedException.class)
        // RetryableValidationException must not leak: it is a ValidationException, which maps to
        // 400.
        .isNotInstanceOf(ValidationException.class)
        .hasMessageContaining("Validation failed, please retry");
  }

  @Test
  public void commitWithRollbackEnabledReportsConflictOnTableWithoutSnapshots() {
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    TableMetadata base =
        TableMetadata.newTableMetadata(
            schema, PartitionSpec.unpartitioned(), "file:///tmp/t", Map.of());
    TableOperations ops = mock(TableOperations.class);
    when(ops.current()).thenReturn(base);

    // A stale requirement against a table that has no snapshot yet.
    UpdateTableRequest request =
        new UpdateTableRequest(
            List.of(new UpdateRequirement.AssertCurrentSchemaID(base.currentSchemaId() + 1)),
            List.of(new MetadataUpdate.SetProperties(Map.of("k", "v"))));
    CatalogHandlerUtils catalogHandlerUtils = new CatalogHandlerUtils(5, true);

    assertThatThrownBy(() -> catalogHandlerUtils.commit(ops, request))
        .isInstanceOf(CommitFailedException.class)
        .hasMessageContaining("Requirement failed: current schema changed");
  }

  @Test
  public void commitWithRollbackEnabledReportsConflictOnConcurrentBranchCreation() {
    LocalIcebergCatalog catalog = this.catalog();
    if (this.requiresNamespaceCreate()) {
      catalog.createNamespace(NS);
    }

    Table table = catalog.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC).create();
    table.newFastAppend().appendFile(FILE_A).commit();
    table.refresh();

    // The client stages a snapshot on a branch that does not exist yet, so the request carries
    // an AssertRefSnapshotID requirement without a snapshot id.
    Snapshot s = table.newFastAppend().appendFile(FILE_B).toBranch("audit").apply();
    TableMetadata base = ((BaseTable) catalog.loadTable(TABLE)).operations().current();
    TableMetadata.Builder update = TableMetadata.buildFrom(base);
    update.setBranchSnapshot(s, "audit");
    List<MetadataUpdate> updates = update.build().changes();
    UpdateTableRequest request =
        UpdateTableRequest.create(TABLE, UpdateRequirements.forUpdateTable(base, updates), updates);

    // Another writer creates the branch first.
    Table concurrent = catalog.loadTable(TABLE);
    concurrent
        .manageSnapshots()
        .createBranch("audit", concurrent.currentSnapshot().snapshotId())
        .commit();

    CatalogHandlerUtils catalogHandlerUtils = new CatalogHandlerUtils(5, true);
    assertThatThrownBy(() ->
            catalogHandlerUtils.commit(
                ((BaseTable) catalog.loadTable(TABLE)).operations(), request))
        .isInstanceOf(CommitFailedException.class)
        .hasMessageContaining("branch audit was created concurrently");
  }

  @Test
  public void commitWithRollbackEnabledReportsConflictOnConcurrentBranchRemoval() {
    LocalIcebergCatalog catalog = this.catalog();
    if (this.requiresNamespaceCreate()) {
      catalog.createNamespace(NS);
    }

    Table table = catalog.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC).create();
    table.newFastAppend().appendFile(FILE_A).commit();
    table.manageSnapshots().createBranch("audit", table.currentSnapshot().snapshotId()).commit();
    table.refresh();

    // The client stages a snapshot on the existing branch.
    Snapshot s = table.newFastAppend().appendFile(FILE_B).toBranch("audit").apply();
    TableMetadata base = ((BaseTable) catalog.loadTable(TABLE)).operations().current();
    TableMetadata.Builder update = TableMetadata.buildFrom(base);
    update.setBranchSnapshot(s, "audit");
    List<MetadataUpdate> updates = update.build().changes();
    UpdateTableRequest request =
        UpdateTableRequest.create(TABLE, UpdateRequirements.forUpdateTable(base, updates), updates);

    // Another writer removes the branch first.
    catalog.loadTable(TABLE).manageSnapshots().removeBranch("audit").commit();

    CatalogHandlerUtils catalogHandlerUtils = new CatalogHandlerUtils(5, true);
    assertThatThrownBy(() ->
            catalogHandlerUtils.commit(
                ((BaseTable) catalog.loadTable(TABLE)).operations(), request))
        .isInstanceOf(CommitFailedException.class)
        .hasMessageContaining("audit is missing");
  }

  @Test
  public void testConcurrentWritesWithRollbackWithNonReplaceSnapshotInBetween() {
    LocalIcebergCatalog catalog = this.catalog();
    if (this.requiresNamespaceCreate()) {
      catalog.createNamespace(NS);
    }

    Table table = catalog.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC).create();
    this.assertNoFiles(table);

    // commit FILE_A
    catalog.loadTable(TABLE).newFastAppend().appendFile(FILE_A).commit();
    this.assertFiles(catalog.loadTable(TABLE), FILE_A);
    table.refresh();

    long lastSnapshotId = table.currentSnapshot().snapshotId();

    // Apply the deletes based on FILE_A
    // this should conflict when we try to commit without the change.
    RowDelta originalRowDelta =
        table
            .newRowDelta()
            .addDeletes(FILE_A_DELETES)
            .validateFromSnapshot(lastSnapshotId)
            .validateDataFilesExist(List.of(FILE_A.location()));
    // Make client ready with updates, don't reach out to IRC server yet
    Snapshot s = originalRowDelta.apply();
    TableOperations ops = ((BaseTable) catalog.loadTable(TABLE)).operations();
    TableMetadata base = ops.current();
    TableMetadata.Builder update = TableMetadata.buildFrom(base);
    update.setBranchSnapshot(s, "main");
    TableMetadata updatedMetadata = update.build();
    List<MetadataUpdate> updates = updatedMetadata.changes();
    List<UpdateRequirement> requirements = UpdateRequirements.forUpdateTable(base, updates);
    UpdateTableRequest request = UpdateTableRequest.create(TABLE, requirements, updates);

    // replace FILE_A with FILE_B
    // commit the transaction.
    catalog
        .loadTable(TABLE)
        .newRewrite()
        .addFile(FILE_B)
        .deleteFile(FILE_A)
        .set("polaris.internal.conflict-resolution.by-operation-type.replace", "rollback")
        .commit();

    // commit FILE_C
    catalog.loadTable(TABLE).newFastAppend().appendFile(FILE_C).commit();
    CatalogHandlerUtils catalogHandlerUtils = new CatalogHandlerUtils(5, true);
    Assertions.assertThatThrownBy(() ->
            catalogHandlerUtils.commit(
                ((BaseTable) catalog.loadTable(TABLE)).operations(), request))
        .isInstanceOf(CommitFailedException.class)
        .hasMessageContaining("Requirement failed: branch main has changed");

    table.refresh();

    // Assert only 3 snapshots
    Snapshot currentSnapshot = table.snapshot(table.refs().get("main").snapshotId());
    int totalSnapshots = 1;
    while (currentSnapshot.parentId() != null) {
      currentSnapshot = table.snapshot(currentSnapshot.parentId());
      totalSnapshots += 1;
    }
    assertThat(totalSnapshots).isEqualTo(3);
    this.assertFiles(catalog.loadTable(TABLE), FILE_B, FILE_C);
  }

  @Test
  public void
      testConcurrentWritesWithRollbackEnableWithToRollbackSnapshotReferencedByOtherBranch() {
    LocalIcebergCatalog catalog = this.catalog();
    if (this.requiresNamespaceCreate()) {
      catalog.createNamespace(NS);
    }

    Table table = catalog.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC).create();
    this.assertNoFiles(table);

    // commit FILE_A
    catalog.loadTable(TABLE).newFastAppend().appendFile(FILE_A).commit();
    this.assertFiles(catalog.loadTable(TABLE), FILE_A);
    table.refresh();

    long lastSnapshotId = table.currentSnapshot().snapshotId();

    // Apply the deletes based on FILE_A
    // this should conflict when we try to commit without the change.
    RowDelta originalRowDelta =
        table
            .newRowDelta()
            .addDeletes(FILE_A_DELETES)
            .validateFromSnapshot(lastSnapshotId)
            .validateDataFilesExist(List.of(FILE_A.location()));
    // Make client ready with updates, don't reach out to IRC server yet
    Snapshot s = originalRowDelta.apply();
    TableOperations ops = ((BaseTable) catalog.loadTable(TABLE)).operations();
    TableMetadata base = ops.current();
    TableMetadata.Builder update = TableMetadata.buildFrom(base);
    update.setBranchSnapshot(s, "main");
    TableMetadata updatedMetadata = update.build();
    List<MetadataUpdate> updates = updatedMetadata.changes();
    List<UpdateRequirement> requirements = UpdateRequirements.forUpdateTable(base, updates);
    UpdateTableRequest request = UpdateTableRequest.create(TABLE, requirements, updates);

    // replace FILE_A with FILE_B
    catalog
        .loadTable(TABLE)
        .newRewrite()
        .addFile(FILE_B)
        .deleteFile(FILE_A)
        .set("polaris.internal.conflict-resolution.by-operation-type.replace", "rollback")
        .commit();

    Table t = catalog.loadTable(TABLE);
    // add another branch B
    t.manageSnapshots()
        .createBranch("non-main")
        .setCurrentSnapshot(t.currentSnapshot().snapshotId())
        .commit();
    // now add more files to non-main branch
    catalog.loadTable(TABLE).newFastAppend().appendFile(FILE_C).toBranch("non-main").commit();
    CatalogHandlerUtils catalogHandlerUtils = new CatalogHandlerUtils(5, true);
    Assertions.assertThatThrownBy(() ->
            catalogHandlerUtils.commit(
                ((BaseTable) catalog.loadTable(TABLE)).operations(), request))
        .isInstanceOf(CommitFailedException.class)
        .hasMessageContaining("Requirement failed: branch main has changed");

    table.refresh();

    // Assert only 3 snapshots
    Snapshot currentSnapshot = table.snapshot(table.refs().get("main").snapshotId());
    int totalSnapshots = 1;
    while (currentSnapshot.parentId() != null) {
      currentSnapshot = table.snapshot(currentSnapshot.parentId());
      totalSnapshots += 1;
    }
    assertThat(totalSnapshots).isEqualTo(2);
    this.assertFiles(catalog.loadTable(TABLE), FILE_B);
  }

  @Test
  public void testConcurrentWritesWithRollbackWithConcurrentWritesToDifferentBranches() {
    LocalIcebergCatalog catalog = this.catalog();
    if (this.requiresNamespaceCreate()) {
      catalog.createNamespace(NS);
    }

    Table table = catalog.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC).create();
    this.assertNoFiles(table);

    // commit FILE_A to main branch
    catalog.loadTable(TABLE).newFastAppend().appendFile(FILE_A).commit();
    this.assertFiles(catalog.loadTable(TABLE), FILE_A);
    table.refresh();

    Table t = catalog.loadTable(TABLE);
    // add another branch B
    t.manageSnapshots()
        .createBranch("non-main")
        .setCurrentSnapshot(t.currentSnapshot().snapshotId())
        .commit();

    long lastSnapshotId = table.currentSnapshot().snapshotId();

    // Apply the deletes based on FILE_A
    // this should conflict when we try to commit without the change.
    RowDelta originalRowDelta =
        table
            .newRowDelta()
            .addDeletes(FILE_A_DELETES)
            .validateFromSnapshot(lastSnapshotId)
            .validateDataFilesExist(List.of(FILE_A.location()));
    // Make client ready with updates, don't reach out to IRC server yet
    Snapshot s = originalRowDelta.apply();
    TableOperations ops = ((BaseTable) catalog.loadTable(TABLE)).operations();
    TableMetadata base = ops.current();
    TableMetadata.Builder update = TableMetadata.buildFrom(base);
    update.setBranchSnapshot(s, "main");
    TableMetadata updatedMetadata = update.build();
    List<MetadataUpdate> updates = updatedMetadata.changes();
    List<UpdateRequirement> requirements = UpdateRequirements.forUpdateTable(base, updates);
    UpdateTableRequest request = UpdateTableRequest.create(TABLE, requirements, updates);

    // replace FILE_A with FILE_B on main branch
    catalog
        .loadTable(TABLE)
        .newRewrite()
        .addFile(FILE_B)
        .deleteFile(FILE_A)
        .set("polaris.internal.conflict-resolution.by-operation-type.replace", "rollback")
        .commit();

    // now add more files to non-main branch, this will make sequence number non monotonic for main
    // branch
    catalog.loadTable(TABLE).newFastAppend().appendFile(FILE_C).toBranch("non-main").commit();
    CatalogHandlerUtils catalogHandlerUtils = new CatalogHandlerUtils(5, true);
    Assertions.assertThatThrownBy(() ->
            catalogHandlerUtils.commit(
                ((BaseTable) catalog.loadTable(TABLE)).operations(), request))
        .isInstanceOf(CommitFailedException.class)
        .hasMessageContaining("Requirement failed: branch main has changed");

    table.refresh();

    // Assert only 3 snapshots
    Snapshot currentSnapshot = table.snapshot(table.refs().get("main").snapshotId());
    int totalSnapshots = 1;
    while (currentSnapshot.parentId() != null) {
      currentSnapshot = table.snapshot(currentSnapshot.parentId());
      totalSnapshots += 1;
    }
    assertThat(totalSnapshots).isEqualTo(2);
    this.assertFiles(catalog.loadTable(TABLE), FILE_B);
  }

  @Test
  public void testCommitRetriesWithRefreshOnFailure() {
    LocalIcebergCatalog catalog = this.catalog();
    if (this.requiresNamespaceCreate()) {
      catalog.createNamespace(NS);
    }

    catalog.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC).create();
    catalog.loadTable(TABLE).newFastAppend().appendFile(FILE_A).commit();

    TableOperations realOps = ((BaseTable) catalog.loadTable(TABLE)).operations();
    List<MetadataUpdate> updates =
        List.of(new MetadataUpdate.SetProperties(Map.of("test-key", "test-value")));
    List<UpdateRequirement> requirements =
        List.of(new UpdateRequirement.AssertTableUUID(realOps.current().uuid()));
    UpdateTableRequest request = UpdateTableRequest.create(TABLE, requirements, updates);

    TableOperations spyOps = spy(realOps);
    AtomicBoolean firstCommit = new AtomicBoolean(true);
    doAnswer(
            invocation -> {
              if (firstCommit.compareAndSet(true, false)) {
                // Perform a real concurrent modification through the catalog
                catalog.loadTable(TABLE).newFastAppend().appendFile(FILE_B).commit();
                throw new CommitFailedException("concurrent modification detected");
              }
              return invocation.callRealMethod();
            })
        .when(spyOps)
        .commit(any(), any());

    CatalogHandlerUtils catalogHandlerUtils = new CatalogHandlerUtils(5, false);
    TableMetadata result = catalogHandlerUtils.commit(spyOps, request);

    Mockito.verify(spyOps, Mockito.atLeastOnce()).refresh();
    Assertions.assertThat(result.properties()).containsEntry("test-key", "test-value");
  }

  @Test
  public void testValidateNotificationWhenTableAndNamespacesDontExist() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");
    Assumptions.assumeTrue(
        supportsNestedNamespaces(), "Only applicable if nested namespaces are supported");
    Assumptions.assumeTrue(
        supportsNotifications(), "Only applicable if notifications are supported");

    final String tableLocation = "s3://externally-owned-bucket/validate_table/";
    final String tableMetadataLocation = tableLocation + "metadata/v1.metadata.json";
    LocalIcebergCatalog catalog = catalog();

    Namespace namespace = Namespace.of("parent", "child1");
    TableIdentifier table = TableIdentifier.of(namespace, "table");

    // For a VALIDATE request we can pass in a full metadata JSON filename or just the table's
    // metadata directory; either way the path will be validated to be under the allowed locations,
    // but any actual metadata JSON file will not be accessed.
    NotificationRequest request = new NotificationRequest();
    request.setNotificationType(NotificationType.VALIDATE);
    TableUpdateNotification update = new TableUpdateNotification();
    update.setMetadataLocation(tableMetadataLocation);
    update.setTableName(table.name());
    update.setTableUuid(UUID.randomUUID().toString());
    update.setTimestamp(230950845L);
    request.setPayload(update);

    // We should be able to send the notification without creating the metadata file since it's
    // only validating the ability to send the CREATE/UPDATE notification possibly before actually
    // creating the table at all on the remote catalog.
    Assertions.assertThat(catalog.sendNotification(table, request))
        .as("Notification should be sent successfully")
        .isTrue();
    Assertions.assertThat(catalog.namespaceExists(namespace))
        .as("Intermediate namespaces should not be created")
        .isFalse();
    Assertions.assertThat(catalog.tableExists(table))
        .as("Table should not be created for a VALIDATE notification")
        .isFalse();

    // Now also check that despite creating the metadata file, the validation call still doesn't
    // create any namespaces or tables.
    fileIO.addFile(
        tableMetadataLocation,
        TableMetadataParser.toJson(createSampleTableMetadata(tableLocation)).getBytes(UTF_8));

    Assertions.assertThat(catalog.sendNotification(table, request))
        .as("Notification should be sent successfully")
        .isTrue();
    Assertions.assertThat(catalog.namespaceExists(namespace))
        .as("Intermediate namespaces should not be created")
        .isFalse();
    Assertions.assertThat(catalog.tableExists(table))
        .as("Table should not be created for a VALIDATE notification")
        .isFalse();
  }

  @Test
  public void testValidateNotificationInDisallowedLocation() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");
    Assumptions.assumeTrue(
        supportsNestedNamespaces(), "Only applicable if nested namespaces are supported");
    Assumptions.assumeTrue(
        supportsNotifications(), "Only applicable if notifications are supported");

    // The location of the metadata JSON file specified in the create will be forbidden.
    // For a VALIDATE call we can pass in the metadata/ prefix itself instead of a metadata JSON
    // filename.
    final String tableLocation = "s3://forbidden-table-location/table/";
    final String tableMetadataLocation = tableLocation + "metadata/";
    LocalIcebergCatalog catalog = catalog();

    Namespace namespace = Namespace.of("parent", "child1");
    TableIdentifier table = TableIdentifier.of(namespace, "table");

    NotificationRequest request = new NotificationRequest();
    request.setNotificationType(NotificationType.VALIDATE);
    TableUpdateNotification update = new TableUpdateNotification();
    update.setMetadataLocation(tableMetadataLocation);
    update.setTableName(table.name());
    update.setTableUuid(UUID.randomUUID().toString());
    update.setTimestamp(230950845L);
    request.setPayload(update);

    Assertions.assertThatThrownBy(() -> catalog.sendNotification(table, request))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("Invalid location");
  }

  @Test
  public void testValidateNotificationFailToCreateFileIO() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");
    Assumptions.assumeTrue(
        supportsNestedNamespaces(), "Only applicable if nested namespaces are supported");
    Assumptions.assumeTrue(
        supportsNotifications(), "Only applicable if notifications are supported");

    // The location of the metadata JSON file specified in the create will be allowed, but
    // we'll inject a separate ForbiddenException during FileIO instantiation.
    // For a VALIDATE call we can pass in the metadata/ prefix itself instead of a metadata JSON
    // filename.
    final String tableLocation = "s3://externally-owned-bucket/validate_table/";
    final String tableMetadataLocation = tableLocation + "metadata/";
    FileIOFactory fileIOFactory = spy(this.fileIOFactory);
    LocalIcebergCatalog catalog =
        newIcebergCatalog(catalog().name(), metaStoreManager, fileIOFactory);
    catalog.initialize(
        CATALOG_NAME,
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));

    Namespace namespace = Namespace.of("parent", "child1");
    TableIdentifier table = TableIdentifier.of(namespace, "table");

    NotificationRequest request = new NotificationRequest();
    request.setNotificationType(NotificationType.VALIDATE);
    TableUpdateNotification update = new TableUpdateNotification();
    update.setMetadataLocation(tableMetadataLocation);
    update.setTableName(table.name());
    update.setTableUuid(UUID.randomUUID().toString());
    update.setTimestamp(230950845L);
    request.setPayload(update);

    doThrow(new ForbiddenException("Fake failure applying downscoped credentials"))
        .when(fileIOFactory)
        .loadFileIO(any(), any(), any());
    Assertions.assertThatThrownBy(() -> catalog.sendNotification(table, request))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("Fake failure applying downscoped credentials");
  }

  @Test
  public void testUpdateNotificationWhenTableAndNamespacesDontExist() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");
    Assumptions.assumeTrue(
        supportsNestedNamespaces(), "Only applicable if nested namespaces are supported");
    Assumptions.assumeTrue(
        supportsNotifications(), "Only applicable if notifications are supported");

    final String tableLocation = "s3://externally-owned-bucket/table/";
    final String tableMetadataLocation = tableLocation + "metadata/v1.metadata.json";
    LocalIcebergCatalog catalog = catalog();

    Namespace namespace = Namespace.of("parent", "child1");
    TableIdentifier table = TableIdentifier.of(namespace, "table");

    NotificationRequest request = new NotificationRequest();
    request.setNotificationType(NotificationType.UPDATE);
    TableUpdateNotification update = new TableUpdateNotification();
    update.setMetadataLocation(tableMetadataLocation);
    update.setTableName(table.name());
    update.setTableUuid(UUID.randomUUID().toString());
    update.setTimestamp(230950845L);
    request.setPayload(update);

    fileIO.addFile(
        tableMetadataLocation,
        TableMetadataParser.toJson(createSampleTableMetadata(tableLocation)).getBytes(UTF_8));

    Assertions.assertThat(catalog.sendNotification(table, request))
        .as("Notification should be sent successfully")
        .isTrue();
    Assertions.assertThat(catalog.namespaceExists(namespace))
        .as("Intermediate namespaces should be created")
        .isTrue();
    Assertions.assertThat(catalog.tableExists(table))
        .as("Table should be created on receiving notification")
        .isTrue();
  }

  @Test
  public void testUpdateNotificationWhenTableAndNamespacesDontExistNamespaceRaceCondition() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");
    Assumptions.assumeTrue(
        supportsNestedNamespaces(), "Only applicable if nested namespaces are supported");
    Assumptions.assumeTrue(
        supportsNotifications(), "Only applicable if notifications are supported");

    final String tableLocation = "s3://externally-owned-bucket/table/";
    final String tableMetadataLocation = tableLocation + "metadata/v1.metadata.json";

    // Use a spy so we can inject a concurrency error
    PolarisMetaStoreManager spyMetaStore = spy(metaStoreManager);
    LocalIcebergCatalog catalog = newIcebergCatalog(CATALOG_NAME, spyMetaStore);
    catalog.initialize(
        CATALOG_NAME,
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));

    Namespace namespace = Namespace.of("parent", "child1");
    TableIdentifier table = TableIdentifier.of(namespace, "table");

    NotificationRequest request = new NotificationRequest();
    request.setNotificationType(NotificationType.UPDATE);
    TableUpdateNotification update = new TableUpdateNotification();
    update.setMetadataLocation(tableMetadataLocation);
    update.setTableName(table.name());
    update.setTableUuid(UUID.randomUUID().toString());
    update.setTimestamp(230950845L);
    request.setPayload(update);

    fileIO.addFile(
        tableMetadataLocation,
        TableMetadataParser.toJson(createSampleTableMetadata(tableLocation)).getBytes(UTF_8));

    // Always invoke the real underlying method, but if it's a namespace we'll return
    // ENTITY_ALREADY_EXISTS after doing so to simulate a different concurrent caller having
    // been the one to succeed creating the namespace first.
    doAnswer(
            invocation -> {
              PolarisEntity entity = (PolarisEntity) invocation.getArgument(2);
              EntityResult result = (EntityResult) invocation.callRealMethod();
              if (entity.getType() == PolarisEntityType.NAMESPACE) {
                return new EntityResult(
                    BaseResult.ReturnStatus.ENTITY_ALREADY_EXISTS,
                    PolarisEntitySubType.NULL_SUBTYPE.getCode());
              } else {
                return result;
              }
            })
        .when(spyMetaStore)
        .createEntityIfNotExists(any(), any(), any());

    Assertions.assertThat(catalog.sendNotification(table, request))
        .as("Notification should be sent successfully")
        .isTrue();
    Assertions.assertThat(catalog.namespaceExists(namespace))
        .as("Intermediate namespaces should be created")
        .isTrue();
    Assertions.assertThat(catalog.tableExists(table))
        .as("Table should be created on receiving notification")
        .isTrue();
  }

  @Test
  public void testUpdateNotificationCreateTableInDisallowedLocation() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");
    Assumptions.assumeTrue(
        supportsNestedNamespaces(), "Only applicable if nested namespaces are supported");
    Assumptions.assumeTrue(
        supportsNotifications(), "Only applicable if notifications are supported");

    // The location of the metadata JSON file specified in the create will be forbidden.
    final String tableLocation = "s3://forbidden-table-location/table/";
    final String tableMetadataLocation = tableLocation + "metadata/v1.metadata.json";
    LocalIcebergCatalog catalog = catalog();

    Namespace namespace = Namespace.of("parent", "child1");
    TableIdentifier table = TableIdentifier.of(namespace, "table");

    NotificationRequest request = new NotificationRequest();
    request.setNotificationType(NotificationType.UPDATE);
    TableUpdateNotification update = new TableUpdateNotification();
    update.setMetadataLocation(tableMetadataLocation);
    update.setTableName(table.name());
    update.setTableUuid(UUID.randomUUID().toString());
    update.setTimestamp(230950845L);
    request.setPayload(update);

    fileIO.addFile(
        tableMetadataLocation,
        TableMetadataParser.toJson(createSampleTableMetadata(tableLocation)).getBytes(UTF_8));

    Assertions.assertThatThrownBy(() -> catalog.sendNotification(table, request))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("Invalid location");
  }

  @Test
  public void testNotificationInDisallowedLocationCreatesNoNamespaces() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");
    Assumptions.assumeTrue(
        supportsNestedNamespaces(), "Only applicable if nested namespaces are supported");
    Assumptions.assumeTrue(
        supportsNotifications(), "Only applicable if notifications are supported");

    // A notification whose metadata location is outside the catalog's allowed locations must be
    // rejected before any parent namespaces are auto-created, so it cannot leave orphaned
    // namespaces behind.
    final String tableLocation = "s3://forbidden-table-location/table/";
    final String tableMetadataLocation = tableLocation + "metadata/v1.metadata.json";
    LocalIcebergCatalog catalog = catalog();

    Namespace namespace = Namespace.of("parent", "child1");
    TableIdentifier table = TableIdentifier.of(namespace, "table");

    NotificationRequest request = new NotificationRequest();
    request.setNotificationType(NotificationType.UPDATE);
    TableUpdateNotification update = new TableUpdateNotification();
    update.setMetadataLocation(tableMetadataLocation);
    update.setTableName(table.name());
    update.setTableUuid(UUID.randomUUID().toString());
    update.setTimestamp(230950845L);
    request.setPayload(update);

    fileIO.addFile(
        tableMetadataLocation,
        TableMetadataParser.toJson(createSampleTableMetadata(tableLocation)).getBytes(UTF_8));

    Assertions.assertThatThrownBy(() -> catalog.sendNotification(table, request))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("Invalid location");

    Assertions.assertThat(catalog.namespaceExists(namespace))
        .as("Child namespace must not be created when the notification location is disallowed")
        .isFalse();
    Assertions.assertThat(catalog.namespaceExists(Namespace.of("parent")))
        .as("Parent namespace must not be created when the notification location is disallowed")
        .isFalse();
  }

  @Test
  public void testCreateNotificationCreateTableInExternalLocation() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");
    Assumptions.assumeTrue(
        supportsNestedNamespaces(), "Only applicable if nested namespaces are supported");
    Assumptions.assumeTrue(
        supportsNotifications(), "Only applicable if notifications are supported");

    // The location of the metadata JSON file specified is outside of the table's base location
    // according to the
    // metadata. We assume this is fraudulent and disallowed
    final String tableSuffix = UUID.randomUUID().toString();
    final String tableLocation =
        String.format("s3://my-bucket/path/to/data/my_table_%s/", tableSuffix);
    final String tableMetadataLocation = tableLocation + "metadata/v1.metadata.json";
    final String anotherTableLocation =
        String.format("s3://my-bucket/path/to/data/another_table_%s/", tableSuffix);

    updateCatalogProperties(
        Map.of(
            FeatureConfiguration.ALLOW_EXTERNAL_METADATA_FILE_LOCATION.catalogConfig(), "false",
            FeatureConfiguration.ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "true"));
    LocalIcebergCatalog catalog = catalog();
    TableMetadata tableMetadata =
        TableMetadata.buildFromEmpty()
            .assignUUID()
            .setLocation(anotherTableLocation)
            .addSchema(SCHEMA)
            .addPartitionSpec(PartitionSpec.unpartitioned())
            .addSortOrder(SortOrder.unsorted())
            .build();
    TableMetadataParser.write(tableMetadata, fileIO.newOutputFile(tableMetadataLocation));

    Namespace namespace = Namespace.of("parent", "child1");
    TableIdentifier table = TableIdentifier.of(namespace, "my_table");

    NotificationRequest request = new NotificationRequest();
    request.setNotificationType(NotificationType.CREATE);
    TableUpdateNotification update = new TableUpdateNotification();
    update.setMetadataLocation(tableMetadataLocation);
    update.setTableName(table.name());
    update.setTableUuid(UUID.randomUUID().toString());
    update.setTimestamp(230950845L);
    request.setPayload(update);

    Assertions.assertThatThrownBy(() -> catalog.sendNotification(table, request))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("is not allowed outside of table location");
  }

  @Test
  public void testCreateNotificationCreateTableOutsideOfMetadataLocation() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");
    Assumptions.assumeTrue(
        supportsNestedNamespaces(), "Only applicable if nested namespaces are supported");
    Assumptions.assumeTrue(
        supportsNotifications(), "Only applicable if notifications are supported");

    final String tableSuffix = UUID.randomUUID().toString();
    // The location of the metadata JSON file specified is outside of the table's metadata directory
    // according to the
    // metadata. We assume this is fraudulent and disallowed
    final String tableLocation =
        String.format("s3://my-bucket/path/to/data/my_table_%s/", tableSuffix);
    final String tableMetadataLocation = tableLocation + "metadata/v3.metadata.json";

    // this passes the first validation, since it's within the namespace subdirectory, but
    // the location is in another table's subdirectory
    final String anotherTableLocation =
        String.format("s3://my-bucket/path/to/data/another_table_%s", tableSuffix);

    updateCatalogProperties(
        Map.of(
            FeatureConfiguration.ALLOW_EXTERNAL_METADATA_FILE_LOCATION.catalogConfig(), "false",
            FeatureConfiguration.ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "true"));
    LocalIcebergCatalog catalog = catalog();
    TableMetadata tableMetadata =
        TableMetadata.buildFromEmpty()
            .assignUUID()
            .setLocation(anotherTableLocation)
            .addSchema(SCHEMA)
            .addPartitionSpec(PartitionSpec.unpartitioned())
            .addSortOrder(SortOrder.unsorted())
            .build();
    TableMetadataParser.write(tableMetadata, fileIO.newOutputFile(tableMetadataLocation));

    Namespace namespace = Namespace.of("parent", "child1");
    TableIdentifier table = TableIdentifier.of(namespace, "my_table");

    NotificationRequest request = new NotificationRequest();
    request.setNotificationType(NotificationType.CREATE);
    TableUpdateNotification update = new TableUpdateNotification();
    update.setMetadataLocation(tableMetadataLocation);
    update.setTableName(table.name());
    update.setTableUuid(UUID.randomUUID().toString());
    update.setTimestamp(230950845L);
    request.setPayload(update);

    Assertions.assertThatThrownBy(() -> catalog.sendNotification(table, request))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("is not allowed outside of table location");
  }

  @Test
  public void testUpdateNotificationCreateTableInExternalLocation() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");
    Assumptions.assumeTrue(
        supportsNestedNamespaces(), "Only applicable if nested namespaces are supported");
    Assumptions.assumeTrue(
        supportsNotifications(), "Only applicable if notifications are supported");

    // The location of the metadata JSON file specified is outside of the table's base location
    // according to the
    // metadata. We assume this is fraudulent and disallowed
    final String tableSuffix = UUID.randomUUID().toString();
    final String tableLocation =
        String.format("s3://my-bucket/path/to/data/my_table_%s/", tableSuffix);
    final String tableMetadataLocation = tableLocation + "metadata/v1.metadata.json";
    final String anotherTableLocation =
        String.format("s3://my-bucket/path/to/data/another_table_%s/", tableSuffix);

    updateCatalogProperties(
        Map.of(
            FeatureConfiguration.ALLOW_EXTERNAL_METADATA_FILE_LOCATION.catalogConfig(), "false",
            FeatureConfiguration.ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "true"));
    LocalIcebergCatalog catalog = catalog();

    fileIO.addFile(
        tableMetadataLocation,
        TableMetadataParser.toJson(createSampleTableMetadata(tableLocation)).getBytes(UTF_8));

    Namespace namespace = Namespace.of("parent", "child1");
    TableIdentifier table = TableIdentifier.of(namespace, "my_table");

    NotificationRequest createRequest = new NotificationRequest();
    createRequest.setNotificationType(NotificationType.CREATE);
    TableUpdateNotification create = new TableUpdateNotification();
    create.setMetadataLocation(tableMetadataLocation);
    create.setTableName(table.name());
    create.setTableUuid(UUID.randomUUID().toString());
    create.setTimestamp(230950845L);
    createRequest.setPayload(create);

    // the create should succeed
    catalog.sendNotification(table, createRequest);

    // now craft the malicious metadata file
    final String maliciousMetadataFile = tableLocation + "metadata/v2.metadata.json";
    TableMetadata tableMetadata =
        TableMetadata.buildFromEmpty()
            .assignUUID()
            .setLocation(anotherTableLocation)
            .addSchema(SCHEMA)
            .addPartitionSpec(PartitionSpec.unpartitioned())
            .addSortOrder(SortOrder.unsorted())
            .build();
    TableMetadataParser.write(tableMetadata, fileIO.newOutputFile(maliciousMetadataFile));

    NotificationRequest updateRequest = new NotificationRequest();
    updateRequest.setNotificationType(NotificationType.UPDATE);
    TableUpdateNotification update = new TableUpdateNotification();
    update.setMetadataLocation(maliciousMetadataFile);
    update.setTableName(table.name());
    update.setTableUuid(UUID.randomUUID().toString());
    update.setTimestamp(230950849L);
    updateRequest.setPayload(update);

    Assertions.assertThatThrownBy(() -> catalog.sendNotification(table, updateRequest))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("is not allowed outside of table location");
  }

  @Test
  public void testNotificationRecordsWritePathTransitions() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");
    Assumptions.assumeTrue(
        supportsNotifications(), "Only applicable if notifications are supported");

    String tableLocation =
        String.format("s3://my-bucket/path/to/data/my_table_%s/", UUID.randomUUID());
    updateCatalogProperties(
        Map.of(FeatureConfiguration.ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "true"));
    @SuppressWarnings("resource")
    LocalIcebergCatalog catalog = catalog();
    TableIdentifier table = TableIdentifier.of(Namespace.of("parent"), "my_table");

    String dataKey = IcebergTableLikeEntity.USER_SPECIFIED_WRITE_DATA_LOCATION_KEY;
    String metadataKey = IcebergTableLikeEntity.USER_SPECIFIED_WRITE_METADATA_LOCATION_KEY;
    String dataPath1 = tableLocation + "data1";
    String metadataPath1 = tableLocation + "metadata1";
    String dataPath2 = tableLocation + "data2";
    String metadataPath2 = tableLocation + "metadata2";

    // set (CREATE), replace (UPDATE), then remove (UPDATE) both write paths
    List<Map<String, String>> versions =
        List.of(
            Map.of(dataKey, dataPath1, metadataKey, metadataPath1),
            Map.of(dataKey, dataPath2, metadataKey, metadataPath2),
            Map.of());
    for (int i = 0; i < versions.size(); i++) {
      Map<String, String> properties = versions.get(i);
      String metadataLocation = tableLocation + "metadata/v" + (i + 1) + ".metadata.json";
      TableMetadata metadata =
          TableMetadata.newTableMetadata(
              SCHEMA, PartitionSpec.unpartitioned(), tableLocation, properties);
      fileIO.addFile(metadataLocation, TableMetadataParser.toJson(metadata).getBytes(UTF_8));

      NotificationRequest request = new NotificationRequest();
      request.setNotificationType(i == 0 ? NotificationType.CREATE : NotificationType.UPDATE);
      TableUpdateNotification update = new TableUpdateNotification();
      update.setMetadataLocation(metadataLocation);
      update.setTableName(table.name());
      update.setTableUuid(metadata.uuid());
      update.setTimestamp(230950845L + i);
      request.setPayload(update);
      catalog.sendNotification(table, request);

      Map<String, String> recorded = readTableEntity(table).getInternalPropertiesAsMap();
      Assertions.assertThat(recorded)
          .containsEntry(IcebergTableLikeEntity.LOCATION, metadata.location());
      if (properties.isEmpty()) {
        Assertions.assertThat(recorded).doesNotContainKeys(dataKey, metadataKey);
      } else {
        Assertions.assertThat(recorded).containsAllEntriesOf(properties);
      }
      // the refresh checks the metadata file against the recorded locations
      Assertions.assertThat(catalog.loadTable(table).properties()).containsAllEntriesOf(properties);
    }
  }

  @Test
  public void testUpdateNotificationCreateTableWithLocalFilePrefix() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");
    Assumptions.assumeTrue(
        supportsNestedNamespaces(), "Only applicable if nested namespaces are supported");
    Assumptions.assumeTrue(
        supportsNotifications(), "Only applicable if notifications are supported");

    // The location of the metadata JSON file specified in the create will be forbidden.
    final String metadataLocation = "file:///etc/metadata.json/../passwd";
    String catalogWithoutStorage = "catalogWithoutStorage";
    PolarisEntity catalogEntity =
        newAdminService()
            .createCatalog(
                new CreateCatalogRequest(
                    new CatalogEntity.Builder()
                        .setDefaultBaseLocation("file://")
                        .setName(catalogWithoutStorage)
                        .build()
                        .asCatalog(serviceIdentityProvider)));

    LocalIcebergCatalog catalog = newIcebergCatalog(catalogWithoutStorage);
    catalog.initialize(
        catalogWithoutStorage,
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));

    Namespace namespace = Namespace.of("parent", "child1");
    TableIdentifier table = TableIdentifier.of(namespace, "table");

    NotificationRequest request = new NotificationRequest();
    request.setNotificationType(NotificationType.UPDATE);
    TableUpdateNotification update = new TableUpdateNotification();
    update.setMetadataLocation(metadataLocation);
    update.setTableName(table.name());
    update.setTableUuid(UUID.randomUUID().toString());
    update.setTimestamp(230950845L);
    request.setPayload(update);

    fileIO.addFile(
        metadataLocation,
        TableMetadataParser.toJson(createSampleTableMetadata(metadataLocation)).getBytes(UTF_8));

    if (!realmConfig
        .getConfig(FeatureConfiguration.SUPPORTED_CATALOG_STORAGE_TYPES)
        .contains("FILE")) {
      Assertions.assertThatThrownBy(() -> catalog.sendNotification(table, request))
          .isInstanceOf(ForbiddenException.class)
          .hasMessageContaining("Invalid location");
    }
  }

  @Test
  public void testUpdateNotificationCreateTableWithHttpPrefix() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");
    Assumptions.assumeTrue(
        supportsNestedNamespaces(), "Only applicable if nested namespaces are supported");
    Assumptions.assumeTrue(
        supportsNotifications(), "Only applicable if notifications are supported");

    String catalogName = "catalogForMaliciousDomain";
    newAdminService()
        .createCatalog(
            new CreateCatalogRequest(
                new CatalogEntity.Builder()
                    .setDefaultBaseLocation("http://maliciousdomain.com")
                    .setName(catalogName)
                    .build()
                    .asCatalog(serviceIdentityProvider)));

    LocalIcebergCatalog catalog = newIcebergCatalog(catalogName);
    catalog.initialize(
        catalogName,
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));

    Namespace namespace = Namespace.of("parent", "child1");
    TableIdentifier table = TableIdentifier.of(namespace, "table");

    // The location of the metadata JSON file specified in the create will be forbidden.
    final String metadataLocation = "http://maliciousdomain.com/metadata.json";
    NotificationRequest request = new NotificationRequest();
    request.setNotificationType(NotificationType.UPDATE);
    TableUpdateNotification update = new TableUpdateNotification();
    update.setMetadataLocation(metadataLocation);
    update.setTableName(table.name());
    update.setTableUuid(UUID.randomUUID().toString());
    update.setTimestamp(230950845L);
    request.setPayload(update);

    fileIO.addFile(
        metadataLocation,
        TableMetadataParser.toJson(createSampleTableMetadata(metadataLocation)).getBytes(UTF_8));

    if (!realmConfig
        .getConfig(FeatureConfiguration.SUPPORTED_CATALOG_STORAGE_TYPES)
        .contains("FILE")) {
      Assertions.assertThatThrownBy(() -> catalog.sendNotification(table, request))
          .isInstanceOf(ForbiddenException.class)
          .hasMessageContaining("Invalid location");
    }

    // It also fails if we try to use https
    final String httpsMetadataLocation = "https://maliciousdomain.com/metadata.json";
    NotificationRequest newRequest = new NotificationRequest();
    newRequest.setNotificationType(NotificationType.UPDATE);
    newRequest.setPayload(
        new TableUpdateNotification(
            table.name(), 230950845L, UUID.randomUUID().toString(), httpsMetadataLocation, null));

    fileIO.addFile(
        httpsMetadataLocation,
        TableMetadataParser.toJson(createSampleTableMetadata(metadataLocation)).getBytes(UTF_8));

    if (!realmConfig
        .getConfig(FeatureConfiguration.SUPPORTED_CATALOG_STORAGE_TYPES)
        .contains("FILE")) {
      Assertions.assertThatThrownBy(() -> catalog.sendNotification(table, newRequest))
          .isInstanceOf(ForbiddenException.class)
          .hasMessageContaining("Invalid location");
    }
  }

  @Test
  public void testUpdateNotificationWhenNamespacesExist() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");
    Assumptions.assumeTrue(
        supportsNestedNamespaces(), "Only applicable if nested namespaces are supported");
    Assumptions.assumeTrue(
        supportsNotifications(), "Only applicable if notifications are supported");

    final String tableLocation = "s3://externally-owned-bucket/table/";
    final String tableMetadataLocation = tableLocation + "metadata/v1.metadata.json";
    LocalIcebergCatalog catalog = catalog();

    Namespace namespace = Namespace.of("parent", "child1");

    createNonExistingNamespaces(namespace);

    TableIdentifier table = TableIdentifier.of(namespace, "table");

    NotificationRequest request = new NotificationRequest();
    request.setNotificationType(NotificationType.UPDATE);
    TableUpdateNotification update = new TableUpdateNotification();
    update.setMetadataLocation(tableMetadataLocation);
    update.setTableName(table.name());
    update.setTableUuid(UUID.randomUUID().toString());
    update.setTimestamp(230950845L);
    request.setPayload(update);

    fileIO.addFile(
        tableMetadataLocation,
        TableMetadataParser.toJson(createSampleTableMetadata(tableLocation)).getBytes(UTF_8));

    Assertions.assertThat(catalog.sendNotification(table, request))
        .as("Notification should be sent successfully")
        .isTrue();
    Assertions.assertThat(catalog.namespaceExists(namespace))
        .as("Intermediate namespaces should be created")
        .isTrue();
    Assertions.assertThat(catalog.tableExists(table))
        .as("Table should be created on receiving notification")
        .isTrue();
  }

  @Test
  public void testUpdateNotificationWhenTableExists() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");
    Assumptions.assumeTrue(
        supportsNestedNamespaces(), "Only applicable if nested namespaces are supported");
    Assumptions.assumeTrue(
        supportsNotifications(), "Only applicable if notifications are supported");

    final String tableLocation = "s3://externally-owned-bucket/table/";
    final String tableMetadataLocation = tableLocation + "metadata/v1.metadata.json";
    LocalIcebergCatalog catalog = catalog();

    Namespace namespace = Namespace.of("parent", "child1");

    createNonExistingNamespaces(namespace);

    TableIdentifier table = TableIdentifier.of(namespace, "table");

    catalog.createTable(
        table,
        new Schema(
            Types.NestedField.required(1, "intType", Types.IntegerType.get()),
            Types.NestedField.required(2, "stringType", Types.StringType.get())));

    NotificationRequest request = new NotificationRequest();
    request.setNotificationType(NotificationType.UPDATE);
    TableUpdateNotification update = new TableUpdateNotification();
    update.setMetadataLocation(tableMetadataLocation);
    update.setTableName(table.name());
    update.setTableUuid(UUID.randomUUID().toString());
    update.setTimestamp(230950845L);
    request.setPayload(update);

    fileIO.addFile(
        tableMetadataLocation,
        TableMetadataParser.toJson(createSampleTableMetadata(tableLocation)).getBytes(UTF_8));

    Assertions.assertThat(catalog.sendNotification(table, request))
        .as("Notification should be sent successfully")
        .isTrue();
    Assertions.assertThat(catalog.namespaceExists(namespace))
        .as("Intermediate namespaces should be created")
        .isTrue();
    Assertions.assertThat(catalog.tableExists(table))
        .as("Table should be created on receiving notification")
        .isTrue();
  }

  @Test
  public void testUpdateNotificationWhenTableExistsInDisallowedLocation() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");
    Assumptions.assumeTrue(
        supportsNestedNamespaces(), "Only applicable if nested namespaces are supported");
    Assumptions.assumeTrue(
        supportsNotifications(), "Only applicable if notifications are supported");

    // The location of the metadata JSON file specified in the update will be forbidden.
    final String tableLocation = "s3://forbidden-table-location/table/";
    final String tableMetadataLocation = tableLocation + "metadata/v1.metadata.json";
    LocalIcebergCatalog catalog = catalog();

    Namespace namespace = Namespace.of("parent", "child1");

    createNonExistingNamespaces(namespace);

    TableIdentifier table = TableIdentifier.of(namespace, "table");

    catalog.createTable(
        table,
        new Schema(
            Types.NestedField.required(1, "intType", Types.IntegerType.get()),
            Types.NestedField.required(2, "stringType", Types.StringType.get())));

    NotificationRequest request = new NotificationRequest();
    request.setNotificationType(NotificationType.UPDATE);
    TableUpdateNotification update = new TableUpdateNotification();
    update.setMetadataLocation(tableMetadataLocation);
    update.setTableName(table.name());
    update.setTableUuid(UUID.randomUUID().toString());
    update.setTimestamp(230950845L);
    request.setPayload(update);

    fileIO.addFile(
        tableMetadataLocation,
        TableMetadataParser.toJson(createSampleTableMetadata(tableLocation)).getBytes(UTF_8));

    Assertions.assertThatThrownBy(() -> catalog.sendNotification(table, request))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("Invalid location");
  }

  @Test
  public void testUpdateNotificationRejectOutOfOrderTimestamp() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");
    Assumptions.assumeTrue(
        supportsNestedNamespaces(), "Only applicable if nested namespaces are supported");
    Assumptions.assumeTrue(
        supportsNotifications(), "Only applicable if notifications are supported");

    final String tableLocation = "s3://externally-owned-bucket/table/";
    final String tableMetadataLocation = tableLocation + "metadata/v1.metadata.json";
    LocalIcebergCatalog catalog = catalog();

    Namespace namespace = Namespace.of("parent", "child1");
    TableIdentifier table = TableIdentifier.of(namespace, "table");

    long timestamp = 230950845L;
    NotificationRequest request = new NotificationRequest();
    request.setNotificationType(NotificationType.CREATE);
    TableUpdateNotification update = new TableUpdateNotification();
    update.setMetadataLocation(tableMetadataLocation);
    update.setTableName(table.name());
    update.setTableUuid(UUID.randomUUID().toString());
    update.setTimestamp(timestamp);
    request.setPayload(update);

    fileIO.addFile(
        tableMetadataLocation,
        TableMetadataParser.toJson(createSampleTableMetadata(tableLocation)).getBytes(UTF_8));

    catalog.sendNotification(table, request);

    // Send a notification with a timestamp same as that of the previous notification, should fail
    NotificationRequest request2 = new NotificationRequest();
    request2.setNotificationType(NotificationType.UPDATE);
    TableUpdateNotification update2 = new TableUpdateNotification();
    update2.setMetadataLocation(tableLocation + "metadata/v2.metadata.json");
    update2.setTableName(table.name());
    update2.setTableUuid(UUID.randomUUID().toString());
    update2.setTimestamp(timestamp);
    request2.setPayload(update2);

    Assertions.assertThatThrownBy(() -> catalog.sendNotification(table, request2))
        .isInstanceOf(AlreadyExistsException.class)
        .hasMessageContaining(
            "A notification with a newer timestamp has been processed for table parent.child1.table");

    // Verify that DROP notification won't be rejected due to timestamp
    NotificationRequest request3 = new NotificationRequest();
    request3.setNotificationType(NotificationType.DROP);
    TableUpdateNotification update3 = new TableUpdateNotification();
    update3.setMetadataLocation(tableLocation + "metadata/v2.metadata.json");
    update3.setTableName(table.name());
    update3.setTableUuid(UUID.randomUUID().toString());
    update3.setTimestamp(timestamp);
    request3.setPayload(update3);

    Assertions.assertThat(catalog.sendNotification(table, request3))
        .as("Drop notification should not fail despite timestamp being outdated")
        .isTrue();
  }

  @Test
  public void testUpdateNotificationWhenTableExistsFileSpecifiesDisallowedLocation() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");
    Assumptions.assumeTrue(
        supportsNestedNamespaces(), "Only applicable if nested namespaces are supported");
    Assumptions.assumeTrue(
        supportsNotifications(), "Only applicable if notifications are supported");

    final String tableLocation = "s3://externally-owned-bucket/table/";
    final String tableMetadataLocation = tableLocation + "metadata/v1.metadata.json";
    LocalIcebergCatalog catalog = catalog();

    Namespace namespace = Namespace.of("parent", "child1");

    createNonExistingNamespaces(namespace);

    TableIdentifier table = TableIdentifier.of(namespace, "table");

    catalog.createTable(
        table,
        new Schema(
            Types.NestedField.required(1, "intType", Types.IntegerType.get()),
            Types.NestedField.required(2, "stringType", Types.StringType.get())));

    NotificationRequest request = new NotificationRequest();
    request.setNotificationType(NotificationType.UPDATE);
    TableUpdateNotification update = new TableUpdateNotification();
    update.setMetadataLocation(tableMetadataLocation);
    update.setTableName(table.name());
    update.setTableUuid(UUID.randomUUID().toString());
    update.setTimestamp(230950845L);
    request.setPayload(update);

    // Though the metadata JSON file itself is in an allowed location, make it internally specify
    // a forbidden table location.
    TableMetadata forbiddenMetadata =
        createSampleTableMetadata("s3://forbidden-table-location/table/");
    fileIO.addFile(
        tableMetadataLocation, TableMetadataParser.toJson(forbiddenMetadata).getBytes(UTF_8));

    Assertions.assertThatThrownBy(() -> catalog.sendNotification(table, request))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("Invalid location");
  }

  @Test
  public void testDropNotificationWhenTableAndNamespacesDontExist() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");
    Assumptions.assumeTrue(
        supportsNestedNamespaces(), "Only applicable if nested namespaces are supported");
    Assumptions.assumeTrue(
        supportsNotifications(), "Only applicable if notifications are supported");

    final String tableLocation = "s3://externally-owned-bucket/table/";
    final String tableMetadataLocation = tableLocation + "metadata/v1.metadata.json";
    LocalIcebergCatalog catalog = catalog();

    Namespace namespace = Namespace.of("parent", "child1");
    TableIdentifier table = TableIdentifier.of(namespace, "table");

    NotificationRequest request = new NotificationRequest();
    request.setNotificationType(NotificationType.DROP);
    TableUpdateNotification update = new TableUpdateNotification();
    update.setMetadataLocation(tableMetadataLocation);
    update.setTableName(table.name());
    update.setTableUuid(UUID.randomUUID().toString());
    update.setTimestamp(230950845L);
    request.setPayload(update);

    Assertions.assertThat(catalog.sendNotification(table, request))
        .as("Notification should fail since the target table doesn't exist")
        .isFalse();
    Assertions.assertThat(catalog.namespaceExists(namespace))
        .as("Intermediate namespaces should not be created")
        .isFalse();
    Assertions.assertThat(catalog.tableExists(table)).as("Table should not exist").isFalse();
  }

  @Test
  public void testDropNotificationWhenNamespacesExist() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");
    Assumptions.assumeTrue(
        supportsNestedNamespaces(), "Only applicable if nested namespaces are supported");
    Assumptions.assumeTrue(
        supportsNotifications(), "Only applicable if notifications are supported");

    final String tableLocation = "s3://externally-owned-bucket/table/";
    final String tableMetadataLocation = tableLocation + "metadata/v1.metadata.json";
    LocalIcebergCatalog catalog = catalog();

    Namespace namespace = Namespace.of("parent", "child1");

    createNonExistingNamespaces(namespace);

    TableIdentifier table = TableIdentifier.of(namespace, "table");

    NotificationRequest request = new NotificationRequest();
    request.setNotificationType(NotificationType.DROP);
    TableUpdateNotification update = new TableUpdateNotification();
    update.setMetadataLocation(tableMetadataLocation);
    update.setTableName(table.name());
    update.setTableUuid(UUID.randomUUID().toString());
    update.setTimestamp(230950845L);
    request.setPayload(update);

    fileIO.addFile(
        tableMetadataLocation,
        TableMetadataParser.toJson(createSampleTableMetadata(tableLocation)).getBytes(UTF_8));

    Assertions.assertThat(catalog.sendNotification(table, request))
        .as("Notification should fail since table doesn't exist")
        .isFalse();
    Assertions.assertThat(catalog.namespaceExists(namespace))
        .as("Intermediate namespaces should exist")
        .isTrue();
    Assertions.assertThat(catalog.tableExists(table))
        .as("Table should not be created on receiving notification")
        .isFalse();
  }

  @Test
  public void testDropNotificationWhenTableExists() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");
    Assumptions.assumeTrue(
        supportsNestedNamespaces(), "Only applicable if nested namespaces are supported");
    Assumptions.assumeTrue(
        supportsNotifications(), "Only applicable if notifications are supported");

    final String tableLocation = "s3://externally-owned-bucket/table/";
    final String tableMetadataLocation = tableLocation + "metadata/v1.metadata.json";
    LocalIcebergCatalog catalog = catalog();

    Namespace namespace = Namespace.of("parent", "child1");

    createNonExistingNamespaces(namespace);

    TableIdentifier table = TableIdentifier.of(namespace, "table");

    catalog.createTable(
        table,
        new Schema(
            Types.NestedField.required(1, "intType", Types.IntegerType.get()),
            Types.NestedField.required(2, "stringType", Types.StringType.get())));

    NotificationRequest request = new NotificationRequest();
    request.setNotificationType(NotificationType.DROP);
    TableUpdateNotification update = new TableUpdateNotification();
    update.setMetadataLocation(tableMetadataLocation);
    update.setTableName(table.name());
    update.setTableUuid(UUID.randomUUID().toString());
    update.setTimestamp(230950845L);
    request.setPayload(update);

    fileIO.addFile(
        tableMetadataLocation,
        TableMetadataParser.toJson(createSampleTableMetadata(tableLocation)).getBytes(UTF_8));

    Assertions.assertThat(catalog.sendNotification(table, request))
        .as("Notification should be sent successfully")
        .isTrue();
    Assertions.assertThat(catalog.namespaceExists(namespace))
        .as("Intermediate namespaces should already exist")
        .isTrue();
    Assertions.assertThat(catalog.tableExists(table))
        .as("Table should be dropped on receiving notification")
        .isFalse();
  }

  @Test
  @Override
  public void testDropTableWithPurge() {
    if (this.requiresNamespaceCreate()) {
      catalog.createNamespace(NS);
    }

    Assertions.assertThatPredicate(catalog::tableExists)
        .as("Table should not exist before create")
        .rejects(TABLE);

    Table table = catalog.buildTable(TABLE, SCHEMA).create();
    Assertions.assertThatPredicate(catalog::tableExists)
        .as("Table should exist after create")
        .accepts(TABLE);
    Assertions.assertThat(table).isInstanceOf(BaseTable.class);
    TableMetadata tableMetadata = ((BaseTable) table).operations().current();

    boolean dropped = catalog.dropTable(TABLE, true);
    Assertions.assertThat(dropped)
        .as("Should drop a table that does exist", new Object[0])
        .isTrue();
    Assertions.assertThatPredicate(catalog::tableExists)
        .as("Table should not exist after drop")
        .rejects(TABLE);
    List<PolarisBaseEntity> tasks =
        metaStoreManager
            .loadTasks(polarisContext, "testExecutor", PageToken.fromLimit(1))
            .getEntities();
    Assertions.assertThat(tasks).hasSize(1);
    TaskEntity taskEntity = TaskEntity.of(tasks.get(0));
    Assertions.assertThat(taskEntity.getInternalPropertiesAsMap())
        .containsEntry(PolarisTaskConstants.CATALOG_NAME, CATALOG_NAME);
    var integration = storageIntegrationProvider.getStorageIntegration(List.of(taskEntity));
    Map<String, String> credentials =
        integration
            .getStorageAccessConfig(
                List.of(
                    new LocationGrant(
                        Set.of(tableMetadata.location()), Set.of(PolarisStorageActions.ALL))),
                Optional.empty(),
                CredentialVendingContext.empty())
            .credentials();
    Assertions.assertThat(credentials)
        .isNotNull()
        .isNotEmpty()
        .containsEntry(StorageAccessProperty.AWS_KEY_ID.getPropertyName(), TEST_ACCESS_KEY)
        .containsEntry(StorageAccessProperty.AWS_SECRET_KEY.getPropertyName(), SECRET_ACCESS_KEY)
        .containsEntry(StorageAccessProperty.AWS_TOKEN.getPropertyName(), SESSION_TOKEN);
    FileIO fileIO = taskFileIOSupplier.apply(taskEntity, TABLE);
    Assertions.assertThat(fileIO).isNotNull().isInstanceOf(ExceptionMappingFileIO.class);
    Assertions.assertThat(((ExceptionMappingFileIO) fileIO).getInnerIo())
        .isInstanceOf(InMemoryFileIO.class);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testDropViewWithPurge(boolean customMetadataPath) {
    MeasuredFileIOFactory measured = new MeasuredFileIOFactory();
    LocalIcebergCatalog viewCatalog = newIcebergCatalog(CATALOG_NAME, metaStoreManager, measured);
    viewCatalog.initialize(
        CATALOG_NAME,
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));

    viewCatalog.createNamespace(NS);
    String metadataPath = STORAGE_LOCATION + "/view-metadata-" + UUID.randomUUID();
    var builder =
        viewCatalog
            .buildView(TABLE)
            .withSchema(SCHEMA)
            .withDefaultNamespace(NS)
            .withQuery("spark", "SELECT * FROM ns.tbl");
    if (customMetadataPath) {
      builder.withProperty("write.metadata.path", metadataPath);
    }
    builder.create();
    String storedBase = readViewEntity(TABLE).getBaseLocation();

    Assertions.assertThat(viewCatalog.dropView(TABLE)).as("Drop should succeed").isTrue();

    TaskEntity taskEntity =
        TaskEntity.of(
            metaStoreManager
                .loadTasks(polarisContext, "testExecutor", PageToken.fromLimit(1))
                .getEntities()
                .getFirst());
    assertThat(TaskUtils.storageLocations(taskEntity.getInternalPropertiesAsMap()))
        .contains(storedBase);
    if (customMetadataPath) {
      assertThat(TaskUtils.storageLocations(taskEntity.getInternalPropertiesAsMap()))
          .contains(metadataPath);
    }
    Map<String, String> properties = taskEntity.getInternalPropertiesAsMap();
    Assertions.assertThat(properties)
        .containsEntry(PolarisTaskConstants.CATALOG_NAME, CATALOG_NAME);
    properties.put(CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO");
    taskEntity =
        TaskEntity.of(
            new PolarisBaseEntity.Builder(taskEntity).internalPropertiesAsMap(properties).build());
    TaskFileIOSupplier taskFileIOSupplier =
        new TaskFileIOSupplier(
            (accessConfig, ioImplClassName, properties1) ->
                measured.loadFileIO(
                    accessConfig, "org.apache.iceberg.inmemory.InMemoryFileIO", Map.of()),
            storageAccessConfigProvider);

    TableCleanupTaskHandler handler =
        new TableCleanupTaskHandler(
            Mockito.mock(), clock, metaStoreManagerFactory, taskFileIOSupplier);
    handler.handleTask(taskEntity, polarisContext);
    Assertions.assertThat(measured.getNumDeletedFiles())
        .as("View metadata file should be deleted")
        .isGreaterThan(0);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {"location", "addedMetadataPath", "removedMetadataPath", "changedMetadataPath"})
  public void testViewPurgeRejectsLocationsDifferentFromEntity(String mismatch) throws IOException {
    catalog.createNamespace(NS);
    String metadataPath = STORAGE_LOCATION + "/view-purge-metadata-" + UUID.randomUUID();
    var builder =
        catalog
            .buildView(TABLE)
            .withSchema(SCHEMA)
            .withDefaultNamespace(NS)
            .withQuery("spark", VIEW_QUERY)
            .withProperty(ViewProperties.METADATA_COMPRESSION, "none");
    if (!mismatch.equals("addedMetadataPath")) {
      builder.withProperty(TableProperties.WRITE_METADATA_LOCATION, metadataPath);
    }
    builder.create();
    ViewMetadata metadata = catalog.newViewOps(TABLE, false).current();
    ObjectNode json = (ObjectNode) JsonUtil.mapper().readTree(ViewMetadataParser.toJson(metadata));
    ObjectNode properties = (ObjectNode) json.get("properties");
    switch (mismatch) {
      case "location" -> json.put("location", metadata.location() + "changed");
      case "removedMetadataPath" -> properties.remove(TableProperties.WRITE_METADATA_LOCATION);
      case "addedMetadataPath", "changedMetadataPath" ->
          properties.put(TableProperties.WRITE_METADATA_LOCATION, metadataPath + "-changed");
      default -> throw new IllegalArgumentException("Unexpected mismatch: " + mismatch);
    }
    fileIO.addFile(metadata.metadataFileLocation(), JsonUtil.mapper().writeValueAsBytes(json));

    assertThatThrownBy(() -> catalog.dropView(TABLE))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("does not match its stored");
    assertThat(catalog.viewExists(TABLE)).isTrue();
    assertThat(fileIO.fileExists(metadata.metadataFileLocation())).isTrue();
    assertThat(
            metaStoreManager
                .loadTasks(polarisContext, "testExecutor", PageToken.fromLimit(1))
                .getEntities())
        .isEmpty();
  }

  @ParameterizedTest
  @ValueSource(strings = {"separate", "nested", "ancestor", "equivalent"})
  public void testViewPurgeUsesRecordedLocationsWithEquivalentMetadata(String layout)
      throws IOException {
    catalog.createNamespace(NS);
    String viewLocation = STORAGE_LOCATION + "/view-purge-" + UUID.randomUUID();
    String metadataPath =
        switch (layout) {
          case "separate" -> viewLocation + "-metadata";
          case "nested" -> viewLocation + "/metadata";
          case "ancestor" -> STORAGE_LOCATION;
          case "equivalent" -> viewLocation;
          default -> throw new IllegalArgumentException("Unexpected layout: " + layout);
        };
    catalog
        .buildView(TABLE)
        .withLocation(viewLocation)
        .withSchema(SCHEMA)
        .withDefaultNamespace(NS)
        .withQuery("spark", VIEW_QUERY)
        .withProperty(ViewProperties.METADATA_COMPRESSION, "none")
        .withProperty(TableProperties.WRITE_METADATA_LOCATION, metadataPath)
        .create();
    ViewMetadata metadata = catalog.newViewOps(TABLE, false).current();
    IcebergTableLikeEntity entity = readViewEntity(TABLE);
    ObjectNode json = (ObjectNode) JsonUtil.mapper().readTree(ViewMetadataParser.toJson(metadata));
    json.put("location", LocationUtil.stripTrailingSlash(metadata.location()));
    String ignoredDataPath = STORAGE_LOCATION + "/ignored-view-data";
    ((ObjectNode) json.get("properties"))
        .put(TableProperties.WRITE_METADATA_LOCATION, metadataPath + "/")
        .put(TableProperties.WRITE_DATA_LOCATION, ignoredDataPath);
    fileIO.addFile(metadata.metadataFileLocation(), JsonUtil.mapper().writeValueAsBytes(json));

    assertThat(catalog.dropView(TABLE)).isTrue();
    TaskEntity task =
        TaskEntity.of(
            metaStoreManager
                .loadTasks(polarisContext, "testExecutor", PageToken.fromLimit(1))
                .getEntities()
                .getFirst());
    assertThat(TaskUtils.storageLocations(task.getInternalPropertiesAsMap()))
        .containsExactlyInAnyOrderElementsOf(
            switch (layout) {
              case "separate" -> Set.of(entity.getBaseLocation(), metadataPath);
              case "ancestor" -> Set.of(metadataPath);
              default -> Set.of(entity.getBaseLocation());
            })
        .doesNotContain(ignoredDataPath);
  }

  @ParameterizedTest
  @CsvSource({"false,false", "false,true", "true,false", "true,true"})
  public void testViewPurgeFallsBackToMetadataForLegacyEntity(
      boolean missingStoredBase, boolean customMetadataPath) {
    catalog.createNamespace(NS);
    String metadataPath = STORAGE_LOCATION + "/legacy-view-metadata-" + UUID.randomUUID();
    var builder =
        catalog
            .buildView(TABLE)
            .withSchema(SCHEMA)
            .withDefaultNamespace(NS)
            .withQuery("spark", VIEW_QUERY);
    if (customMetadataPath) {
      builder.withProperty(TableProperties.WRITE_METADATA_LOCATION, metadataPath);
    }
    builder.create();
    ViewMetadata metadata = catalog.newViewOps(TABLE, false).current();
    removeRecordedViewLocations(TABLE, missingStoredBase);

    assertThat(catalog.dropView(TABLE)).isTrue();
    TaskEntity task =
        TaskEntity.of(
            metaStoreManager
                .loadTasks(polarisContext, "testExecutor", PageToken.fromLimit(1))
                .getEntities()
                .getFirst());
    assertThat(TaskUtils.storageLocations(task.getInternalPropertiesAsMap()))
        .containsExactlyInAnyOrderElementsOf(StorageUtil.getLocationsUsedByTable(metadata));
  }

  @Test
  public void testDropTableWithPurgeDisabled() {
    // Create a catalog with purge disabled:
    String noPurgeCatalogName = CATALOG_NAME + "_no_purge";
    String storageLocation = "s3://testDropTableWithPurgeDisabled/data";
    AwsStorageConfigInfo noPurgeStorageConfigModel =
        AwsStorageConfigInfo.builder()
            .setRoleArn("arn:aws:iam::012345678901:role/jdoe")
            .setExternalId("externalId")
            .setUserArn("aws::a:user:arn")
            .setStorageType(StorageConfigInfo.StorageTypeEnum.S3)
            .build();
    newAdminService()
        .createCatalog(
            new CreateCatalogRequest(
                new CatalogEntity.Builder()
                    .setName(noPurgeCatalogName)
                    .setDefaultBaseLocation(storageLocation)
                    .addProperty(
                        FeatureConfiguration.ALLOW_EXTERNAL_METADATA_FILE_LOCATION.catalogConfig(),
                        "true")
                    .addProperty(
                        FeatureConfiguration.ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(),
                        "true")
                    .addProperty(
                        FeatureConfiguration.DROP_WITH_PURGE_ENABLED.catalogConfig(), "false")
                    .setStorageConfigurationInfo(realmConfig, noPurgeStorageConfigModel)
                    .build()
                    .asCatalog(serviceIdentityProvider)));
    LocalIcebergCatalog noPurgeCatalog =
        newIcebergCatalog(noPurgeCatalogName, metaStoreManager, fileIOFactory);
    noPurgeCatalog.initialize(
        noPurgeCatalogName,
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));

    if (this.requiresNamespaceCreate()) {
      noPurgeCatalog.createNamespace(NS);
    }

    Assertions.assertThatPredicate(noPurgeCatalog::tableExists)
        .as("Table should not exist before create")
        .rejects(TABLE);

    Table table = noPurgeCatalog.buildTable(TABLE, SCHEMA).create();
    Assertions.assertThatPredicate(noPurgeCatalog::tableExists)
        .as("Table should exist after create")
        .accepts(TABLE);
    Assertions.assertThat(table).isInstanceOf(BaseTable.class);

    // Attempt to drop the table:
    Assertions.assertThatThrownBy(() -> noPurgeCatalog.dropTable(TABLE, true))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining(FeatureConfiguration.DROP_WITH_PURGE_ENABLED.key());
  }

  @Test
  public void testSoftDeleteHidesTableAndReservesName() {
    LocalIcebergCatalog softCatalog = newSoftDeleteCatalog("P7D", false);
    softCatalog.createNamespace(NS);
    Table table = softCatalog.buildTable(TABLE, SCHEMA).create();
    String metadataLocation = ((BaseTable) table).operations().current().metadataFileLocation();

    Assertions.assertThat(softCatalog.dropTable(TABLE, false)).isTrue();
    Assertions.assertThat(softCatalog.tableExists(TABLE)).isFalse();
    Assertions.assertThat(softCatalog.listTables(NS)).doesNotContain(TABLE);
    Assertions.assertThatThrownBy(() -> softCatalog.loadTable(TABLE))
        .isInstanceOf(NoSuchTableException.class);
    Assertions.assertThatThrownBy(() -> softCatalog.buildTable(TABLE, SCHEMA).create())
        .isInstanceOf(AlreadyExistsException.class);

    EntityResult namespaceResult =
        metaStoreManager.readEntityByName(
            polarisContext,
            List.of(softCatalogResolvedCatalogEntity(softCatalog)),
            PolarisEntityType.NAMESPACE,
            PolarisEntitySubType.NULL_SUBTYPE,
            NS.toString());
    Assertions.assertThat(namespaceResult.isSuccess()).isTrue();
    EntityResult tableResult =
        metaStoreManager.readEntityByName(
            polarisContext,
            List.of(softCatalogResolvedCatalogEntity(softCatalog), namespaceResult.getEntity()),
            PolarisEntityType.TABLE_LIKE,
            PolarisEntitySubType.ICEBERG_TABLE,
            TABLE.name());
    Assertions.assertThat(tableResult.isSuccess()).isTrue();
    Assertions.assertThat(tableResult.getEntity().isDropped()).isTrue();
    Assertions.assertThat(tableResult.getEntity().getToPurgeTimestamp())
        .isGreaterThan(tableResult.getEntity().getDropTimestamp());
    Assertions.assertThat(IcebergTableLikeEntity.of(tableResult.getEntity()).getMetadataLocation())
        .isEqualTo(metadataLocation);
  }

  @Test
  public void testSoftDeleteDropWithPurgeStillPermanentlyDeletes() {
    LocalIcebergCatalog softCatalog = newSoftDeleteCatalog("P7D", false);
    softCatalog.createNamespace(NS);
    softCatalog.buildTable(TABLE, SCHEMA).create();

    Assertions.assertThat(softCatalog.dropTable(TABLE, true)).isTrue();
    Assertions.assertThat(softCatalog.tableExists(TABLE)).isFalse();
    Assertions.assertThat(softCatalog.buildTable(TABLE, SCHEMA).create()).isNotNull();
    Assertions.assertThat(softCatalog.tableExists(TABLE)).isTrue();
  }

  @Test
  public void testSoftDeleteExpiresAfterHoldAndAllowsRecreate() {
    LocalIcebergCatalog softCatalog = newSoftDeleteCatalog("PT0S", false);
    softCatalog.createNamespace(NS);
    softCatalog.buildTable(TABLE, SCHEMA).create();

    Assertions.assertThat(softCatalog.dropTable(TABLE, false)).isTrue();
    Assertions.assertThat(softCatalog.tableExists(TABLE)).isFalse();
    Assertions.assertThatThrownBy(() -> softCatalog.buildTable(TABLE, SCHEMA).create())
        .isInstanceOf(AlreadyExistsException.class);

    expireSoftDeletedTables(softCatalog.name());
    Table recreated = softCatalog.buildTable(TABLE, SCHEMA).create();
    Assertions.assertThat(recreated).isNotNull();
    Assertions.assertThat(softCatalog.tableExists(TABLE)).isTrue();
    Assertions.assertThat(softCatalog.listTables(NS)).contains(TABLE);
  }

  @Test
  public void testSoftDeletedTablesStayHiddenWhenSoftDeleteDisabled() {
    LocalIcebergCatalog softCatalog = newSoftDeleteCatalog("P7D", false);
    softCatalog.createNamespace(NS);
    softCatalog.buildTable(TABLE, SCHEMA).create();

    Assertions.assertThat(softCatalog.dropTable(TABLE, false)).isTrue();
    Assertions.assertThat(softCatalog.listTables(NS)).doesNotContain(TABLE);

    updateSoftDeleteCatalogProperties(
        softCatalog,
        Map.of(FeatureConfiguration.TABLE_SOFT_DELETE_ENABLED.catalogConfig(), "false"));
    LocalIcebergCatalog refreshedCatalog =
        newIcebergCatalog(softCatalog.name(), metaStoreManager, fileIOFactory);
    refreshedCatalog.initialize(
        softCatalog.name(),
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));

    Assertions.assertThat(refreshedCatalog.tableExists(TABLE)).isFalse();
    Assertions.assertThatThrownBy(() -> refreshedCatalog.loadTable(TABLE))
        .isInstanceOf(NoSuchTableException.class);
    Assertions.assertThat(refreshedCatalog.listTables(NS)).doesNotContain(TABLE);
  }

  @Test
  public void testSoftDeleteExpireFreesNameWithoutReadingMetadata() {
    LocalIcebergCatalog softCatalog = newSoftDeleteCatalog("PT0S", false);
    softCatalog.createNamespace(NS);
    Table table = softCatalog.buildTable(TABLE, SCHEMA).create();
    String metadataLocation = ((BaseTable) table).operations().current().metadataFileLocation();

    Assertions.assertThat(softCatalog.dropTable(TABLE, false)).isTrue();
    new InMemoryFileIO().deleteFile(metadataLocation);

    Assertions.assertThatThrownBy(() -> softCatalog.buildTable(TABLE, SCHEMA).create())
        .isInstanceOf(AlreadyExistsException.class);

    expireSoftDeletedTables(softCatalog.name());
    Table recreated = softCatalog.buildTable(TABLE, SCHEMA).create();
    Assertions.assertThat(recreated).isNotNull();
    Assertions.assertThat(softCatalog.tableExists(TABLE)).isTrue();
  }

  @Test
  public void testSoftDeleteExpireWithPurgeSchedulesCleanupTask() {
    LocalIcebergCatalog softCatalog = newSoftDeleteCatalog("PT0S", true);
    softCatalog.createNamespace(NS);
    Table table = softCatalog.buildTable(TABLE, SCHEMA).create();
    String tableLocation = table.location();

    Assertions.assertThat(softCatalog.dropTable(TABLE, false)).isTrue();
    expireSoftDeletedTables(softCatalog.name());

    List<PolarisBaseEntity> tasks =
        metaStoreManager
            .loadTasks(polarisContext, "testExecutor", PageToken.readEverything())
            .getEntities();
    String expectedLocation = tableLocation.replaceAll("/+$", "");
    Assertions.assertThat(
            tasks.stream()
                .map(TaskEntity::of)
                .map(TaskEntity::getInternalPropertiesAsMap)
                .anyMatch(props ->
                    TaskUtils.storageLocations(props).stream()
                        .map(loc -> loc.replaceAll("/+$", ""))
                        .anyMatch(expectedLocation::equals)))
        .isTrue();
  }

  @Test
  public void testSoftDeleteExpireWithPurgeRecordsCustomDataAndMetadataLocations() {
    LocalIcebergCatalog softCatalog = newSoftDeleteCatalog("PT0S", true);
    softCatalog.createNamespace(NS);
    CatalogEntity softCatalogEntity =
        CatalogEntity.of(softCatalogResolvedCatalogEntity(softCatalog));
    Assertions.assertThat(softCatalogEntity).isNotNull();
    String catalogLocation = LocationUtil.stripTrailingSlash(softCatalogEntity.getBaseLocation());
    String dataLocation = "%s/expire-data/%s".formatted(catalogLocation, UUID.randomUUID());
    String metadataLocation = "%s/expire-metadata/%s".formatted(catalogLocation, UUID.randomUUID());
    softCatalog
        .buildTable(TABLE, SCHEMA)
        .withProperty(TableProperties.WRITE_DATA_LOCATION, dataLocation)
        .withProperty(TableProperties.WRITE_METADATA_LOCATION, metadataLocation)
        .create();

    Assertions.assertThat(softCatalog.dropTable(TABLE, false)).isTrue();
    expireSoftDeletedTables(softCatalog.name());

    List<PolarisBaseEntity> tasks =
        metaStoreManager
            .loadTasks(polarisContext, "testExecutor", PageToken.readEverything())
            .getEntities();
    Assertions.assertThat(
            tasks.stream()
                .map(TaskEntity::of)
                .map(TaskEntity::getInternalPropertiesAsMap)
                .map(TaskUtils::storageLocations)
                .anyMatch(locations ->
                    locations.contains(dataLocation) && locations.contains(metadataLocation)))
        .isTrue();
  }

  private PolarisEntity softCatalogResolvedCatalogEntity(LocalIcebergCatalog softCatalog) {
    EntityResult catalogResult =
        metaStoreManager.readEntityByName(
            polarisContext,
            null,
            PolarisEntityType.CATALOG,
            PolarisEntitySubType.NULL_SUBTYPE,
            softCatalog.name());
    Assertions.assertThat(catalogResult.isSuccess()).isTrue();
    return PolarisEntity.of(catalogResult.getEntity());
  }

  private LocalIcebergCatalog newSoftDeleteCatalog(String holdPeriod, boolean purgeDataOnExpire) {
    String catalogName = CATALOG_NAME + "_soft_delete_" + UUID.randomUUID();
    String storageLocation = "s3://soft-delete-test/" + catalogName;
    AwsStorageConfigInfo storageConfigModel =
        AwsStorageConfigInfo.builder()
            .setRoleArn("arn:aws:iam::012345678901:role/jdoe")
            .setExternalId("externalId")
            .setUserArn("aws::a:user:arn")
            .setStorageType(StorageConfigInfo.StorageTypeEnum.S3)
            .setAllowedLocations(List.of(storageLocation))
            .build();
    newAdminService()
        .createCatalog(
            new CreateCatalogRequest(
                new CatalogEntity.Builder()
                    .setName(catalogName)
                    .setDefaultBaseLocation(storageLocation)
                    .addProperty(
                        FeatureConfiguration.ALLOW_EXTERNAL_METADATA_FILE_LOCATION.catalogConfig(),
                        "true")
                    .addProperty(
                        FeatureConfiguration.ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(),
                        "true")
                    .addProperty(
                        FeatureConfiguration.DROP_WITH_PURGE_ENABLED.catalogConfig(), "true")
                    .addProperty(
                        FeatureConfiguration.TABLE_SOFT_DELETE_ENABLED.catalogConfig(), "true")
                    .addProperty(
                        FeatureConfiguration.TABLE_SOFT_DELETE_HOLD_PERIOD.catalogConfig(),
                        holdPeriod)
                    .addProperty(
                        FeatureConfiguration.TABLE_SOFT_DELETE_PURGE_DATA_ON_PERMANENT_DELETE
                            .catalogConfig(),
                        Boolean.toString(purgeDataOnExpire))
                    .setStorageConfigurationInfo(realmConfig, storageConfigModel)
                    .build()
                    .asCatalog(serviceIdentityProvider)));
    LocalIcebergCatalog softCatalog =
        newIcebergCatalog(catalogName, metaStoreManager, fileIOFactory);
    softCatalog.initialize(
        catalogName,
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));
    return softCatalog;
  }

  private void expireSoftDeletedTables(String catalogName) {
    SoftDeletedTableExpiration expiration = new SoftDeletedTableExpiration();
    SoftDeletedTableExpiration.Summary summary = SoftDeletedTableExpiration.Summary.empty();
    for (CatalogEntity catalogEntity :
        expiration.listInternalCatalogs(metaStoreManager, polarisContext)) {
      if (!catalogName.equals(catalogEntity.getName())) {
        continue;
      }
      summary =
          summary.plus(
              expiration.expireCatalog(
                  metaStoreManager, polarisContext, catalogEntity, Instant.now()));
    }
    Assertions.assertThat(summary.failed()).isZero();
  }

  private void updateSoftDeleteCatalogProperties(
      LocalIcebergCatalog softCatalog, Map<String, String> properties) {
    PolarisEntity catalog = softCatalogResolvedCatalogEntity(softCatalog);
    CatalogEntity.Builder builder = new CatalogEntity.Builder(CatalogEntity.of(catalog));
    properties.forEach(builder::addProperty);
    EntityResult result =
        metaStoreManager.updateEntityPropertiesIfNotChanged(
            polarisContext, List.of(PolarisEntity.toCore(catalog)), builder.build());
    Assertions.assertThat(result).returns(true, EntityResult::isSuccess);
  }

  @Test
  public void testDropNamespaceWithUnexpectedError() {
    catalog.createNamespace(NS);

    // Create a spy of the metaStoreManager to simulate an unexpected error
    PolarisMetaStoreManager spiedManager = spy(metaStoreManager);
    doReturn(
            new DropEntityResult(
                BaseResult.ReturnStatus.UNEXPECTED_ERROR_SIGNALED, "Simulated server error"))
        .when(spiedManager)
        .dropEntityIfExists(any(), anyList(), any(), anyMap(), anyBoolean());

    LocalIcebergCatalog spiedCatalog = newIcebergCatalog(CATALOG_NAME, spiedManager, fileIOFactory);
    spiedCatalog.initialize(
        CATALOG_NAME,
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));

    Assertions.assertThatThrownBy(() -> spiedCatalog.dropNamespace(NS))
        .isInstanceOf(ServiceFailureException.class)
        .hasMessageContaining("Failed to drop namespace")
        .hasMessageContaining("UNEXPECTED_ERROR_SIGNALED");
  }

  @Test
  public void testDropTableWithUnexpectedError() {
    catalog.createNamespace(NS);
    catalog.buildTable(TABLE, SCHEMA).create();

    // Create a spy of the metaStoreManager to simulate an unexpected error
    PolarisMetaStoreManager spiedManager = spy(metaStoreManager);
    doReturn(
            new DropEntityResult(
                BaseResult.ReturnStatus.UNEXPECTED_ERROR_SIGNALED, "Simulated server error"))
        .when(spiedManager)
        .dropEntityIfExists(any(), anyList(), any(), anyMap(), anyBoolean());

    LocalIcebergCatalog spiedCatalog = newIcebergCatalog(CATALOG_NAME, spiedManager, fileIOFactory);
    spiedCatalog.initialize(
        CATALOG_NAME,
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));

    Assertions.assertThatThrownBy(() -> spiedCatalog.dropTable(TABLE, false))
        .isInstanceOf(ServiceFailureException.class)
        .hasMessageContaining("Failed to drop table")
        .hasMessageContaining("UNEXPECTED_ERROR_SIGNALED");
  }

  @Test
  public void testCommitReportsConcurrentDropAsNotFound() {
    catalog.createNamespace(NS);
    catalog.buildTable(TABLE, SCHEMA).create();

    // Drop the table after the commit has resolved it, but before the update is written.
    PolarisMetaStoreManager spiedManager = spy(metaStoreManager);
    doAnswer(
            invocation -> {
              Assertions.assertThat(catalog.dropTable(TABLE, false)).isTrue();
              return invocation.callRealMethod();
            })
        .when(spiedManager)
        .updateEntityPropertiesIfNotChanged(any(), any(), any());
    LocalIcebergCatalog spiedCatalog = newIcebergCatalog(CATALOG_NAME, spiedManager, fileIOFactory);
    spiedCatalog.initialize(
        CATALOG_NAME,
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));
    Table table = spiedCatalog.loadTable(TABLE);

    Assertions.assertThatThrownBy(() -> table.updateProperties().set("key", "value").commit())
        .isInstanceOf(concurrentDropOnCommitException());
  }

  /**
   * The exception a table commit throws when the table is dropped concurrently. Backends report
   * this race differently, but it must map to a 404 rather than a 500.
   */
  protected Class<? extends RuntimeException> concurrentDropOnCommitException() {
    // The in-memory backend can no longer resolve the dropped table's path.
    return NotFoundException.class;
  }

  @Test
  public void testDropTableWithUndroppableEntity() {
    catalog.createNamespace(NS);
    catalog.buildTable(TABLE, SCHEMA).create();

    // Create a spy of the metaStoreManager to simulate an undroppable entity error
    PolarisMetaStoreManager spiedManager = spy(metaStoreManager);
    doReturn(
            new DropEntityResult(BaseResult.ReturnStatus.ENTITY_UNDROPPABLE, "Entity is protected"))
        .when(spiedManager)
        .dropEntityIfExists(any(), anyList(), any(), anyMap(), anyBoolean());

    LocalIcebergCatalog spiedCatalog = newIcebergCatalog(CATALOG_NAME, spiedManager, fileIOFactory);
    spiedCatalog.initialize(
        CATALOG_NAME,
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));

    Assertions.assertThatThrownBy(() -> spiedCatalog.dropTable(TABLE, false))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("cannot be dropped");
  }

  @Test
  public void testDropViewWithUnexpectedError() {
    catalog.createNamespace(NS);
    catalog
        .buildView(TABLE)
        .withSchema(SCHEMA)
        .withDefaultNamespace(NS)
        .withQuery("spark", "SELECT * FROM ns.tbl")
        .create();

    // Create a spy of the metaStoreManager to simulate an unexpected error
    PolarisMetaStoreManager spiedManager = spy(metaStoreManager);
    doReturn(
            new DropEntityResult(
                BaseResult.ReturnStatus.UNEXPECTED_ERROR_SIGNALED, "Simulated server error"))
        .when(spiedManager)
        .dropEntityIfExists(any(), anyList(), any(), anyMap(), anyBoolean());

    LocalIcebergCatalog spiedCatalog = newIcebergCatalog(CATALOG_NAME, spiedManager, fileIOFactory);
    spiedCatalog.initialize(
        CATALOG_NAME,
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));

    Assertions.assertThatThrownBy(() -> spiedCatalog.dropView(TABLE))
        .isInstanceOf(ServiceFailureException.class)
        .hasMessageContaining("Failed to drop view")
        .hasMessageContaining("UNEXPECTED_ERROR_SIGNALED");
  }

  @Test
  public void testDropViewWithUndroppableEntity() {
    catalog.createNamespace(NS);
    catalog
        .buildView(TABLE)
        .withSchema(SCHEMA)
        .withDefaultNamespace(NS)
        .withQuery("spark", "SELECT * FROM ns.tbl")
        .create();

    // Create a spy of the metaStoreManager to simulate an undroppable entity error
    PolarisMetaStoreManager spiedManager = spy(metaStoreManager);
    doReturn(
            new DropEntityResult(BaseResult.ReturnStatus.ENTITY_UNDROPPABLE, "Entity is protected"))
        .when(spiedManager)
        .dropEntityIfExists(any(), anyList(), any(), anyMap(), anyBoolean());

    LocalIcebergCatalog spiedCatalog = newIcebergCatalog(CATALOG_NAME, spiedManager, fileIOFactory);
    spiedCatalog.initialize(
        CATALOG_NAME,
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));

    Assertions.assertThatThrownBy(() -> spiedCatalog.dropView(TABLE))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("cannot be dropped");
  }

  @Test
  public void testDropTableWithCatalogPathCannotBeResolved() {
    catalog.createNamespace(NS);
    catalog.buildTable(TABLE, SCHEMA).create();

    PolarisMetaStoreManager spiedManager = spy(metaStoreManager);
    doReturn(new DropEntityResult(BaseResult.ReturnStatus.CATALOG_PATH_CANNOT_BE_RESOLVED, null))
        .when(spiedManager)
        .dropEntityIfExists(any(), anyList(), any(), anyMap(), anyBoolean());

    LocalIcebergCatalog spiedCatalog = newIcebergCatalog(CATALOG_NAME, spiedManager, fileIOFactory);
    spiedCatalog.initialize(
        CATALOG_NAME,
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));

    boolean result = spiedCatalog.dropTable(TABLE, false);
    Assertions.assertThat(result).isFalse();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testDropTableUpdatedAfterTheDropResolvedIt(boolean purge) {
    catalog.createNamespace(NS);
    catalog.buildTable(TABLE, SCHEMA).create();

    AtomicReference<String> latestMetadataLocation = new AtomicReference<>();
    LocalIcebergCatalog spiedCatalog =
        catalogWithChangeBeforeDrop(() -> {
          catalog.loadTable(TABLE).updateProperties().set("key", "value").commit();
          latestMetadataLocation.set(
              ((BaseTable) catalog.loadTable(TABLE)).operations().current().metadataFileLocation());
        });

    Assertions.assertThat(spiedCatalog.dropTable(TABLE, purge)).isTrue();
    Assertions.assertThat(catalog.tableExists(TABLE)).isFalse();
    if (purge) {
      // The cleanup task purges the files of the dropped version of the table.
      List<PolarisBaseEntity> tasks =
          metaStoreManager
              .loadTasks(polarisContext, "testExecutor", PageToken.fromLimit(2))
              .getEntities();
      Assertions.assertThat(tasks)
          .singleElement()
          .extracting(task ->
              IcebergTableLikeEntity.of(TaskEntity.of(task).readData(PolarisBaseEntity.class))
                  .getMetadataLocation())
          .isEqualTo(latestMetadataLocation.get());
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"rename", "recreate"})
  public void testDropTableRenamedOrRecreatedAfterTheDropResolvedIt(String change) {
    catalog.createNamespace(NS);
    catalog.buildTable(TABLE, SCHEMA).create();

    TableIdentifier renamed = TableIdentifier.of(NS, "renamed");
    TableIdentifier otherTable = change.equals("rename") ? renamed : TABLE;
    LocalIcebergCatalog spiedCatalog =
        catalogWithChangeBeforeDrop(() -> {
          if (change.equals("rename")) {
            catalog.renameTable(TABLE, renamed);
          } else {
            catalog.dropTable(TABLE, false);
            catalog.buildTable(TABLE, SCHEMA).create();
          }
        });

    // The table that the drop resolved is no longer at its name, and the other table stays.
    Assertions.assertThat(spiedCatalog.dropTable(TABLE, true)).isFalse();
    Assertions.assertThat(catalog.tableExists(otherTable)).isTrue();
    Assertions.assertThat(
            metaStoreManager
                .loadTasks(polarisContext, "testExecutor", PageToken.fromLimit(1))
                .getEntities())
        .isEmpty();
  }

  /**
   * Returns a catalog that runs {@code change} after it resolved the entity to drop, before the
   * drop is written.
   */
  private LocalIcebergCatalog catalogWithChangeBeforeDrop(Runnable change) {
    PolarisMetaStoreManager spiedManager = spy(metaStoreManager);
    doAnswer(
            invocation -> {
              change.run();
              return invocation.callRealMethod();
            })
        .when(spiedManager)
        .dropEntityIfExists(any(), anyList(), any(), anyMap(), anyBoolean());

    LocalIcebergCatalog spiedCatalog = newIcebergCatalog(CATALOG_NAME, spiedManager, fileIOFactory);
    spiedCatalog.initialize(
        CATALOG_NAME,
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));
    return spiedCatalog;
  }

  @Test
  public void testDropViewWithCatalogPathCannotBeResolved() {
    catalog.createNamespace(NS);
    catalog
        .buildView(TABLE)
        .withSchema(SCHEMA)
        .withDefaultNamespace(NS)
        .withQuery("spark", "SELECT * FROM ns.tbl")
        .create();

    PolarisMetaStoreManager spiedManager = spy(metaStoreManager);
    doReturn(new DropEntityResult(BaseResult.ReturnStatus.CATALOG_PATH_CANNOT_BE_RESOLVED, null))
        .when(spiedManager)
        .dropEntityIfExists(any(), anyList(), any(), anyMap(), anyBoolean());

    LocalIcebergCatalog spiedCatalog = newIcebergCatalog(CATALOG_NAME, spiedManager, fileIOFactory);
    spiedCatalog.initialize(
        CATALOG_NAME,
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));

    boolean result = spiedCatalog.dropView(TABLE);
    Assertions.assertThat(result).isFalse();
  }

  @Test
  public void testDropNamespaceWithCatalogPathCannotBeResolved() {
    catalog.createNamespace(NS);

    PolarisMetaStoreManager spiedManager = spy(metaStoreManager);
    doReturn(new DropEntityResult(BaseResult.ReturnStatus.CATALOG_PATH_CANNOT_BE_RESOLVED, null))
        .when(spiedManager)
        .dropEntityIfExists(any(), anyList(), any(), anyMap(), anyBoolean());

    LocalIcebergCatalog spiedCatalog = newIcebergCatalog(CATALOG_NAME, spiedManager, fileIOFactory);
    spiedCatalog.initialize(
        CATALOG_NAME,
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));

    boolean result = spiedCatalog.dropNamespace(NS);
    Assertions.assertThat(result).isFalse();
  }

  private TableMetadata createSampleTableMetadata(String tableLocation) {
    Schema schema =
        new Schema(
            Types.NestedField.required(1, "intType", Types.IntegerType.get()),
            Types.NestedField.required(2, "stringType", Types.StringType.get()));
    PartitionSpec partitionSpec =
        PartitionSpec.builderFor(schema).identity("intType").withSpecId(1000).build();

    return TableMetadata.newTableMetadata(schema, partitionSpec, tableLocation, ImmutableMap.of());
  }

  private ViewMetadata createSampleViewMetadata(String viewLocation) {
    return ViewMetadata.builder()
        .setLocation(viewLocation)
        .addSchema(
            new Schema(
                Types.NestedField.required(1, "intType", Types.IntegerType.get()),
                Types.NestedField.required(2, "stringType", Types.StringType.get())))
        .addVersion(
            ImmutableViewVersion.builder()
                .versionId(1)
                .schemaId(0)
                .timestampMillis(0)
                .defaultNamespace(Namespace.empty())
                .addRepresentations(
                    ImmutableSQLViewRepresentation.builder()
                        .sql("SELECT 1")
                        .dialect("spark")
                        .build())
                .build())
        .setCurrentVersionId(1)
        .build();
  }

  private void createNonExistingNamespaces(Namespace namespace) {
    // Pre-create namespaces if they don't exist
    for (int i = 1; i <= namespace.length(); i++) {
      Namespace nsLevel = Namespace.of(Arrays.copyOf(namespace.levels(), i));
      if (!catalog.namespaceExists(nsLevel)) {
        catalog.createNamespace(nsLevel);
      }
    }
  }

  @ParameterizedTest
  @MethodSource
  public void testRetriableException(Exception exception, boolean shouldRetry) {
    Assertions.assertThat(LocalIcebergCatalog.SHOULD_RETRY_REFRESH_PREDICATE.test(exception))
        .isEqualTo(shouldRetry);
  }

  static Stream<Arguments> testRetriableException() {
    Set<Integer> NON_RETRYABLE_CODES = Set.of(401, 403, 404);
    Set<Integer> RETRYABLE_CODES = Set.of(408, 504);

    // Create a map of HTTP code returned from a cloud provider to whether it should be retried
    Map<Integer, Boolean> cloudCodeMappings = new HashMap<>();
    NON_RETRYABLE_CODES.forEach(code -> cloudCodeMappings.put(code, false));
    RETRYABLE_CODES.forEach(code -> cloudCodeMappings.put(code, true));

    return Stream.of(
            Stream.of(
                Arguments.of(new RuntimeException(new IOException("Connection reset")), true),
                Arguments.of(RetryableException.builder().build(), true),
                Arguments.of(NonRetryableException.builder().build(), false)),
            IcebergExceptionMapper.getAccessDeniedHints().stream()
                .map(hint -> Arguments.of(new RuntimeException(hint), false)),
            cloudCodeMappings.entrySet().stream()
                .flatMap(entry ->
                    Stream.of(
                        Arguments.of(
                            new HttpResponseException(
                                "", new FakeAzureHttpResponse(entry.getKey()), ""),
                            entry.getValue()),
                        Arguments.of(new StorageException(entry.getKey(), ""), entry.getValue()))),
            IcebergExceptionMapper.RETRYABLE_AZURE_HTTP_CODES.stream()
                .map(code ->
                    Arguments.of(
                        new HttpResponseException("", new FakeAzureHttpResponse(code), ""), true)))
        .flatMap(Function.identity());
  }

  @Test
  public void testFileIOWrapper() {
    MeasuredFileIOFactory measured = new MeasuredFileIOFactory();
    LocalIcebergCatalog catalog = newIcebergCatalog(CATALOG_NAME, metaStoreManager, measured);
    catalog.initialize(
        CATALOG_NAME,
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));

    Assertions.assertThat(measured.getNumOutputFiles() + measured.getInputBytes())
        .as("Nothing was created yet")
        .isEqualTo(0);

    catalog.createNamespace(TestData.NAMESPACE);
    Table table = catalog.buildTable(TestData.TABLE, TestData.SCHEMA).create();

    // Asserting greaterThan 0 is sufficient for validating that the wrapper works without making
    // assumptions about the
    // specific implementations of table operations.
    Assertions.assertThat(measured.getNumOutputFiles()).as("A table was created").isGreaterThan(0);

    table.updateProperties().set("foo", "bar").commit();
    Assertions.assertThat(measured.getInputBytes())
        .as("A table was read and written, but a trip to storage was made")
        .isEqualTo(0);

    Assertions.assertThat(catalog.dropTable(TestData.TABLE))
        .as("Table deletion should succeed")
        .isTrue();
    TaskEntity taskEntity =
        TaskEntity.of(
            metaStoreManager
                .loadTasks(polarisContext, "testExecutor", PageToken.fromLimit(1))
                .getEntities()
                .getFirst());
    Map<String, String> properties = taskEntity.getInternalPropertiesAsMap();
    properties.put(CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO");
    taskEntity =
        TaskEntity.of(
            new PolarisBaseEntity.Builder(taskEntity).internalPropertiesAsMap(properties).build());
    TaskFileIOSupplier taskFileIOSupplier =
        new TaskFileIOSupplier(
            new FileIOFactory() {
              @Override
              public FileIO loadFileIO(
                  @NonNull StorageAccessConfig accessConfig,
                  @NonNull String ioImplClassName,
                  @NonNull Map<String, String> properties) {
                return measured.loadFileIO(
                    accessConfig, "org.apache.iceberg.inmemory.InMemoryFileIO", Map.of());
              }
            },
            storageAccessConfigProvider);

    TableCleanupTaskHandler handler =
        new TableCleanupTaskHandler(
            Mockito.mock(), clock, metaStoreManagerFactory, taskFileIOSupplier);
    handler.handleTask(taskEntity, polarisContext);
    Assertions.assertThat(measured.getNumDeletedFiles()).as("A table was deleted").isGreaterThan(0);
  }

  @Test
  public void testRegisterTableWithSlashlessMetadataLocation() {
    LocalIcebergCatalog catalog = catalog();
    Assertions.assertThatThrownBy(
            () -> catalog.registerTable(TABLE, "metadata_location_without_slashes"))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Invalid metadata file location");
  }

  @Test
  public void testRegisterTableOverwriteUpdatesMetadataLocation() {
    LocalIcebergCatalog catalog = catalog();
    Namespace namespace = Namespace.of("register_overwrite_update");
    TableIdentifier table = TableIdentifier.of(namespace, "table");
    if (requiresNamespaceCreate()) {
      catalog.createNamespace(namespace);
    }

    // Create initial table
    Table created = catalog.buildTable(table, SCHEMA).create();
    TableMetadata currentMetadata = ((BaseTable) created).operations().current();
    String currentMetadataLocation = currentMetadata.metadataFileLocation();
    String oldTableUuid = currentMetadata.uuid();
    String newTableUuid = UUID.randomUUID().toString();
    String metadataDir =
        currentMetadataLocation.substring(0, currentMetadataLocation.lastIndexOf('/') + 1);
    String newMetadataLocation = metadataDir + "overwrite-v1.metadata.json";
    String updatedMetadataJson =
        TableMetadataParser.toJson(currentMetadata).replace(oldTableUuid, newTableUuid);
    fileIO.addFile(newMetadataLocation, updatedMetadataJson.getBytes(UTF_8));

    // Register with overwrite=true should update the metadata location
    Table overwritten = catalog.registerTable(table, newMetadataLocation, true);

    EntityResult entityResult =
        metaStoreManager.readEntityByName(
            polarisContext,
            List.of(catalogEntity),
            PolarisEntityType.NAMESPACE,
            PolarisEntitySubType.NULL_SUBTYPE,
            namespace.toString());
    Assertions.assertThat(entityResult).returns(true, EntityResult::isSuccess);
    EntityResult tableResult =
        metaStoreManager.readEntityByName(
            polarisContext,
            List.of(catalogEntity, entityResult.getEntity()),
            PolarisEntityType.TABLE_LIKE,
            PolarisEntitySubType.ICEBERG_TABLE,
            table.name());
    Assertions.assertThat(tableResult).returns(true, EntityResult::isSuccess);
    Assertions.assertThat(IcebergTableLikeEntity.of(tableResult.getEntity()).getMetadataLocation())
        .isEqualTo(newMetadataLocation);

    Assertions.assertThat(((BaseTable) overwritten).operations().current().metadataFileLocation())
        .isEqualTo(newMetadataLocation);
    Assertions.assertThat(((BaseTable) overwritten).operations().current().uuid())
        .isEqualTo(newTableUuid);
    Assertions.assertThat(
            ((BaseTable) catalog.loadTable(table)).operations().current().metadataFileLocation())
        .isEqualTo(newMetadataLocation);
    Assertions.assertThat(((BaseTable) catalog.loadTable(table)).operations().current().uuid())
        .isEqualTo(newTableUuid);
  }

  @Test
  public void testRegisterTableOverwriteUpdatesBaseLocation() {
    LocalIcebergCatalog catalog = catalog();
    Namespace namespace = Namespace.of("register_overwrite_base_location");
    TableIdentifier table = TableIdentifier.of(namespace, "table");
    if (requiresNamespaceCreate()) {
      catalog.createNamespace(namespace);
    }

    Table created = catalog.buildTable(table, SCHEMA).create();
    TableMetadata currentMetadata = ((BaseTable) created).operations().current();
    String oldTableLocation = currentMetadata.location();
    String newTableLocation = STORAGE_LOCATION + "/register_overwrite_base_location/table_moved/";

    String newMetadataLocation = newTableLocation + "metadata/overwrite-moved.metadata.json";
    String movedMetadataJson =
        TableMetadataParser.toJson(currentMetadata).replace(oldTableLocation, newTableLocation);
    fileIO.addFile(newMetadataLocation, movedMetadataJson.getBytes(UTF_8));

    Table overwritten = catalog.registerTable(table, newMetadataLocation, true);

    EntityResult entityResult =
        metaStoreManager.readEntityByName(
            polarisContext,
            List.of(catalogEntity),
            PolarisEntityType.NAMESPACE,
            PolarisEntitySubType.NULL_SUBTYPE,
            namespace.toString());
    Assertions.assertThat(entityResult).returns(true, EntityResult::isSuccess);
    EntityResult tableResult =
        metaStoreManager.readEntityByName(
            polarisContext,
            List.of(catalogEntity, entityResult.getEntity()),
            PolarisEntityType.TABLE_LIKE,
            PolarisEntitySubType.ICEBERG_TABLE,
            table.name());
    Assertions.assertThat(tableResult).returns(true, EntityResult::isSuccess);
    Assertions.assertThat(IcebergTableLikeEntity.of(tableResult.getEntity()).getBaseLocation())
        .isEqualTo(newTableLocation);

    Assertions.assertThat(((BaseTable) overwritten).operations().current().metadataFileLocation())
        .isEqualTo(newMetadataLocation);
    Assertions.assertThat(
            ((BaseTable) catalog.loadTable(table)).operations().current().metadataFileLocation())
        .isEqualTo(newMetadataLocation);
  }

  @Test
  public void testRegisterTableTreatsTableAsExistingWhenStoredMetadataIsMissing() {
    LocalIcebergCatalog catalog = catalog();
    Namespace namespace = Namespace.of("register_overwrite_missing_metadata");
    TableIdentifier table = TableIdentifier.of(namespace, "table");
    if (requiresNamespaceCreate()) {
      catalog.createNamespace(namespace);
    }

    Table created = catalog.buildTable(table, SCHEMA).create();
    TableMetadata currentMetadata = ((BaseTable) created).operations().current();
    String staleMetadataLocation = currentMetadata.metadataFileLocation();
    String metadataDir =
        staleMetadataLocation.substring(0, staleMetadataLocation.lastIndexOf('/') + 1);
    String newMetadataLocation = metadataDir + "recovered-v1.metadata.json";
    fileIO.addFile(
        newMetadataLocation, TableMetadataParser.toJson(currentMetadata).getBytes(UTF_8));

    // The metadata file the table still points at is gone; re-registering is how that is repaired,
    // so the existence check must not depend on reading it.
    fileIO.deleteFile(staleMetadataLocation);

    // The table is still there, so a register without overwrite must report it as existing
    // rather than fail on the unreadable file.
    Assertions.assertThatThrownBy(() -> catalog.registerTable(table, newMetadataLocation, false))
        .isInstanceOf(AlreadyExistsException.class);

    catalog.registerTable(table, newMetadataLocation, true);

    Assertions.assertThat(
            ((BaseTable) catalog.loadTable(table)).operations().current().metadataFileLocation())
        .isEqualTo(newMetadataLocation);
  }

  @Test
  public void testRegisterTableOverwriteCreatesWhenMissing() {
    LocalIcebergCatalog catalog = catalog();
    Namespace namespace = Namespace.of("register_overwrite_create");
    TableIdentifier sourceTable = TableIdentifier.of(namespace, "source_table");
    TableIdentifier targetTable = TableIdentifier.of(namespace, "target_table");
    if (requiresNamespaceCreate()) {
      catalog.createNamespace(namespace);
    }

    // Create source table and get its metadata location
    Table source = catalog.buildTable(sourceTable, SCHEMA).create();
    String metadataLocation = ((BaseTable) source).operations().current().metadataFileLocation();

    // Register target table with overwrite=true when it doesn't exist should create it
    Table registered = catalog.registerTable(targetTable, metadataLocation, true);

    Assertions.assertThat(registered).isInstanceOf(BaseTable.class);
    Assertions.assertThat(
            ((BaseTable) catalog.loadTable(targetTable))
                .operations()
                .current()
                .metadataFileLocation())
        .isEqualTo(metadataLocation);
  }

  @Test
  public void testRegisterTableOverwriteFalseRejectsExistingTable() {
    LocalIcebergCatalog catalog = catalog();
    Namespace namespace = Namespace.of("register_overwrite_conflict");
    TableIdentifier table = TableIdentifier.of(namespace, "table");
    if (requiresNamespaceCreate()) {
      catalog.createNamespace(namespace);
    }

    // Create table and try to register with overwrite=false should throw
    catalog.buildTable(table, SCHEMA).create();

    Assertions.assertThatThrownBy(() -> catalog.registerTable(table, "s3://bucket/path", false))
        .isInstanceOf(AlreadyExistsException.class)
        .hasMessageContaining("Table already exists");
  }

  @Test
  public void testRegisterTableRejectsExistingView() {
    // Note: there exists a similar test in ViewCatalogTests.registerTableThatAlreadyExistsAsView,
    // but it doesn't cover register with overwrite
    LocalIcebergCatalog catalog = catalog();
    Namespace namespace = Namespace.of("register_view_conflict");
    TableIdentifier identifier = TableIdentifier.of(namespace, "entity");
    if (requiresNamespaceCreate()) {
      catalog.createNamespace(namespace);
    }

    catalog
        .buildView(identifier)
        .withSchema(SCHEMA)
        .withDefaultNamespace(namespace)
        .withQuery("spark", "SELECT * FROM ns.tbl")
        .create();

    Assertions.assertThatThrownBy(() -> catalog.registerTable(identifier, "s3://bucket/path", true))
        .isInstanceOf(AlreadyExistsException.class)
        .hasMessageContaining("View with same name already exists");
    Assertions.assertThatThrownBy(
            () -> catalog.registerTable(identifier, "s3://bucket/path", false))
        .isInstanceOf(AlreadyExistsException.class)
        .hasMessageContaining("View with same name already exists");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testRegisterTableRejectsMetadataFileOutsideAllowedLocations(boolean overwrite) {
    LocalIcebergCatalog catalog = catalog();
    Namespace namespace = Namespace.of("register_disallowed_metadata");
    TableIdentifier table = TableIdentifier.of(namespace, "table");
    if (requiresNamespaceCreate()) {
      catalog.createNamespace(namespace);
    }

    String forbiddenMetadataLocation = "s3://forbidden-bucket/table/metadata/v1.metadata.json";

    Assertions.assertThatThrownBy(
            () -> catalog.registerTable(table, forbiddenMetadataLocation, overwrite))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("Invalid location");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testRegisterTableRejectsTableLocationOutsideAllowedLocations(boolean overwrite) {
    LocalIcebergCatalog catalog = catalog();
    Namespace namespace = Namespace.of("register_disallowed_table_location");
    TableIdentifier table = TableIdentifier.of(namespace, "table");
    if (requiresNamespaceCreate()) {
      catalog.createNamespace(namespace);
    }

    // Metadata file is at an allowed location, but the table location embedded inside it is not.
    String metadataLocation =
        STORAGE_LOCATION + "/register_disallowed_table_location/table/metadata/v1.metadata.json";

    fileIO.addFile(
        metadataLocation,
        TableMetadataParser.toJson(createSampleTableMetadata("s3://forbidden-bucket/table/"))
            .getBytes(UTF_8));

    Assertions.assertThatThrownBy(() -> catalog.registerTable(table, metadataLocation, overwrite))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("Invalid location");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testRegisterTableRejectsMetadataFileOutsideTableLocation(boolean overwrite) {
    updateCatalogProperties(
        Map.of(
            FeatureConfiguration.ALLOW_EXTERNAL_METADATA_FILE_LOCATION.catalogConfig(), "false"));

    LocalIcebergCatalog catalog = catalog();
    Namespace namespace = Namespace.of("register_metadata_outside_table_location");
    TableIdentifier table = TableIdentifier.of(namespace, "table");
    if (requiresNamespaceCreate()) {
      catalog.createNamespace(namespace);
    }

    if (overwrite) {
      catalog.buildTable(table, SCHEMA).create();
    }

    // The table's base location and the metadata file location arg are both within STORAGE_LOCATION
    // (allowed), but the metadata file arg is in a different directory than the table location
    // embedded in the metadata content.
    String tableLocation = STORAGE_LOCATION + "/register_metadata_outside_table_location/table/";
    // Metadata file sits outside the table's directory tree
    String metadataLocation =
        STORAGE_LOCATION + "/register_metadata_outside_table_location/other_dir/v1.metadata.json";
    TableMetadata tableMetadata = createSampleTableMetadata(tableLocation);
    fileIO.addFile(metadataLocation, TableMetadataParser.toJson(tableMetadata).getBytes(UTF_8));

    Assertions.assertThatThrownBy(() -> catalog.registerTable(table, metadataLocation, overwrite))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("is not allowed outside of table location");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testRegisterTableAllowsMetadataFileOutsideTableLocationWhenFlagEnabled(
      boolean overwrite) {
    updateCatalogProperties(
        Map.of(FeatureConfiguration.ALLOW_EXTERNAL_METADATA_FILE_LOCATION.catalogConfig(), "true"));

    LocalIcebergCatalog catalog = catalog();
    Namespace namespace = Namespace.of("register_metadata_outside_table_location_allowed");
    TableIdentifier table = TableIdentifier.of(namespace, "table");
    if (requiresNamespaceCreate()) {
      catalog.createNamespace(namespace);
    }

    if (overwrite) {
      catalog.buildTable(table, SCHEMA).create();
    }

    String tableLocation =
        STORAGE_LOCATION + "/register_metadata_outside_table_location_allowed/table/";
    String metadataLocation =
        STORAGE_LOCATION
            + "/register_metadata_outside_table_location_allowed/other_dir/v1.metadata.json";
    fileIO.addFile(
        metadataLocation,
        TableMetadataParser.toJson(createSampleTableMetadata(tableLocation)).getBytes(UTF_8));

    Assertions.assertThat(catalog.registerTable(table, metadataLocation, overwrite)).isNotNull();
  }

  @Test
  public void testRegisterViewRejectsMetadataFileOutsideAllowedLocations() {
    LocalIcebergCatalog catalog = catalog();
    Namespace namespace = Namespace.of("register_view_disallowed_metadata");
    TableIdentifier view = TableIdentifier.of(namespace, "view");
    if (requiresNamespaceCreate()) {
      catalog.createNamespace(namespace);
    }

    String forbiddenMetadataLocation = "s3://forbidden-bucket/view/metadata/v1.metadata.json";

    Assertions.assertThatThrownBy(() -> catalog.registerView(view, forbiddenMetadataLocation))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("Invalid location");
  }

  @Test
  public void testRegisterViewRejectsViewLocationOutsideAllowedLocations() {
    LocalIcebergCatalog catalog = catalog();
    Namespace namespace = Namespace.of("register_view_disallowed_view_location");
    TableIdentifier view = TableIdentifier.of(namespace, "view");
    if (requiresNamespaceCreate()) {
      catalog.createNamespace(namespace);
    }
    // Metadata file is at an allowed location, but the view location inside it is forbidden.
    String metadataLocation =
        STORAGE_LOCATION + "/register_view_disallowed_view_location/view/metadata/v1.metadata.json";
    fileIO.addFile(
        metadataLocation,
        ViewMetadataParser.toJson(createSampleViewMetadata("s3://forbidden-bucket/view/"))
            .getBytes(UTF_8));

    Assertions.assertThatThrownBy(() -> catalog.registerView(view, metadataLocation))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("Invalid location");
  }

  @Test
  public void testRegisterViewRejectsMetadataFileOutsideViewLocation() {
    updateCatalogProperties(
        Map.of(
            FeatureConfiguration.ALLOW_EXTERNAL_METADATA_FILE_LOCATION.catalogConfig(), "false"));

    LocalIcebergCatalog catalog = catalog();
    Namespace namespace = Namespace.of("register_view_metadata_outside_view_location");
    TableIdentifier view = TableIdentifier.of(namespace, "view");
    if (requiresNamespaceCreate()) {
      catalog.createNamespace(namespace);
    }

    String viewLocation =
        STORAGE_LOCATION + "/register_view_metadata_outside_view_location/other_view/";
    String metadataLocation =
        STORAGE_LOCATION
            + "/register_view_metadata_outside_view_location/view/metadata/v1.metadata.json";
    fileIO.addFile(
        metadataLocation,
        ViewMetadataParser.toJson(createSampleViewMetadata(viewLocation)).getBytes(UTF_8));

    Assertions.assertThatThrownBy(() -> catalog.registerView(view, metadataLocation))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("is not allowed outside of table location");
  }

  @Test
  public void testRegisterViewAllowsMetadataFileOutsideViewLocationWhenFlagEnabled() {
    updateCatalogProperties(
        Map.of(FeatureConfiguration.ALLOW_EXTERNAL_METADATA_FILE_LOCATION.catalogConfig(), "true"));

    LocalIcebergCatalog catalog = catalog();
    Namespace namespace = Namespace.of("register_view_metadata_outside_view_location_allowed");
    TableIdentifier view = TableIdentifier.of(namespace, "view");
    if (requiresNamespaceCreate()) {
      catalog.createNamespace(namespace);
    }

    String viewLocation =
        STORAGE_LOCATION + "/register_view_metadata_outside_view_location_allowed/other_view/";
    String metadataLocation =
        STORAGE_LOCATION
            + "/register_view_metadata_outside_view_location_allowed/view/metadata/v1.metadata.json";
    fileIO.addFile(
        metadataLocation,
        ViewMetadataParser.toJson(createSampleViewMetadata(viewLocation)).getBytes(UTF_8));

    Assertions.assertThat(catalog.registerView(view, metadataLocation)).isNotNull();
  }

  @Test
  public void testRegisterTableRejectsMetadataLocationOutsideAllowedLocations() {
    FileIOFactory fileIOFactorySpy = spy(fileIOFactory);
    LocalIcebergCatalog testCatalog =
        newIcebergCatalog(catalog().name(), metaStoreManager, fileIOFactorySpy);
    testCatalog.setCatalogFileIo(new InMemoryFileIO());
    testCatalog.initialize(
        CATALOG_NAME,
        ImmutableMap.<String, String>builder()
            .put(CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO")
            .putAll(TABLE_PREFIXES)
            .buildKeepingLast());

    testCatalog.createNamespace(TABLE.namespace());

    Assertions.assertThatThrownBy(() ->
            testCatalog.registerTable(
                TABLE, "s3://other-bucket/path/to/table/metadata/v1.metadata.json"))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("Invalid locations");

    Mockito.verify(fileIOFactorySpy, Mockito.never()).loadFileIO(any(), any(), anyMap());
  }

  @Test
  public void testConcurrencyConflictCreateTableUpdatedDuringFinalTransaction() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");
    Assumptions.assumeTrue(
        supportsNestedNamespaces(), "Only applicable if nested namespaces are supported");

    final String tableLocation = "s3://externally-owned-bucket/table/";
    final String tableMetadataLocation = tableLocation + "metadata/v1.metadata.json";

    // Use a spy so that non-transactional pre-requisites succeed normally, but we inject
    // a concurrency failure at final commit.
    PolarisMetaStoreManager spyMetaStore = spy(metaStoreManager);
    final LocalIcebergCatalog catalog = newIcebergCatalog(CATALOG_NAME, spyMetaStore);
    catalog.initialize(
        CATALOG_NAME,
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));

    Namespace namespace = Namespace.of("parent", "child1");

    createNonExistingNamespaces(namespace);

    final TableIdentifier table = TableIdentifier.of(namespace, "conflict_table");

    doReturn(
            new EntityResult(
                BaseResult.ReturnStatus.ENTITY_ALREADY_EXISTS,
                PolarisEntitySubType.ICEBERG_TABLE.getCode()))
        .when(spyMetaStore)
        .createEntityIfNotExists(any(), any(), any());
    Assertions.assertThatThrownBy(() -> catalog.createTable(table, SCHEMA))
        .isInstanceOf(AlreadyExistsException.class)
        .hasMessageContaining("conflict_table");
  }

  @Test
  public void testConcurrencyConflictUpdateTableDuringFinalTransaction() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");
    Assumptions.assumeTrue(
        supportsNestedNamespaces(), "Only applicable if nested namespaces are supported");

    final String tableLocation = "s3://externally-owned-bucket/table/";
    final String tableMetadataLocation = tableLocation + "metadata/v1.metadata.json";

    // Use a spy so that non-transactional pre-requisites succeed normally, but we inject
    // a concurrency failure at final commit.
    PolarisMetaStoreManager spyMetaStore = spy(metaStoreManager);
    final LocalIcebergCatalog catalog = newIcebergCatalog(CATALOG_NAME, spyMetaStore);
    catalog.initialize(
        CATALOG_NAME,
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));
    Namespace namespace = Namespace.of("parent", "child1");

    createNonExistingNamespaces(namespace);

    final TableIdentifier tableId = TableIdentifier.of(namespace, "conflict_table");

    Table table = catalog.buildTable(tableId, SCHEMA).create();

    doReturn(new EntityResult(BaseResult.ReturnStatus.TARGET_ENTITY_CONCURRENTLY_MODIFIED, null))
        .when(spyMetaStore)
        .updateEntityPropertiesIfNotChanged(any(), any(), any());

    UpdateSchema update = table.updateSchema().addColumn("new_col", Types.LongType.get());
    Schema expected = update.apply();

    Assertions.assertThatThrownBy(() -> update.commit())
        .isInstanceOf(CommitConflictException.class)
        .hasMessageContaining("conflict_table");
  }

  static Stream<Arguments> ambiguousCommitOutcomes() {
    return Stream.of(false, true)
        .flatMap(view ->
            Stream.of("confirmed", "mismatch", "readFailure", "notFound")
                .map(outcome -> Arguments.of(view, outcome)));
  }

  @ParameterizedTest
  @MethodSource("ambiguousCommitOutcomes")
  public void testAmbiguousCommitReconciliation(boolean view, String outcome) {
    PolarisMetaStoreManager manager = spy(metaStoreManager);
    LocalIcebergCatalog catalog = newIcebergCatalog(CATALOG_NAME, manager);
    catalog.initialize(
        CATALOG_NAME,
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));
    catalog.createNamespace(NS);
    if (view) {
      catalog
          .buildView(TABLE)
          .withSchema(SCHEMA)
          .withDefaultNamespace(NS)
          .withQuery("spark", VIEW_QUERY)
          .create();
    } else {
      catalog.buildTable(TABLE, SCHEMA).create();
    }

    List<IcebergTableLikeEntity> attempted = new ArrayList<>();
    PersistenceCommitStateUnknownException unknown =
        new PersistenceCommitStateUnknownException("Lost commit response");
    doAnswer(
            invocation -> {
              attempted.add(new IcebergTableLikeEntity(invocation.getArgument(2)));
              if (!outcome.equals("mismatch")) {
                invocation.callRealMethod();
              }
              // Install read failures only after persistence, leaving pre-commit reads intact.
              if (outcome.equals("readFailure")) {
                doThrow(new RuntimeException("database unavailable"))
                    .when(manager)
                    .loadEntity(any(), anyLong(), anyLong(), any());
              } else if (outcome.equals("notFound")) {
                doReturn(new EntityResult(BaseResult.ReturnStatus.ENTITY_NOT_FOUND, null))
                    .when(manager)
                    .loadEntity(any(), anyLong(), anyLong(), any());
              }
              throw unknown;
            })
        .when(manager)
        .updateEntityPropertiesIfNotChanged(any(), any(), any());

    Runnable commit =
        () -> {
          if (view) {
            catalog.loadView(TABLE).updateProperties().set("reconciliation", "test").commit();
          } else {
            catalog.loadTable(TABLE).updateProperties().set("reconciliation", "test").commit();
          }
        };
    if (outcome.equals("confirmed")) {
      commit.run();
    } else {
      Assertions.assertThatThrownBy(commit::run).isSameAs(unknown);
    }
    Assertions.assertThat(attempted).hasSize(1);
    String location = attempted.get(0).getMetadataLocation();
    // Even a failed read after an applied write must leave the published metadata readable.
    if (view) {
      Assertions.assertThat(ViewMetadataParser.read(fileIO.newInputFile(location)).properties())
          .containsEntry("reconciliation", "test");
    } else {
      Assertions.assertThat(TableMetadataParser.read(fileIO, location).properties())
          .containsEntry("reconciliation", "test");
    }
    if (outcome.equals("readFailure")) {
      Assertions.assertThat(unknown.getSuppressed())
          .singleElement()
          .satisfies(failure -> Assertions.assertThat(failure).hasMessage("database unavailable"));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testAmbiguousNotificationConfirmsTimestamp(boolean applied) {
    Assumptions.assumeTrue(supportsNotifications());
    PolarisMetaStoreManager manager = spy(metaStoreManager);
    LocalIcebergCatalog catalog = newIcebergCatalog(CATALOG_NAME, manager);
    catalog.initialize(
        CATALOG_NAME,
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));
    catalog.createNamespace(NS);
    Table table = catalog.buildTable(TABLE, SCHEMA).create();
    TableMetadata metadata = ((BaseTable) table).operations().current();
    NotificationRequest request = new NotificationRequest();
    request.setNotificationType(NotificationType.UPDATE);
    TableUpdateNotification update = new TableUpdateNotification();
    update.setTableName(TABLE.name());
    update.setTableUuid(metadata.uuid());
    update.setMetadataLocation(metadata.metadataFileLocation());
    update.setTimestamp(10L);
    request.setPayload(update);
    catalog.sendNotification(TABLE, request);
    Mockito.clearInvocations(manager);

    PersistenceCommitStateUnknownException unknown =
        new PersistenceCommitStateUnknownException("Lost notification response");
    doAnswer(
            invocation -> {
              if (applied) {
                invocation.callRealMethod();
              }
              throw unknown;
            })
        .when(manager)
        .updateEntityPropertiesIfNotChanged(any(), any(), any());
    update.setTimestamp(30L);
    if (applied) {
      Assertions.assertThat(catalog.sendNotification(TABLE, request)).isTrue();
      update.setTimestamp(20L);
      Assertions.assertThatThrownBy(() -> catalog.sendNotification(TABLE, request))
          .isInstanceOf(AlreadyExistsException.class);
    } else {
      Assertions.assertThatThrownBy(() -> catalog.sendNotification(TABLE, request))
          .isSameAs(unknown);
    }
    Assertions.assertThat(readTableEntity(TABLE).getLastAdmittedNotificationTimestamp())
        .contains(applied ? 30L : 10L);
    Mockito.verify(manager).updateEntityPropertiesIfNotChanged(any(), any(), any());
  }

  @Test
  public void testCommitRetriesConcurrentModificationAtFinalTransaction() {
    PolarisMetaStoreManager spyMetaStore = spy(metaStoreManager);
    LocalIcebergCatalog catalog = newIcebergCatalog(CATALOG_NAME, spyMetaStore);
    catalog.initialize(
        CATALOG_NAME,
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));
    if (requiresNamespaceCreate()) {
      catalog.createNamespace(NS);
    }
    catalog.buildTable(TABLE, SCHEMA).create();
    TableOperations ops = ((BaseTable) catalog.loadTable(TABLE)).operations();

    // Lose the final compare-and-set once, as when another commit lands after the earlier
    // metadata location check.
    doReturn(new EntityResult(BaseResult.ReturnStatus.TARGET_ENTITY_CONCURRENTLY_MODIFIED, null))
        .doCallRealMethod()
        .when(spyMetaStore)
        .updateEntityPropertiesIfNotChanged(any(), any(), any());

    UpdateTableRequest request =
        new UpdateTableRequest(
            List.of(), List.of(new MetadataUpdate.SetProperties(Map.of("test-key", "test-value"))));
    new CatalogHandlerUtils(5, false).commit(ops, request);

    assertThat(catalog.loadTable(TABLE).properties()).containsEntry("test-key", "test-value");
  }

  @Test
  public void testCommitConflictAtFinalTransactionExhaustsRetries() {
    PolarisMetaStoreManager spyMetaStore = spy(metaStoreManager);
    LocalIcebergCatalog catalog = newIcebergCatalog(CATALOG_NAME, spyMetaStore);
    catalog.initialize(
        CATALOG_NAME,
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));
    if (requiresNamespaceCreate()) {
      catalog.createNamespace(NS);
    }
    catalog.buildTable(TABLE, SCHEMA).create();
    TableOperations ops = ((BaseTable) catalog.loadTable(TABLE)).operations();

    // Lose every final compare-and-set: one attempt plus two retries, then 409.
    doReturn(new EntityResult(BaseResult.ReturnStatus.TARGET_ENTITY_CONCURRENTLY_MODIFIED, null))
        .when(spyMetaStore)
        .updateEntityPropertiesIfNotChanged(any(), any(), any());

    UpdateTableRequest request =
        new UpdateTableRequest(
            List.of(), List.of(new MetadataUpdate.SetProperties(Map.of("test-key", "test-value"))));
    assertThatThrownBy(() -> new CatalogHandlerUtils(2, false).commit(ops, request))
        .isInstanceOf(CommitConflictException.class);
    verify(spyMetaStore, times(3)).updateEntityPropertiesIfNotChanged(any(), any(), any());
  }

  @Test
  public void testRequirementFailureAfterFinalTransactionConflictIsNotRetried() {
    PolarisMetaStoreManager spyMetaStore = spy(metaStoreManager);
    LocalIcebergCatalog catalog = newIcebergCatalog(CATALOG_NAME, spyMetaStore);
    catalog.initialize(
        CATALOG_NAME,
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));
    if (requiresNamespaceCreate()) {
      catalog.createNamespace(NS);
    }
    catalog.buildTable(TABLE, SCHEMA).create();
    TableOperations ops = ((BaseTable) catalog.loadTable(TABLE)).operations();
    int baseSchemaId = ops.current().currentSchemaId();

    // The first compare-and-set loses to a concurrent schema change, so the retry finds the
    // request's schema requirement false and must reject it without further attempts.
    AtomicInteger calls = new AtomicInteger();
    doAnswer(
            invocation -> {
              if (calls.getAndIncrement() == 0) {
                catalog
                    .loadTable(TABLE)
                    .updateSchema()
                    .addColumn("concurrent", Types.LongType.get())
                    .commit();
                return new EntityResult(
                    BaseResult.ReturnStatus.TARGET_ENTITY_CONCURRENTLY_MODIFIED, null);
              }
              return invocation.callRealMethod();
            })
        .when(spyMetaStore)
        .updateEntityPropertiesIfNotChanged(any(), any(), any());

    UpdateTableRequest request =
        new UpdateTableRequest(
            List.of(new UpdateRequirement.AssertCurrentSchemaID(baseSchemaId)),
            List.of(new MetadataUpdate.SetProperties(Map.of("test-key", "test-value"))));
    assertThatThrownBy(() -> new CatalogHandlerUtils(5, false).commit(ops, request))
        .isInstanceOf(CommitFailedException.class);
    // The lost compare-and-set and the concurrent schema change; no retry reached the metastore.
    assertThat(calls).hasValue(2);
    assertThat(catalog.loadTable(TABLE).properties()).doesNotContainKey("test-key");
  }

  static Stream<Arguments> renameFailureStatuses() {
    return Stream.of(
        // Transient conflict: entity present but concurrently modified -> 503, retryable.
        Arguments.of(
            BaseResult.ReturnStatus.TARGET_ENTITY_CONCURRENTLY_MODIFIED,
            PolarisServiceUnavailableException.class),
        // Source path could not be resolved (e.g. concurrently dropped) -> 404, not retryable.
        Arguments.of(
            BaseResult.ReturnStatus.ENTITY_CANNOT_BE_RESOLVED, NoSuchNamespaceException.class),
        // Target path could not be resolved (e.g. concurrently dropped) -> 404, not retryable.
        Arguments.of(
            BaseResult.ReturnStatus.CATALOG_PATH_CANNOT_BE_RESOLVED,
            NoSuchNamespaceException.class));
  }

  @ParameterizedTest
  @MethodSource("renameFailureStatuses")
  public void testConcurrencyConflictRenameTable(
      BaseResult.ReturnStatus renameStatus, Class<? extends Throwable> expectedException) {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");

    // Use a spy so that resolution succeeds normally, but the final rename reports the given
    // failure status. The mapping must distinguish a transient conflict
    // (TARGET_ENTITY_CONCURRENTLY_MODIFIED -> 503, retryable) from resolution failures
    // (ENTITY_CANNOT_BE_RESOLVED / CATALOG_PATH_CANNOT_BE_RESOLVED -> 404), rather than failing
    // with an opaque 500.
    PolarisMetaStoreManager spyMetaStore = spy(metaStoreManager);
    final LocalIcebergCatalog catalog = newIcebergCatalog(CATALOG_NAME, spyMetaStore);
    catalog.initialize(
        CATALOG_NAME,
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));

    Namespace namespace = Namespace.of("rename_conflict_ns");
    catalog.createNamespace(namespace);

    final TableIdentifier from = TableIdentifier.of(namespace, "rename_from");
    final TableIdentifier to = TableIdentifier.of(namespace, "rename_to");
    catalog.buildTable(from, SCHEMA).create();

    doReturn(new EntityResult(renameStatus, null))
        .when(spyMetaStore)
        .renameEntity(any(), any(), any(), any(), any());

    Assertions.assertThatThrownBy(() -> catalog.renameTable(from, to))
        .isInstanceOf(expectedException)
        .hasMessageContaining("rename_from")
        .satisfies(e -> {
          // Polaris cannot tell when a concurrent writer finishes, so the transient conflict must
          // send Retry-After: 0 and let clients back off on their own.
          if (e instanceof PolarisServiceUnavailableException unavailable) {
            Assertions.assertThat(unavailable.getRetryAfterSeconds()).isZero();
          }
        });
  }

  @Test
  public void createCatalogWithReservedProperty() {
    Assertions.assertThatCode(
            () -> {
              newAdminService()
                  .createCatalog(
                      new CreateCatalogRequest(
                          new CatalogEntity.Builder()
                              .setDefaultBaseLocation("file://")
                              .setName("createCatalogWithReservedProperty")
                              .setProperties(ImmutableMap.of("polaris.reserved", "true"))
                              .build()
                              .asCatalog(serviceIdentityProvider)));
            })
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("reserved prefix");
  }

  @Test
  public void updateCatalogWithReservedProperty() {
    newAdminService()
        .createCatalog(
            new CreateCatalogRequest(
                new CatalogEntity.Builder()
                    .setDefaultBaseLocation("file://")
                    .setName("updateCatalogWithReservedProperty")
                    .setProperties(ImmutableMap.of("a", "b"))
                    .build()
                    .asCatalog(serviceIdentityProvider)));
    Assertions.assertThatCode(
            () -> {
              newAdminService()
                  .updateCatalog(
                      "updateCatalogWithReservedProperty",
                      UpdateCatalogRequest.builder()
                          .setCurrentEntityVersion(1)
                          .setProperties(ImmutableMap.of("polaris.reserved", "true"))
                          .build());
            })
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("reserved prefix");
    newAdminService().deleteCatalog("updateCatalogWithReservedProperty");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testTableOperationsDoesNotRefreshAfterCommit(boolean updateMetadataOnCommit) {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");

    catalog.createNamespace(NS);
    catalog.buildTable(TABLE, SCHEMA).create();

    LocalIcebergCatalog.BasePolarisTableOperations realOps =
        (LocalIcebergCatalog.BasePolarisTableOperations)
            catalog.newTableOps(TABLE, updateMetadataOnCommit);
    LocalIcebergCatalog.BasePolarisTableOperations ops = Mockito.spy(realOps);

    try (MockedStatic<TableMetadataParser> mocked =
        Mockito.mockStatic(TableMetadataParser.class, Mockito.CALLS_REAL_METHODS)) {
      TableMetadata base1 = ops.current();
      mocked.verify(
          () -> TableMetadataParser.read(Mockito.any(), Mockito.anyString()), Mockito.times(1));

      TableMetadata base2 = ops.refresh();
      mocked.verify(
          () -> TableMetadataParser.read(Mockito.any(), Mockito.anyString()), Mockito.times(1));

      Assertions.assertThat(base1.metadataFileLocation()).isEqualTo(base2.metadataFileLocation());
      Assertions.assertThat(base1).isEqualTo(base2);

      Schema newSchema =
          new Schema(Types.NestedField.optional(100, "new_col", Types.LongType.get()));
      TableMetadata newMetadata =
          TableMetadata.buildFrom(base1).setCurrentSchema(newSchema, 100).build();
      ops.commit(base2, newMetadata);
      mocked.verify(
          () -> TableMetadataParser.read(Mockito.any(), Mockito.anyString()), Mockito.times(1));

      ops.current();
      int expectedReads = updateMetadataOnCommit ? 1 : 2;
      mocked.verify(
          () -> TableMetadataParser.read(Mockito.any(), Mockito.anyString()),
          Mockito.times(expectedReads));
      ops.refresh();
      mocked.verify(
          () -> TableMetadataParser.read(Mockito.any(), Mockito.anyString()),
          Mockito.times(expectedReads));
    } finally {
      catalog.dropTable(TABLE, true);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testViewCustomMetadataLocation(boolean createWithCustomPath) {
    Assumptions.assumeTrue(requiresNamespaceCreate());
    updateCatalogProperties(
        Map.of(FeatureConfiguration.ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "true"));
    catalog.createNamespace(NS);
    String metadataPath = STORAGE_LOCATION + "/custom-view-metadata/" + UUID.randomUUID();
    var builder =
        catalog
            .buildView(TABLE)
            .withSchema(SCHEMA)
            .withDefaultNamespace(NS)
            .withQuery("spark", VIEW_QUERY);
    if (createWithCustomPath) {
      builder.withProperty("write.metadata.path", "s3://forbidden-bucket/metadata");
      Assertions.assertThatThrownBy(builder::create).isInstanceOf(ForbiddenException.class);
      builder.withProperty("write.metadata.path", metadataPath);
    }
    var view = builder.create();
    if (!createWithCustomPath) {
      view.updateProperties().set("write.metadata.path", metadataPath).commit();
    }
    ViewMetadata metadata = catalog.newViewOps(TABLE, false).current();
    Assertions.assertThat(metadata.metadataFileLocation()).startsWith(metadataPath + "/");
    Assertions.assertThat(fileIO.fileExists(metadata.metadataFileLocation())).isTrue();
    Assertions.assertThatThrownBy(() ->
            view.updateProperties()
                .set("write.metadata.path", "s3://forbidden-bucket/metadata")
                .commit())
        .isInstanceOf(ForbiddenException.class);
    Assertions.assertThat(catalog.loadView(TABLE).properties())
        .containsEntry("write.metadata.path", metadataPath);
    view.updateProperties().remove("write.metadata.path").commit();
    ViewMetadata withoutCustomPath = catalog.newViewOps(TABLE, false).current();
    Assertions.assertThat(withoutCustomPath.metadataFileLocation())
        .startsWith(LocationUtil.stripTrailingSlash(withoutCustomPath.location()) + "/metadata/");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testViewCustomMetadataLocationRespectsStructuredLocations(boolean legacyView) {
    Assumptions.assumeTrue(requiresNamespaceCreate());
    updateCatalogProperties(
        Map.of(FeatureConfiguration.ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "false"));
    catalog.createNamespace(NS);
    assertThatThrownBy(() ->
            catalog
                .buildView(TABLE)
                .withSchema(SCHEMA)
                .withDefaultNamespace(NS)
                .withQuery("spark", VIEW_QUERY)
                .withProperty("write.metadata.path", STORAGE_LOCATION + "/outside-view")
                .create())
        .isInstanceOf(ForbiddenException.class);
    var view =
        catalog
            .buildView(TABLE)
            .withSchema(SCHEMA)
            .withDefaultNamespace(NS)
            .withQuery("spark", VIEW_QUERY)
            .create();
    if (legacyView) {
      removeRecordedViewLocations(TABLE, true);
    }
    Assertions.assertThatThrownBy(() ->
            view.updateProperties()
                .set(
                    "write.metadata.path",
                    LocationUtil.stripTrailingSlash(view.location()) + "-outside-view")
                .commit())
        .isInstanceOf(ForbiddenException.class);
    String metadataPath = LocationUtil.stripTrailingSlash(view.location()) + "/custom-metadata";
    view.updateProperties().set("write.metadata.path", metadataPath).commit();
    Assertions.assertThat(catalog.newViewOps(TABLE, false).current().metadataFileLocation())
        .startsWith(metadataPath + "/");
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testViewUnchangedLegacyMetadataPathRemainsWritable(boolean missingStoredBase) {
    Assumptions.assumeTrue(requiresNamespaceCreate());
    updateCatalogProperties(
        Map.of(FeatureConfiguration.ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "true"));
    catalog.createNamespace(NS);
    var view =
        catalog
            .buildView(TABLE)
            .withSchema(SCHEMA)
            .withDefaultNamespace(NS)
            .withQuery("spark", VIEW_QUERY)
            .create();
    String metadataPath = LocationUtil.stripTrailingSlash(view.location()) + "-metadata";
    view.updateProperties().set("write.metadata.path", metadataPath).commit();
    if (missingStoredBase) {
      removeRecordedViewLocations(TABLE, true);
    }
    updateCatalogProperties(
        Map.of(FeatureConfiguration.ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "false"));
    view.updateProperties().set("comment", "updated").commit();
    view.updateProperties().set("write.metadata.path", metadataPath + "/").commit();
    var replaced =
        catalog
            .buildView(TABLE)
            .withSchema(SCHEMA)
            .withDefaultNamespace(NS)
            .withQuery("spark", "SELECT 1")
            .withProperty("write.metadata.path", metadataPath)
            .createOrReplace();
    replaced.updateProperties().set("comment", "updated again").commit();
    assertThat(catalog.newViewOps(TABLE, false).current().metadataFileLocation())
        .startsWith(metadataPath + "/");
    assertThatThrownBy(() ->
            replaced
                .updateProperties()
                .set("write.metadata.path", metadataPath + "-changed")
                .commit())
        .isInstanceOf(ForbiddenException.class);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testViewOperationsDoesNotRefreshAfterCommit(boolean updateMetadataOnCommit) {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");

    catalog.createNamespace(NS);
    catalog
        .buildView(TABLE)
        .withSchema(SCHEMA)
        .withDefaultNamespace(NS)
        .withQuery("spark", VIEW_QUERY)
        .create();

    ViewOperations ops = catalog.newViewOps(TABLE, updateMetadataOnCommit);

    try (MockedStatic<ViewMetadataParser> mocked =
        Mockito.mockStatic(ViewMetadataParser.class, Mockito.CALLS_REAL_METHODS)) {
      ViewMetadata base1 = ops.current();
      mocked.verify(() -> ViewMetadataParser.read(Mockito.any(InputFile.class)), Mockito.times(1));

      ViewMetadata base2 = ops.refresh();
      mocked.verify(() -> ViewMetadataParser.read(Mockito.any(InputFile.class)), Mockito.times(1));

      Assertions.assertThat(base1.metadataFileLocation()).isEqualTo(base2.metadataFileLocation());

      ViewMetadata newMetadata =
          ViewMetadata.buildFrom(base2).setProperties(Map.of("new_prop", "new_value")).build();
      ops.commit(base2, newMetadata);
      mocked.verify(() -> ViewMetadataParser.read(Mockito.any(InputFile.class)), Mockito.times(1));

      ops.current();
      int expectedReads = updateMetadataOnCommit ? 1 : 2;
      mocked.verify(
          () -> ViewMetadataParser.read(Mockito.any(InputFile.class)),
          Mockito.times(expectedReads));
      ops.refresh();
      mocked.verify(
          () -> ViewMetadataParser.read(Mockito.any(InputFile.class)),
          Mockito.times(expectedReads));
    } finally {
      catalog.dropView(TABLE);
    }
  }

  private boolean metadataFileExists(String location) {
    try {
      return fileIO.newInputFile(location).exists();
    } catch (NotFoundException e) {
      return false;
    }
  }

  @Test
  public void testDeleteRemovedMetadataFilesIsSkippedUnderTransactionWorkspace() {
    catalog.createNamespace(NS);

    // Enable delete-after-commit and keep only one previous version so the original
    // metadata file becomes a deletion candidate on the next commit.
    Map<String, String> deleteAfterCommitProps =
        ImmutableMap.of(
            TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "true",
            TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "1");

    Table table1 =
        catalog.buildTable(TABLE, SCHEMA).withProperties(deleteAfterCommitProps).create();
    TableIdentifier table2Id = TableIdentifier.of(NS, "table-for-txn-sibling");
    catalog.buildTable(table2Id, SCHEMA).withProperties(deleteAfterCommitProps).create();

    // Capture the create metadata (v1) location; with previous-versions-max=1 this becomes
    // eligible for deletion after the next commit.
    String createMetadataLocation =
        ((BaseTable) table1).operations().current().metadataFileLocation();

    // Perform an initial append on table1 (v1 -> v2).
    table1.newFastAppend().appendFile(FILE_A).commit();
    BaseTable baseTable1 = (BaseTable) catalog.loadTable(TABLE);
    TableOperations ops1 = baseTable1.operations();
    TableMetadata preCommitMeta1 = ops1.current();

    // Simulate exactly what commitTransaction does: swap in the workspace manager.
    PolarisMetaStoreManager realManager = metaStoreManager;
    TransactionWorkspaceMetaStoreManager ws =
        new TransactionWorkspaceMetaStoreManager(diagServices, realManager);
    List<MetadataFileCleanup> collectedCleanups = new ArrayList<>();
    catalog.setMetaStoreManager(ws, collectedCleanups::add);

    try {
      // Now perform a commit "as if" inside commitTransaction for table1 (v2 -> v3).
      // This should write new metadata but must NOT delete the create metadata (v1).
      Schema newSchema =
          new Schema(
              Types.NestedField.optional(100, "txn_col", Types.LongType.get()),
              Types.NestedField.required(1, "id", Types.LongType.get()),
              Types.NestedField.optional(2, "data", Types.StringType.get()));
      TableMetadata newMeta1 =
          TableMetadata.buildFrom(preCommitMeta1).setCurrentSchema(newSchema, 100).build();

      ops1.commit(preCommitMeta1, newMeta1);

      // Critical assertion: without the fix, deleteRemovedMetadataFiles would run eagerly
      // and remove v1. With the fix it is deferred/collected by the workspace-aware consumer.
      assertThat(metadataFileExists(createMetadataLocation))
          .as("Old metadata file must NOT be deleted while TransactionWorkspace is active")
          .isTrue();

      // Verify that the cleanup was collected (i.e. passed to the collector) and that
      // replaying it deletes the old metadata file.
      assertThat(collectedCleanups).hasSize(1);
      MetadataFileCleanup cleanup = collectedCleanups.get(0);
      CatalogUtil.deleteRemovedMetadataFiles(
          cleanup.io(), cleanup.baseMetadata(), cleanup.newMetadata());
      assertThat(metadataFileExists(createMetadataLocation))
          .as("Replaying the collected cleanup should delete the old metadata file")
          .isFalse();

      // Verify the new metadata was written.
      String newLocToCheck = newMeta1.metadataFileLocation();
      try {
        TableMetadata post = ops1.current();
        if (post != null && post.metadataFileLocation() != null) {
          newLocToCheck = post.metadataFileLocation();
        }
      } catch (Exception ignored) {
      }
      assertThat(metadataFileExists(newLocToCheck))
          .as("New metadata file must have been written")
          .isTrue();

    } finally {
      // Restore real manager before cleanup drops, because dropEntity is illegal under
      // TransactionWorkspace.
      catalog.setMetaStoreManager(realManager);
      catalog.dropTable(TABLE, false);
      catalog.dropTable(table2Id, false);
    }
  }

  @Test
  public void testPurgeRejectedForTableWithoutRecordedLocation() {
    catalog.createNamespace(NS);
    catalog.buildTable(TABLE, SCHEMA).create();
    EntityResult namespaceResult =
        metaStoreManager.readEntityByName(
            polarisContext,
            List.of(catalogEntity),
            PolarisEntityType.NAMESPACE,
            PolarisEntitySubType.NULL_SUBTYPE,
            NS.toString());
    EntityResult tableResult =
        metaStoreManager.readEntityByName(
            polarisContext,
            List.of(catalogEntity, namespaceResult.getEntity()),
            PolarisEntityType.TABLE_LIKE,
            PolarisEntitySubType.ICEBERG_TABLE,
            TABLE.name());
    IcebergTableLikeEntity entity = IcebergTableLikeEntity.of(tableResult.getEntity());
    assertThat(
            metaStoreManager
                .updateEntityPropertiesIfNotChanged(
                    polarisContext,
                    List.of(catalogEntity, namespaceResult.getEntity()),
                    new IcebergTableLikeEntity.Builder(entity).setBaseLocation(null).build())
                .isSuccess())
        .isTrue();

    assertThatThrownBy(() -> catalog.dropTable(TABLE, true))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("drop it without purge");
    assertThat(catalog.tableExists(TABLE)).isTrue();
  }

  @Test
  public void testPurgeTaskRecordsCustomDataAndMetadataLocations() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");

    updateCatalogProperties(
        Map.of(FeatureConfiguration.ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "true"));

    catalog.createNamespace(NS);
    String dataLocation =
        "%s/purge-data/%s"
            .formatted(LocationUtil.stripTrailingSlash(STORAGE_LOCATION), UUID.randomUUID());
    String metadataLocation =
        "%s/purge-metadata/%s"
            .formatted(LocationUtil.stripTrailingSlash(STORAGE_LOCATION), UUID.randomUUID());
    catalog
        .buildTable(TABLE, SCHEMA)
        .withProperty(TableProperties.WRITE_DATA_LOCATION, dataLocation)
        .withProperty(TableProperties.WRITE_METADATA_LOCATION, metadataLocation)
        .create();

    assertThat(catalog.dropTable(TABLE, true)).isTrue();

    List<PolarisBaseEntity> tasks =
        metaStoreManager
            .loadTasks(polarisContext, "testExecutor", PageToken.fromLimit(1))
            .getEntities();
    assertThat(tasks).hasSize(1);
    assertThat(
            TaskUtils.storageLocations(
                TaskEntity.of(tasks.getFirst()).getInternalPropertiesAsMap()))
        .contains(dataLocation, metadataLocation);
  }

  @Test
  public void testPurgeTaskFallsBackToMetadataLocationsForEntityWithoutLocationProperty() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");

    updateCatalogProperties(
        Map.of(FeatureConfiguration.ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "true"));

    catalog.createNamespace(NS);
    String dataLocation =
        "%s/legacy-data/%s"
            .formatted(LocationUtil.stripTrailingSlash(STORAGE_LOCATION), UUID.randomUUID());
    String metadataLocation =
        "%s/legacy-metadata/%s"
            .formatted(LocationUtil.stripTrailingSlash(STORAGE_LOCATION), UUID.randomUUID());
    catalog
        .buildTable(TABLE, SCHEMA)
        .withProperty(TableProperties.WRITE_DATA_LOCATION, dataLocation)
        .withProperty(TableProperties.WRITE_METADATA_LOCATION, metadataLocation)
        .create();

    // Simulate a table created before Polaris 1.3.0: no LOCATION nor write paths on the entity
    EntityResult namespaceResult =
        metaStoreManager.readEntityByName(
            polarisContext,
            List.of(catalogEntity),
            PolarisEntityType.NAMESPACE,
            PolarisEntitySubType.NULL_SUBTYPE,
            NS.toString());
    EntityResult tableResult =
        metaStoreManager.readEntityByName(
            polarisContext,
            List.of(catalogEntity, namespaceResult.getEntity()),
            PolarisEntityType.TABLE_LIKE,
            PolarisEntitySubType.ICEBERG_TABLE,
            TABLE.name());
    IcebergTableLikeEntity entity = IcebergTableLikeEntity.of(tableResult.getEntity());
    Map<String, String> legacyInternalProperties =
        new HashMap<>(entity.getInternalPropertiesAsMap());
    legacyInternalProperties.remove(IcebergTableLikeEntity.LOCATION);
    legacyInternalProperties.remove(IcebergTableLikeEntity.USER_SPECIFIED_WRITE_DATA_LOCATION_KEY);
    legacyInternalProperties.remove(
        IcebergTableLikeEntity.USER_SPECIFIED_WRITE_METADATA_LOCATION_KEY);
    assertThat(
            metaStoreManager
                .updateEntityPropertiesIfNotChanged(
                    polarisContext,
                    List.of(catalogEntity, namespaceResult.getEntity()),
                    new IcebergTableLikeEntity.Builder(entity)
                        .setInternalProperties(legacyInternalProperties)
                        .build())
                .isSuccess())
        .isTrue();

    assertThat(catalog.dropTable(TABLE, true)).isTrue();

    List<PolarisBaseEntity> tasks =
        metaStoreManager
            .loadTasks(polarisContext, "testExecutor", PageToken.fromLimit(1))
            .getEntities();
    assertThat(tasks).hasSize(1);
    assertThat(
            TaskUtils.storageLocations(
                TaskEntity.of(tasks.getFirst()).getInternalPropertiesAsMap()))
        .contains(dataLocation, metadataLocation);
  }

  @Test
  public void testPurgeRejectedForTableWithMetadataLocationDifferentFromEntity() {
    catalog.createNamespace(NS);
    Table table = catalog.buildTable(TABLE, SCHEMA).create();
    TableMetadata current = ((BaseTable) table).operations().current();
    TableMetadata relocated =
        TableMetadata.buildFrom(current).setLocation("s3://other-bucket").build();
    fileIO.addFile(
        current.metadataFileLocation(), TableMetadataParser.toJson(relocated).getBytes(UTF_8));

    assertThatThrownBy(() -> catalog.dropTable(TABLE, true)).isInstanceOf(ForbiddenException.class);
    assertThat(catalog.listTables(NS)).contains(TABLE);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {TableProperties.WRITE_DATA_LOCATION, TableProperties.WRITE_METADATA_LOCATION})
  public void testPurgeRejectedForTableWithCustomLocationDifferentFromEntity(String key) {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");

    updateCatalogProperties(
        Map.of(FeatureConfiguration.ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "true"));

    catalog.createNamespace(NS);
    String customLocation =
        "%s/purge-custom/%s"
            .formatted(LocationUtil.stripTrailingSlash(STORAGE_LOCATION), UUID.randomUUID());
    Table table = catalog.buildTable(TABLE, SCHEMA).withProperty(key, customLocation).create();
    TableMetadata current = ((BaseTable) table).operations().current();
    TableMetadata tampered =
        TableMetadata.buildFrom(current)
            .setProperties(Map.of(key, "s3://other-bucket/elsewhere"))
            .build();
    fileIO.addFile(
        current.metadataFileLocation(), TableMetadataParser.toJson(tampered).getBytes(UTF_8));

    assertThatThrownBy(() -> catalog.dropTable(TABLE, true)).isInstanceOf(ForbiddenException.class);
    assertThat(catalog.listTables(NS)).contains(TABLE);
  }

  @Test
  public void testRemovedMetadataFilesAreDeletedAfterCommit() {
    catalog.createNamespace(NS);
    Table table =
        catalog
            .buildTable(TABLE, SCHEMA)
            .withProperties(
                ImmutableMap.of(
                    TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "true",
                    TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "1"))
            .create();
    String v1Location = ((BaseTable) table).operations().current().metadataFileLocation();

    table.newFastAppend().appendFile(FILE_A).commit();
    table.newFastAppend().appendFile(FILE_B).commit();

    assertThat(metadataFileExists(v1Location)).isFalse();
  }

  @Test
  public void testRemovedMetadataFilesOutsideRecordedLocationsAreKeptAfterCommit() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");

    updateCatalogProperties(
        Map.of(FeatureConfiguration.ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "true"));

    catalog.createNamespace(NS);
    String oldMetadataPath =
        "%s/old-metadata/%s"
            .formatted(LocationUtil.stripTrailingSlash(STORAGE_LOCATION), UUID.randomUUID());
    String newMetadataPath =
        "%s/new-metadata/%s"
            .formatted(LocationUtil.stripTrailingSlash(STORAGE_LOCATION), UUID.randomUUID());
    Table table =
        catalog
            .buildTable(TABLE, SCHEMA)
            .withProperties(
                ImmutableMap.of(
                    TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "true",
                    TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "1",
                    TableProperties.WRITE_METADATA_LOCATION, oldMetadataPath))
            .create();
    String v1Location = ((BaseTable) table).operations().current().metadataFileLocation();
    assertThat(v1Location).startsWith(oldMetadataPath);

    // Moves the metadata path: the old path is no longer recorded on the entity after this commit
    table.updateProperties().set(TableProperties.WRITE_METADATA_LOCATION, newMetadataPath).commit();
    table.newFastAppend().appendFile(FILE_A).commit();
    table.newFastAppend().appendFile(FILE_B).commit();

    // v1 is no longer referenced by the table, but it is outside the recorded locations
    assertThat(metadataFileExists(v1Location)).isTrue();
  }

  @Test
  public void testDeleteRemovedMetadataFilesIsPerformedOnSuccessfulCommit() {
    // Positive test: simulate the collector replay on successful commit (no workspace active).
    // This validates that deletes are performed when using the pluggable cleanup.
    catalog.createNamespace(NS);

    Map<String, String> deleteAfterCommitProps =
        ImmutableMap.of(
            TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED, "true",
            TableProperties.METADATA_PREVIOUS_VERSIONS_MAX, "1");

    Table table = catalog.buildTable(TABLE, SCHEMA).withProperties(deleteAfterCommitProps).create();
    String v1Location = ((BaseTable) table).operations().current().metadataFileLocation();

    // First commit (v1 -> v2) with the default immediate-delete logic.
    table.newFastAppend().appendFile(FILE_A).commit();

    // Use a collector for the next commit (v2 -> v3) to test the replay logic.
    List<MetadataFileCleanup> collected = new ArrayList<>();
    catalog.setMetaStoreManager(metaStoreManager, collected::add);

    try {
      // This commit makes v1 eligible for deletion, but the delete is collected.
      table.newFastAppend().appendFile(FILE_B).commit();

      // At this point, the delete was collected, not performed yet.
      assertThat(metadataFileExists(v1Location))
          .as("Old metadata file still exists before replay")
          .isTrue();

      // Explicitly verify that the collector captured a cleanup targeting v1.
      assertThat(collected)
          .as("Collector should have captured cleanup for v1 metadata")
          .anyMatch(cleanup ->
              cleanup.baseMetadata().previousFiles().stream()
                  .map(TableMetadata.MetadataLogEntry::file)
                  .anyMatch(v1Location::equals));

      // Replay the collected deletes (simulates success path after batch).
      for (MetadataFileCleanup cleanup : collected) {
        CatalogUtil.deleteRemovedMetadataFiles(
            cleanup.io(), cleanup.baseMetadata(), cleanup.newMetadata());
      }

      // Now it should be deleted.
      assertThat(metadataFileExists(v1Location))
          .as("Old metadata file should be deleted after replaying collected cleanup")
          .isFalse();
    } finally {
      catalog.setMetaStoreManager(metaStoreManager);
      catalog.dropTable(TABLE, false);
    }
  }

  @Test
  public void testRefreshRejectsMetadataWithLocationDifferentFromEntity() throws IOException {
    catalog.createNamespace(NS);
    Table table = catalog.buildTable(TABLE, SCHEMA).create();
    rewriteCurrentMetadata(table, json -> json.put("location", "s3://other-bucket"));

    assertThatThrownBy(() -> catalog.loadTable(TABLE))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining("does not match its stored location");
  }

  @ParameterizedTest
  @ValueSource(
      strings = {TableProperties.WRITE_DATA_LOCATION, TableProperties.WRITE_METADATA_LOCATION})
  public void testRefreshRejectsMetadataWithWritePathDifferentFromEntity(String property)
      throws IOException {
    catalog.createNamespace(NS);
    Table table = catalog.buildTable(TABLE, SCHEMA).create();
    rewriteCurrentMetadata(
        table, json -> ((ObjectNode) json.get("properties")).put(property, "s3://other-bucket"));

    assertThatThrownBy(() -> catalog.loadTable(TABLE))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining(property);
  }

  @Test
  public void testFirstCommitValidatesLocationsOfEntityWithoutRecordedLocations()
      throws IOException {
    catalog.createNamespace(NS);
    Table table = catalog.buildTable(TABLE, SCHEMA).create();
    removeRecordedLocations(TABLE);
    rewriteCurrentMetadata(
        table,
        json ->
            ((ObjectNode) json.get("properties"))
                .put(TableProperties.WRITE_DATA_LOCATION, "s3://other-bucket/data"));

    Table loaded = catalog.loadTable(TABLE);
    assertThatThrownBy(() -> loaded.updateProperties().set("some-key", "some-value").commit())
        .isInstanceOf(ForbiddenException.class);
  }

  @Test
  public void testRefreshAcceptsAnyLocationForEntityWithoutRecordedLocations() throws IOException {
    catalog.createNamespace(NS);
    Table table = catalog.buildTable(TABLE, SCHEMA).create();
    removeRecordedLocations(TABLE);
    rewriteCurrentMetadata(table, json -> json.put("location", "s3://other-bucket"));

    assertThat(catalog.loadTable(TABLE).location()).isEqualTo("s3://other-bucket");
  }

  @Test
  public void testNotificationRecordsMovedTableLocation() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");
    Assumptions.assumeTrue(
        supportsNotifications(), "Only applicable if notifications are supported");

    String suffix = UUID.randomUUID().toString();
    String location1 = String.format("s3://my-bucket/path/to/data/table1_%s", suffix);
    String location2 = String.format("s3://my-bucket/path/to/data/table2_%s", suffix);
    updateCatalogProperties(
        Map.of(FeatureConfiguration.ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "true"));
    @SuppressWarnings("resource")
    LocalIcebergCatalog catalog = catalog();
    TableIdentifier table = TableIdentifier.of(Namespace.of("parent"), "my_table");

    String uuid = null;
    for (String location : List.of(location1, location2)) {
      String metadataLocation = location + "/metadata/v1.metadata.json";
      TableMetadata metadata =
          TableMetadata.newTableMetadata(
              SCHEMA, PartitionSpec.unpartitioned(), location, ImmutableMap.of());
      fileIO.addFile(metadataLocation, TableMetadataParser.toJson(metadata).getBytes(UTF_8));

      NotificationRequest request = new NotificationRequest();
      request.setNotificationType(uuid == null ? NotificationType.CREATE : NotificationType.UPDATE);
      TableUpdateNotification update = new TableUpdateNotification();
      update.setMetadataLocation(metadataLocation);
      update.setTableName(table.name());
      update.setTableUuid(metadata.uuid());
      update.setTimestamp(uuid == null ? 230950845L : 230950846L);
      request.setPayload(update);
      catalog.sendNotification(table, request);
      uuid = metadata.uuid();

      assertThat(readTableEntity(table).getBaseLocation()).isEqualTo(location + "/");
      assertThat(catalog.loadTable(table).location()).isEqualTo(location);
    }
  }

  @Test
  public void testFirstCommitRecordsLocationsOfEntityWithoutRecordedLocations() {
    catalog.createNamespace(NS);
    catalog.buildTable(TABLE, SCHEMA).create();
    removeRecordedLocations(TABLE);

    catalog.loadTable(TABLE).updateProperties().set("some-key", "some-value").commit();

    assertThat(readTableEntity(TABLE).getInternalPropertiesAsMap())
        .containsKey(IcebergTableLikeEntity.LOCATION);
  }

  /** Overwrites the table's current metadata file in place with the given changes. */
  private void rewriteCurrentMetadata(Table table, Consumer<ObjectNode> changes)
      throws IOException {
    TableMetadata current = ((BaseTable) table).operations().current();
    ObjectNode json = (ObjectNode) JsonUtil.mapper().readTree(TableMetadataParser.toJson(current));
    changes.accept(json);
    fileIO.addFile(current.metadataFileLocation(), JsonUtil.mapper().writeValueAsBytes(json));
  }

  private List<PolarisEntityCore> catalogPath(Namespace namespace) {
    EntityResult namespaceResult =
        metaStoreManager.readEntityByName(
            polarisContext,
            List.of(catalogEntity),
            PolarisEntityType.NAMESPACE,
            PolarisEntitySubType.NULL_SUBTYPE,
            namespace.toString());
    return List.of(catalogEntity, namespaceResult.getEntity());
  }

  private IcebergTableLikeEntity readViewEntity(TableIdentifier identifier) {
    return IcebergTableLikeEntity.of(
        metaStoreManager
            .readEntityByName(
                polarisContext,
                catalogPath(identifier.namespace()),
                PolarisEntityType.TABLE_LIKE,
                PolarisEntitySubType.ICEBERG_VIEW,
                identifier.name())
            .getEntity());
  }

  /** Removes the locations recorded on the view entity, as for legacy entities. */
  private void removeRecordedViewLocations(TableIdentifier identifier, boolean removeBaseLocation) {
    IcebergTableLikeEntity entity = readViewEntity(identifier);
    Map<String, String> internalProperties = new HashMap<>(entity.getInternalPropertiesAsMap());
    internalProperties.remove(IcebergTableLikeEntity.LOCATION);
    internalProperties.remove(IcebergTableLikeEntity.USER_SPECIFIED_WRITE_METADATA_LOCATION_KEY);
    EntityResult result =
        metaStoreManager.updateEntityPropertiesIfNotChanged(
            polarisContext,
            catalogPath(identifier.namespace()),
            new IcebergTableLikeEntity.Builder(entity)
                .setBaseLocation(removeBaseLocation ? null : entity.getBaseLocation())
                .setInternalProperties(internalProperties)
                .build());
    assertThat(result.isSuccess()).isTrue();
  }

  private IcebergTableLikeEntity readTableEntity(TableIdentifier identifier) {
    return IcebergTableLikeEntity.of(
        metaStoreManager
            .readEntityByName(
                polarisContext,
                catalogPath(identifier.namespace()),
                PolarisEntityType.TABLE_LIKE,
                PolarisEntitySubType.ICEBERG_TABLE,
                identifier.name())
            .getEntity());
  }

  /** Removes the locations recorded on the table entity, as for entities written before 1.3.0. */
  private void removeRecordedLocations(TableIdentifier identifier) {
    IcebergTableLikeEntity entity = readTableEntity(identifier);
    Map<String, String> internalProperties = new HashMap<>(entity.getInternalPropertiesAsMap());
    internalProperties.remove(IcebergTableLikeEntity.LOCATION);
    internalProperties.remove(IcebergTableLikeEntity.USER_SPECIFIED_WRITE_DATA_LOCATION_KEY);
    internalProperties.remove(IcebergTableLikeEntity.USER_SPECIFIED_WRITE_METADATA_LOCATION_KEY);
    EntityResult result =
        metaStoreManager.updateEntityPropertiesIfNotChanged(
            polarisContext,
            catalogPath(identifier.namespace()),
            new IcebergTableLikeEntity.Builder(entity)
                .setInternalProperties(internalProperties)
                .build());
    assertThat(result.isSuccess()).isTrue();
  }

  @Test
  public void testTableInternalPropertiesStoredOnCommit() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");

    catalog.createNamespace(NS);
    catalog.buildTable(TABLE, SCHEMA).create();
    catalog.loadTable(TABLE).newFastAppend().appendFile(FILE_A).commit();
    catalog
        .loadTable(TABLE)
        .updateProperties()
        .set(
            TableProperties.WRITE_DATA_LOCATION,
            "s3://my-bucket/path/to/data/newdb/newtable/my-data")
        .set(
            TableProperties.WRITE_METADATA_LOCATION,
            "s3://my-bucket/path/to/data/newdb/newtable/my-metadata")
        .commit();
    Table afterAppend = catalog.loadTable(TABLE);
    EntityResult schemaResult =
        metaStoreManager.readEntityByName(
            polarisContext,
            List.of(catalogEntity),
            PolarisEntityType.NAMESPACE,
            PolarisEntitySubType.NULL_SUBTYPE,
            NS.toString());
    Assertions.assertThat(schemaResult).returns(true, EntityResult::isSuccess);
    EntityResult tableResult =
        metaStoreManager.readEntityByName(
            polarisContext,
            List.of(catalogEntity, schemaResult.getEntity()),
            PolarisEntityType.TABLE_LIKE,
            PolarisEntitySubType.ICEBERG_TABLE,
            TABLE.name());
    Assertions.assertThat(tableResult)
        .returns(true, EntityResult::isSuccess)
        .extracting(er -> PolarisEntity.of(er.getEntity()))
        .extracting(PolarisEntity::getInternalPropertiesAsMap)
        .asInstanceOf(InstanceOfAssertFactories.map(String.class, String.class))
        .containsEntry(NamespaceEntity.PARENT_NAMESPACE_KEY, NS.toString())
        .containsEntry(
            IcebergTableLikeEntity.CURRENT_SNAPSHOT_ID,
            String.valueOf(afterAppend.currentSnapshot().snapshotId()))
        .containsEntry(IcebergTableLikeEntity.LOCATION, afterAppend.location())
        .containsEntry(
            IcebergTableLikeEntity.USER_SPECIFIED_WRITE_DATA_LOCATION_KEY,
            afterAppend.properties().get(TableProperties.WRITE_DATA_LOCATION))
        .containsEntry(
            IcebergTableLikeEntity.USER_SPECIFIED_WRITE_METADATA_LOCATION_KEY,
            afterAppend.properties().get(TableProperties.WRITE_METADATA_LOCATION))
        .containsEntry(IcebergTableLikeEntity.TABLE_UUID, afterAppend.uuid().toString())
        .containsEntry(
            IcebergTableLikeEntity.CURRENT_SCHEMA_ID,
            String.valueOf(afterAppend.schema().schemaId()))
        .containsEntry(
            IcebergTableLikeEntity.LAST_COLUMN_ID,
            afterAppend.schema().columns().stream()
                .max(Comparator.comparing(Types.NestedField::fieldId))
                .map(Types.NestedField::fieldId)
                .orElse(0)
                .toString())
        .containsEntry(
            IcebergTableLikeEntity.LAST_SEQUENCE_NUMBER,
            String.valueOf(afterAppend.currentSnapshot().sequenceNumber()));

    catalog.loadTable(TABLE).refresh();
    catalog.loadTable(TABLE).newFastAppend().appendFile(FILE_B).commit();
    validatePropertiesUpdated(
        schemaResult,
        IcebergTableLikeEntity.CURRENT_SNAPSHOT_ID,
        tbl -> String.valueOf(tbl.currentSnapshot().snapshotId()));

    catalog.loadTable(TABLE).refresh();
    catalog.loadTable(TABLE).updateSchema().addColumn("new_col", Types.LongType.get()).commit();
    validatePropertiesUpdated(
        schemaResult,
        IcebergTableLikeEntity.CURRENT_SCHEMA_ID,
        tbl -> String.valueOf(tbl.schema().schemaId()));

    catalog.loadTable(TABLE).refresh();
    catalog.loadTable(TABLE).replaceSortOrder().desc("new_col", NullOrder.NULLS_FIRST).commit();
    validatePropertiesUpdated(
        schemaResult,
        IcebergTableLikeEntity.DEFAULT_SORT_ORDER_ID,
        table -> String.valueOf(table.sortOrder().orderId()));
  }

  @Test
  public void testUpdatePropertiesRejectsOutOfTableWriteMetadataLocation() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");

    updateCatalogProperties(
        Map.of(
            FeatureConfiguration.ALLOW_EXTERNAL_METADATA_FILE_LOCATION.catalogConfig(), "false",
            FeatureConfiguration.ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "true"));

    catalog.createNamespace(NS);
    Table table = catalog.buildTable(TABLE, SCHEMA).create();

    String metadataDirectory =
        "%s/table-metadata/%s"
            .formatted(LocationUtil.stripTrailingSlash(STORAGE_LOCATION), UUID.randomUUID());
    String metadataPrefix = metadataDirectory + "/";

    Assertions.assertThatThrownBy(() ->
            table
                .updateProperties()
                .set(TableProperties.WRITE_METADATA_LOCATION, metadataDirectory)
                .commit())
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("is not allowed outside of table location");

    Assertions.assertThat(inMemoryFilesUnderPrefix(metadataPrefix)).isEmpty();
    Assertions.assertThat(catalog.loadTable(TABLE).properties())
        .doesNotContainKey(TableProperties.WRITE_METADATA_LOCATION);
  }

  @Test
  public void testUpdatePropertiesAcceptsInTableWriteMetadataLocation() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");

    updateCatalogProperties(
        Map.of(
            FeatureConfiguration.ALLOW_EXTERNAL_METADATA_FILE_LOCATION.catalogConfig(), "true",
            FeatureConfiguration.ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(), "true"));

    catalog.createNamespace(NS);
    Table table = catalog.buildTable(TABLE, SCHEMA).create();

    String metadataDirectory =
        "%s/custom-metadata/%s"
            .formatted(LocationUtil.stripTrailingSlash(table.location()), UUID.randomUUID());
    String metadataPrefix = metadataDirectory + "/";
    table
        .updateProperties()
        .set(TableProperties.WRITE_METADATA_LOCATION, metadataDirectory)
        .commit();

    Table updatedTable = catalog.loadTable(TABLE);
    String metadataFileLocation =
        ((BaseTable) updatedTable).operations().current().metadataFileLocation();

    Assertions.assertThat(metadataFileLocation).startsWith(metadataPrefix);
    Assertions.assertThat(fileIO.fileExists(metadataFileLocation)).isTrue();
    Assertions.assertThat(inMemoryFilesUnderPrefix(metadataPrefix)).contains(metadataFileLocation);
    Assertions.assertThat(updatedTable.properties())
        .containsEntry(TableProperties.WRITE_METADATA_LOCATION, metadataDirectory);

    // Out-of-table metadata location — allowed because catalog-level
    // ALLOW_EXTERNAL_METADATA_FILE_LOCATION is true
    String externalMetadataDir =
        "%s/table-metadata/%s"
            .formatted(LocationUtil.stripTrailingSlash(STORAGE_LOCATION), UUID.randomUUID());
    String externalPrefix = externalMetadataDir + "/";
    updatedTable
        .updateProperties()
        .set(TableProperties.WRITE_METADATA_LOCATION, externalMetadataDir)
        .commit();

    Table reloaded = catalog.loadTable(TABLE);
    String externalMetadataFile =
        ((BaseTable) reloaded).operations().current().metadataFileLocation();

    Assertions.assertThat(externalMetadataFile).startsWith(externalPrefix);
    Assertions.assertThat(fileIO.fileExists(externalMetadataFile)).isTrue();
    Assertions.assertThat(reloaded.properties())
        .containsEntry(TableProperties.WRITE_METADATA_LOCATION, externalMetadataDir);
  }

  private void validatePropertiesUpdated(
      EntityResult schemaResult, String key, Function<Table, String> expectedValue) {
    Table afterUpdate = catalog.loadTable(TABLE);
    EntityResult tableResult =
        metaStoreManager.readEntityByName(
            polarisContext,
            List.of(catalogEntity, schemaResult.getEntity()),
            PolarisEntityType.TABLE_LIKE,
            PolarisEntitySubType.ICEBERG_TABLE,
            TABLE.name());
    Assertions.assertThat(tableResult)
        .returns(true, EntityResult::isSuccess)
        .extracting(er -> PolarisEntity.of(er.getEntity()))
        .extracting(PolarisEntity::getInternalPropertiesAsMap)
        .asInstanceOf(InstanceOfAssertFactories.map(String.class, String.class))
        .containsEntry(key, expectedValue.apply(afterUpdate));
  }

  private void updateCatalogProperties(Map<String, String> properties) {
    CatalogEntity.Builder builder = new CatalogEntity.Builder(CatalogEntity.of(catalogEntity));
    properties.forEach(builder::addProperty);

    EntityResult result =
        metaStoreManager.updateEntityPropertiesIfNotChanged(
            polarisContext, List.of(PolarisEntity.toCore(catalogEntity)), builder.build());

    Assertions.assertThat(result).returns(true, EntityResult::isSuccess);
    catalogEntity = PolarisEntity.of(result.getEntity());
    this.catalog = initCatalog("my-catalog", ImmutableMap.of());
  }

  @SuppressWarnings("unchecked")
  private Set<String> inMemoryFilesUnderPrefix(String prefix) {
    try {
      var field = InMemoryFileIO.class.getDeclaredField("IN_MEMORY_FILES");
      field.setAccessible(true);
      Map<String, byte[]> files = (Map<String, byte[]>) field.get(null);
      return files.keySet().stream()
          .filter(location -> location.startsWith(prefix))
          .collect(Collectors.toSet());
    } catch (ReflectiveOperationException e) {
      throw new AssertionError("Unable to inspect in-memory file contents", e);
    }
  }

  @Test
  public void testEventsAreEmitted() {
    LocalIcebergCatalog catalog = catalog();
    catalog.createNamespace(TestData.NAMESPACE);
    Table table = catalog.buildTable(TestData.TABLE, TestData.SCHEMA).create();

    // Clear after setup so we only observe refresh events from the property commits below.
    // Events are published asynchronously via the Vert.x event bus + listener executor
    // (see PolarisServiceBusEventDispatcher / PolarisEventListeners), so the test must wait
    // for delivery rather than asserting immediately after commit.
    testPolarisEventListener.clear();

    String key = "foo";
    String valOld = "bar1";
    String valNew = "bar2";
    table.updateProperties().set(key, valOld).commit();
    table.updateProperties().set(key, valNew).commit();

    await()
        .atMost(Duration.ofSeconds(10))
        .until(() ->
            testPolarisEventListener.hasEvent(PolarisEventType.BEFORE_REFRESH_TABLE)
                && testPolarisEventListener.hasEvent(PolarisEventType.AFTER_REFRESH_TABLE));

    PolarisEvent beforeRefreshEvent =
        testPolarisEventListener.getLatest(PolarisEventType.BEFORE_REFRESH_TABLE);
    Assertions.assertThat(
            beforeRefreshEvent.attributes().getRequired(EventAttributes.TABLE_IDENTIFIER))
        .isEqualTo(TestData.TABLE);

    PolarisEvent afterRefreshEvent =
        testPolarisEventListener.getLatest(PolarisEventType.AFTER_REFRESH_TABLE);
    Assertions.assertThat(
            afterRefreshEvent.attributes().getRequired(EventAttributes.TABLE_IDENTIFIER))
        .isEqualTo(TestData.TABLE);
  }

  private static PageToken nextRequest(Page<?> previousPage) {
    return PageToken.build(previousPage.encodedResponseToken(), null, -1, () -> true);
  }

  @Test
  public void testPaginatedListTables() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");

    catalog.createNamespace(NS);

    for (int i = 0; i < 5; i++) {
      catalog.buildTable(TableIdentifier.of(NS, "pagination_table_" + i), SCHEMA).create();
    }

    try {
      // List without pagination
      Assertions.assertThat(catalog.listTables(NS)).isNotNull().hasSize(5);

      // List with a limit:
      Page<?> firstListResult = catalog.listTables(NS, PageToken.fromLimit(2));
      Assertions.assertThat(firstListResult.items().size()).isEqualTo(2);
      Assertions.assertThat(firstListResult.encodedResponseToken()).isNotNull().isNotEmpty();

      // List using the previously obtained token:
      Page<?> secondListResult = catalog.listTables(NS, nextRequest(firstListResult));
      Assertions.assertThat(secondListResult.items().size()).isEqualTo(2);
      Assertions.assertThat(secondListResult.encodedResponseToken()).isNotNull().isNotEmpty();

      // List using the final token:
      Page<?> finalListResult = catalog.listTables(NS, nextRequest(secondListResult));
      Assertions.assertThat(finalListResult.items().size()).isEqualTo(1);
      Assertions.assertThat(finalListResult.encodedResponseToken()).isNull();
    } finally {
      for (int i = 0; i < 5; i++) {
        catalog.dropTable(TableIdentifier.of(NS, "pagination_table_" + i));
      }
    }
  }

  @Test
  public void testPaginatedListViews() {
    Assumptions.assumeTrue(
        requiresNamespaceCreate(),
        "Only applicable if namespaces must be created before adding children");

    catalog.createNamespace(NS);

    for (int i = 0; i < 5; i++) {
      catalog
          .buildView(TableIdentifier.of(NS, "pagination_view_" + i))
          .withQuery("a_" + i, "SELECT 1 id")
          .withSchema(SCHEMA)
          .withDefaultNamespace(NS)
          .create();
    }

    try {
      // List without pagination
      Assertions.assertThat(catalog.listViews(NS)).isNotNull().hasSize(5);

      // List with a limit:
      Page<?> firstListResult = catalog.listViews(NS, PageToken.fromLimit(2));
      Assertions.assertThat(firstListResult.items().size()).isEqualTo(2);
      Assertions.assertThat(firstListResult.encodedResponseToken()).isNotNull().isNotEmpty();

      // List using the previously obtained token:
      Page<?> secondListResult = catalog.listViews(NS, nextRequest(firstListResult));
      Assertions.assertThat(secondListResult.items().size()).isEqualTo(2);
      Assertions.assertThat(secondListResult.encodedResponseToken()).isNotNull().isNotEmpty();

      // List using the final token:
      Page<?> finalListResult = catalog.listViews(NS, nextRequest(secondListResult));
      Assertions.assertThat(finalListResult.items().size()).isEqualTo(1);
      Assertions.assertThat(finalListResult.encodedResponseToken()).isNull();
    } finally {
      for (int i = 0; i < 5; i++) {
        catalog.dropTable(TableIdentifier.of(NS, "pagination_view_" + i));
      }
    }
  }

  @Test
  public void testPaginatedListNamespaces() {
    for (int i = 0; i < 5; i++) {
      catalog.createNamespace(Namespace.of("pagination_namespace_" + i));
    }

    try {
      // List without pagination
      Assertions.assertThat(catalog.listNamespaces()).isNotNull().hasSize(5);

      // List with a limit:
      Page<?> firstListResult = catalog.listNamespaces(Namespace.empty(), PageToken.fromLimit(2));
      Assertions.assertThat(firstListResult.items().size()).isEqualTo(2);
      Assertions.assertThat(firstListResult.encodedResponseToken()).isNotNull().isNotEmpty();

      // List using the previously obtained token:
      Page<?> secondListResult =
          catalog.listNamespaces(Namespace.empty(), nextRequest(firstListResult));
      Assertions.assertThat(secondListResult.items().size()).isEqualTo(2);
      Assertions.assertThat(secondListResult.encodedResponseToken()).isNotNull().isNotEmpty();

      // List using the final token:
      Page<?> finalListResult =
          catalog.listNamespaces(Namespace.empty(), nextRequest(secondListResult));
      Assertions.assertThat(finalListResult.items().size()).isEqualTo(1);
      Assertions.assertThat(finalListResult.encodedResponseToken()).isNull();

      // List with page size matching the amount of data, no more pages
      Page<?> firstExactListResult =
          catalog.listNamespaces(Namespace.empty(), PageToken.fromLimit(5));
      Assertions.assertThat(firstExactListResult.items().size()).isEqualTo(5);
      Assertions.assertThat(firstExactListResult.encodedResponseToken()).isNull();

      // List with huge page size:
      Page<?> bigListResult = catalog.listNamespaces(Namespace.empty(), PageToken.fromLimit(9999));
      Assertions.assertThat(bigListResult.items().size()).isEqualTo(5);
      Assertions.assertThat(bigListResult.encodedResponseToken()).isNull();
    } finally {
      for (int i = 0; i < 5; i++) {
        catalog.dropNamespace(Namespace.of("pagination_namespace_" + i));
      }
    }
  }

  @Test
  @Disabled("Test is not compatible with REST catalogs")
  @Override
  public void testLoadTableWithMissingMetadataFile(@TempDir Path tempDir) {}

  @Test
  @Disabled("Feature is not implemented yet")
  @Override
  public void createTableInUniqueLocation() {}

  @Test
  @Disabled(
      "Test is not compatible with Polaris: rename-table op does not change the table location")
  @Override
  public void dropAfterRenameDoesntCorruptTable() {}

  @Test
  public void testConflictingTableCommitDoesNotWriteMetadataFile() {
    LocalIcebergCatalog catalog = this.catalog();
    if (this.requiresNamespaceCreate()) {
      catalog.createNamespace(NS);
    }

    catalog.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC).create();

    List<String> writtenLocations = new ArrayList<>();
    FileIO spyIO = spy(fileIO);
    doAnswer(
            inv -> {
              writtenLocations.add(inv.getArgument(0));
              return inv.callRealMethod();
            })
        .when(spyIO)
        .newOutputFile(anyString());

    TableOperations realOps = ((BaseTable) catalog.loadTable(TABLE)).operations();
    TableOperations spyOps = spy(realOps);
    Mockito.when(spyOps.io()).thenReturn(spyIO);

    catalog.loadTable(TABLE).newFastAppend().appendFile(FILE_A).commit();

    TableMetadata staleBase = realOps.current();
    TableMetadata attempted =
        TableMetadata.buildFrom(staleBase).setProperties(Map.of("orphan-check", "v1")).build();

    Assertions.assertThatThrownBy(() -> spyOps.commit(staleBase, attempted))
        .isInstanceOf(CommitFailedException.class);

    Assertions.assertThat(writtenLocations).isEmpty();
  }

  @Test
  public void testFailedTableCommitDeletesWrittenMetadataFile() {
    PolarisMetaStoreManager spiedManager = spy(metaStoreManager);
    LocalIcebergCatalog spiedCatalog = newIcebergCatalog(CATALOG_NAME, spiedManager, fileIOFactory);
    spiedCatalog.initialize(
        CATALOG_NAME,
        ImmutableMap.of(
            CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));
    if (this.requiresNamespaceCreate()) {
      spiedCatalog.createNamespace(NS);
    }

    spiedCatalog.buildTable(TABLE, SCHEMA).withPartitionSpec(SPEC).create();

    List<String> writtenLocations = new ArrayList<>();
    List<String> deletedLocations = new ArrayList<>();
    FileIO spyIO = spy(fileIO);
    doAnswer(
            inv -> {
              writtenLocations.add(inv.getArgument(0));
              return inv.callRealMethod();
            })
        .when(spyIO)
        .newOutputFile(anyString());
    doAnswer(
            inv -> {
              deletedLocations.add(inv.getArgument(0));
              return inv.callRealMethod();
            })
        .when(spyIO)
        .deleteFile(anyString());

    TableOperations realOps = ((BaseTable) spiedCatalog.loadTable(TABLE)).operations();
    TableOperations spyOps = spy(realOps);
    Mockito.when(spyOps.io()).thenReturn(spyIO);

    TableMetadata base = realOps.current();
    TableMetadata updated =
        TableMetadata.buildFrom(base).setProperties(Map.of("cleanup-check", "v1")).build();

    // Persistence fails after the pre-write conflict check passes and the metadata file is written.
    doReturn(new EntityResult(BaseResult.ReturnStatus.TARGET_ENTITY_CONCURRENTLY_MODIFIED, null))
        .when(spiedManager)
        .updateEntityPropertiesIfNotChanged(any(), anyList(), any());

    Assertions.assertThatThrownBy(() -> spyOps.commit(base, updated))
        .isInstanceOf(CommitConflictException.class);

    Assertions.assertThat(writtenLocations).hasSize(1);
    Assertions.assertThat(deletedLocations).containsExactlyElementsOf(writtenLocations);
  }

  @Test
  public void testFailedRegisterTableDoesNotDeleteCallerProvidedMetadataFile() {
    LocalIcebergCatalog catalog = catalog();
    Namespace namespace = Namespace.of("register_orphan_guard");
    TableIdentifier table = TableIdentifier.of(namespace, "table");
    if (requiresNamespaceCreate()) {
      catalog.createNamespace(namespace);
    }

    Table created = catalog.buildTable(table, SCHEMA).create();
    TableMetadata currentMetadata = ((BaseTable) created).operations().current();
    String metadataDir =
        currentMetadata
            .metadataFileLocation()
            .substring(0, currentMetadata.metadataFileLocation().lastIndexOf('/') + 1);
    String externalMetadataLocation = metadataDir + "external-v1.metadata.json";
    fileIO.addFile(
        externalMetadataLocation, TableMetadataParser.toJson(currentMetadata).getBytes(UTF_8));

    Assertions.assertThatThrownBy(
            () -> catalog.registerTable(table, externalMetadataLocation, false))
        .isInstanceOf(AlreadyExistsException.class);

    Assertions.assertThat(fileIO.fileExists(externalMetadataLocation)).isTrue();
  }
}
