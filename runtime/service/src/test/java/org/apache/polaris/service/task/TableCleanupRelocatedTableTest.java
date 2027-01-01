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
package org.apache.polaris.service.task;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import io.quarkus.test.junit.QuarkusMock;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import jakarta.inject.Inject;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.types.Types;
import org.apache.polaris.core.PolarisDiagnostics;
import org.apache.polaris.core.admin.model.AwsStorageConfigInfo;
import org.apache.polaris.core.admin.model.CreateCatalogRequest;
import org.apache.polaris.core.admin.model.StorageConfigInfo;
import org.apache.polaris.core.auth.PolarisAuthorizer;
import org.apache.polaris.core.auth.PolarisPrincipal;
import org.apache.polaris.core.auth.PolarisPrincipalAttributes;
import org.apache.polaris.core.collection.ImmutableAttributeMap;
import org.apache.polaris.core.config.FeatureConfiguration;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.context.CallContext;
import org.apache.polaris.core.entity.AsyncTaskType;
import org.apache.polaris.core.entity.CatalogEntity;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.entity.PrincipalEntity;
import org.apache.polaris.core.entity.TaskEntity;
import org.apache.polaris.core.identity.provider.ServiceIdentityProvider;
import org.apache.polaris.core.persistence.MetaStoreManagerFactory;
import org.apache.polaris.core.persistence.PolarisMetaStoreManager;
import org.apache.polaris.core.persistence.resolver.ResolutionManifestFactory;
import org.apache.polaris.core.persistence.resolver.ResolverFactory;
import org.apache.polaris.core.secrets.UserSecretsManager;
import org.apache.polaris.core.storage.StorageLocation;
import org.apache.polaris.service.Profiles;
import org.apache.polaris.service.admin.PolarisAdminService;
import org.apache.polaris.service.admin.PolarisAdminServiceTestSupport;
import org.apache.polaris.service.catalog.PolarisPassthroughResolutionView;
import org.apache.polaris.service.catalog.iceberg.LocalIcebergCatalog;
import org.apache.polaris.service.catalog.io.FileIOFactory;
import org.apache.polaris.service.catalog.io.StorageAccessConfigProvider;
import org.apache.polaris.service.config.ReservedProperties;
import org.apache.polaris.service.context.catalog.PolarisPrincipalHolder;
import org.apache.polaris.service.context.catalog.RealmContextHolder;
import org.apache.polaris.service.events.PolarisEventDispatcher;
import org.apache.polaris.service.events.PolarisEventMetadataFactory;
import org.apache.polaris.service.storage.aws.StsClientsPool;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;
import software.amazon.awssdk.services.sts.model.AssumeRoleResponse;
import software.amazon.awssdk.services.sts.model.Credentials;

/**
 * Verifies that purging a table still cleans up the files under its recorded locations when older
 * snapshots reference files outside them, which happens after the table location is changed.
 */
@QuarkusTest
@TestProfile(TableCleanupRelocatedTableTest.Profile.class)
class TableCleanupRelocatedTableTest {

  public static class Profile extends Profiles.DefaultProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      return ImmutableMap.<String, String>builder()
          .putAll(super.getConfigOverrides())
          .put("polaris.features.\"DROP_WITH_PURGE_ENABLED\"", "true")
          .build();
    }
  }

  private static final String CATALOG_NAME = "test_catalog";
  private static final String STORAGE_LOCATION = "s3://my-bucket/path/to/data";
  private static final TableIdentifier TABLE = TableIdentifier.of(Namespace.of("ns"), "tbl");
  private static final Schema SCHEMA =
      new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));

  @Inject PolarisMetaStoreManager metaStoreManager;
  @Inject CallContext callContext;
  @Inject RealmConfig realmConfig;
  @Inject RealmContextHolder realmContextHolder;
  @Inject ResolutionManifestFactory resolutionManifestFactory;
  @Inject ResolverFactory resolverFactory;
  @Inject ServiceIdentityProvider serviceIdentityProvider;
  @Inject UserSecretsManager userSecretsManager;
  @Inject PolarisAuthorizer authorizer;
  @Inject ReservedProperties reservedProperties;
  @Inject PolarisPrincipalHolder principalHolder;
  @Inject PolarisDiagnostics diagnostics;
  @Inject StorageAccessConfigProvider storageAccessConfigProvider;
  @Inject FileIOFactory fileIOFactory;
  @Inject MetaStoreManagerFactory metaStoreManagerFactory;
  @Inject Clock clock;
  @Inject PolarisEventDispatcher eventDispatcher;
  @Inject PolarisEventMetadataFactory eventMetadataFactory;

  private final TaskExecutor taskExecutor = Mockito.mock(TaskExecutor.class);
  private LocalIcebergCatalog catalog;

  @BeforeEach
  void setUp() {
    String realmName = "realm_" + System.nanoTime();
    realmContextHolder.set(() -> realmName);
  }

  private void createCatalog(boolean allowUnstructuredTableLocation) {
    PrincipalEntity rootEntity =
        metaStoreManager.findRootPrincipal(callContext.getPolarisCallContext()).orElseThrow();
    PolarisPrincipal root =
        PolarisPrincipal.of(
            rootEntity.getName(),
            ImmutableAttributeMap.builder()
                .put(PolarisPrincipalAttributes.PRINCIPAL_ENTITY_ATTRIBUTE_KEY, rootEntity)
                .build(),
            Set.of("service_admin"));
    principalHolder.set(root);

    StsClient stsClient = Mockito.mock(StsClient.class);
    when(stsClient.assumeRole(isA(AssumeRoleRequest.class)))
        .thenReturn(
            AssumeRoleResponse.builder()
                .credentials(
                    Credentials.builder()
                        .accessKeyId("ak")
                        .secretAccessKey("sk")
                        .sessionToken("st")
                        .build())
                .build());
    StsClientsPool stsClientsPool = Mockito.mock(StsClientsPool.class);
    when(stsClientsPool.stsClient(any())).thenReturn(stsClient);
    QuarkusMock.installMockForType(stsClientsPool, StsClientsPool.class);

    AwsStorageConfigInfo storageConfig =
        AwsStorageConfigInfo.builder()
            .setRoleArn("arn:aws:iam::012345678901:role/test-role")
            .setExternalId("externalId")
            .setStorageType(StorageConfigInfo.StorageTypeEnum.S3)
            .setAllowedLocations(List.of(STORAGE_LOCATION))
            .build();
    PolarisAdminService adminService =
        PolarisAdminServiceTestSupport.newAdminService(
            callContext,
            resolutionManifestFactory,
            metaStoreManager,
            userSecretsManager,
            serviceIdentityProvider,
            root,
            authorizer,
            reservedProperties);
    adminService.createCatalog(
        new CreateCatalogRequest(
            new CatalogEntity.Builder()
                .setName(CATALOG_NAME)
                .setDefaultBaseLocation(STORAGE_LOCATION)
                .addProperty(CatalogProperties.FILE_IO_IMPL, InMemoryFileIO.class.getName())
                .addProperty(
                    FeatureConfiguration.ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(),
                    String.valueOf(allowUnstructuredTableLocation))
                .setStorageConfigurationInfo(realmConfig, storageConfig)
                .build()
                .asCatalog(serviceIdentityProvider)));

    catalog =
        new LocalIcebergCatalog(
            diagnostics,
            resolverFactory,
            metaStoreManager,
            callContext,
            new PolarisPassthroughResolutionView(resolutionManifestFactory, root, CATALOG_NAME),
            root,
            taskExecutor,
            storageAccessConfigProvider,
            fileIOFactory,
            eventDispatcher,
            eventMetadataFactory);
    catalog.initialize(
        CATALOG_NAME, Map.of(CatalogProperties.FILE_IO_IMPL, InMemoryFileIO.class.getName()));
  }

  /** Denies reads outside {@code locations}, as the credentials vended for a purge task do. */
  private static class ScopedFileIO extends InMemoryFileIO {
    private final Set<String> locations;

    ScopedFileIO(Set<String> locations) {
      this.locations = locations;
    }

    @Override
    public InputFile newInputFile(String path) {
      StorageLocation file = StorageLocation.of(path);
      if (locations.stream().noneMatch(l -> file.isChildOf(StorageLocation.of(l)))) {
        throw new ForbiddenException("Access denied: %s is not under %s", path, locations);
      }
      return super.newInputFile(path);
    }
  }

  @ParameterizedTest
  @CsvSource({
    // not moved: one manifest task and one batch task
    "ns/tbl, false, 2",
    // moved under its own location, allowed by default: the only manifest is skipped
    "ns/tbl/moved, false, 1",
    // moved to a sibling location and written to again: the new manifest list also references the
    // old manifest, and only the new manifest gets a task
    "ns/tbl_moved, true, 2",
  })
  void testPurgeCleansUpTableWithFilesOutsideItsLocation(
      String finalLocation, boolean allowUnstructuredTableLocation, int expectedChildTasks) {
    createCatalog(allowUnstructuredTableLocation);
    catalog.createNamespace(TABLE.namespace());
    Table table = catalog.buildTable(TABLE, SCHEMA).create();
    appendDataFile(table);
    String location = STORAGE_LOCATION + "/" + finalLocation;
    if (!table.location().equals(location)) {
      table.updateLocation().setLocation(location).commit();
    }
    if (allowUnstructuredTableLocation) {
      appendDataFile(table);
    }
    String metadataFile =
        ((HasTableOperations) catalog.loadTable(TABLE))
            .operations()
            .current()
            .metadataFileLocation();

    assertThat(catalog.dropTable(TABLE, true)).isTrue();

    ArgumentCaptor<Long> taskId = ArgumentCaptor.forClass(Long.class);
    verify(taskExecutor).addTaskHandlerContext(taskId.capture(), any());
    TaskEntity task = loadTask(taskId.getValue());
    Set<String> locations = TaskUtils.storageLocations(task.getInternalPropertiesAsMap());
    assertThat(locations).containsExactly(location + "/");
    TaskFileIOSupplier fileIOSupplier = Mockito.mock(TaskFileIOSupplier.class);
    when(fileIOSupplier.apply(any(), any())).thenAnswer(i -> new ScopedFileIO(locations));
    TaskExecutor childTasks = Mockito.mock(TaskExecutor.class);

    TableCleanupTaskHandler handler =
        new TableCleanupTaskHandler(childTasks, clock, metaStoreManagerFactory, fileIOSupplier);
    assertThatCode(() -> handler.handleTask(task, callContext)).doesNotThrowAnyException();

    ArgumentCaptor<Long> childTaskIds = ArgumentCaptor.forClass(Long.class);
    verify(childTasks, times(expectedChildTasks))
        .addTaskHandlerContext(childTaskIds.capture(), any());
    assertThat(childTaskIds.getAllValues())
        .map(this::loadTask)
        .filteredOn(child -> child.getTaskType() == AsyncTaskType.MANIFEST_FILE_CLEANUP)
        .map(child -> child.readData(ManifestFileCleanupTaskHandler.ManifestCleanupTask.class))
        .map(child -> TaskUtils.decodeManifestFileData(child.manifestFileData()).path())
        .allSatisfy(manifest -> assertThat(manifest).startsWith(location + "/"));
    assertThat(new InMemoryFileIO().fileExists(metadataFile)).isFalse();
  }

  private TaskEntity loadTask(long id) {
    return TaskEntity.of(
        metaStoreManager
            .loadEntity(callContext.getPolarisCallContext(), 0L, id, PolarisEntityType.TASK)
            .getEntity());
  }

  private static void appendDataFile(Table table) {
    table
        .newAppend()
        .appendFile(
            DataFiles.builder(PartitionSpec.unpartitioned())
                .withPath(table.location() + "/data/a.parquet")
                .withFileSizeInBytes(10)
                .withRecordCount(1)
                .build())
        .commit();
  }
}
