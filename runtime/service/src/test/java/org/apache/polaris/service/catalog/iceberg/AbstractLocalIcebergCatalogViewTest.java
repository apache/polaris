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

import static org.awaitility.Awaitility.await;

import com.google.common.collect.ImmutableMap;
import io.quarkus.test.junit.QuarkusMock;
import io.smallrye.common.annotation.Identifier;
import jakarta.inject.Inject;
import java.io.IOException;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.view.BaseView;
import org.apache.iceberg.view.View;
import org.apache.iceberg.view.ViewCatalogTests;
import org.apache.iceberg.view.ViewMetadata;
import org.apache.iceberg.view.ViewOperations;
import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.PolarisDiagnostics;
import org.apache.polaris.core.admin.model.CreateCatalogRequest;
import org.apache.polaris.core.admin.model.FileStorageConfigInfo;
import org.apache.polaris.core.admin.model.StorageConfigInfo;
import org.apache.polaris.core.auth.PolarisAuthorizer;
import org.apache.polaris.core.auth.PolarisAuthorizerImpl;
import org.apache.polaris.core.auth.PolarisPrincipal;
import org.apache.polaris.core.auth.PolarisPrincipalAttributes;
import org.apache.polaris.core.collection.ImmutableAttributeMap;
import org.apache.polaris.core.config.FeatureConfiguration;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.context.CallContext;
import org.apache.polaris.core.context.RealmContext;
import org.apache.polaris.core.entity.CatalogEntity;
import org.apache.polaris.core.entity.PrincipalEntity;
import org.apache.polaris.core.identity.provider.ServiceIdentityProvider;
import org.apache.polaris.core.persistence.PolarisMetaStoreManager;
import org.apache.polaris.core.persistence.dao.entity.BaseResult;
import org.apache.polaris.core.persistence.dao.entity.EntityResult;
import org.apache.polaris.core.persistence.resolver.ResolutionManifestFactory;
import org.apache.polaris.core.persistence.resolver.ResolverFactory;
import org.apache.polaris.core.secrets.UserSecretsManager;
import org.apache.polaris.core.storage.cache.StorageCredentialCache;
import org.apache.polaris.service.admin.PolarisAdminService;
import org.apache.polaris.service.admin.PolarisAdminServiceTestSupport;
import org.apache.polaris.service.catalog.PolarisPassthroughResolutionView;
import org.apache.polaris.service.catalog.io.FileIOFactory;
import org.apache.polaris.service.catalog.io.StorageAccessConfigProvider;
import org.apache.polaris.service.config.ReservedProperties;
import org.apache.polaris.service.events.EventAttributes;
import org.apache.polaris.service.events.PolarisEvent;
import org.apache.polaris.service.events.PolarisEventDispatcher;
import org.apache.polaris.service.events.PolarisEventMetadataFactory;
import org.apache.polaris.service.events.PolarisEventType;
import org.apache.polaris.service.events.listeners.PolarisEventListener;
import org.apache.polaris.service.events.listeners.TestPolarisEventListener;
import org.apache.polaris.service.storage.PolarisStorageIntegrationProviderImpl;
import org.apache.polaris.service.test.TestData;
import org.assertj.core.api.Assertions;
import org.assertj.core.api.Assumptions;
import org.assertj.core.configuration.PreferredAssumptionException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.mockito.Mockito;

public abstract class AbstractLocalIcebergCatalogViewTest
    extends ViewCatalogTests<LocalIcebergCatalog> {
  static {
    Assumptions.setPreferredAssumptionException(PreferredAssumptionException.JUNIT5);
  }

  public static final String CATALOG_NAME = "polaris-catalog";

  public static Map<String, String> VIEW_PREFIXES =
      Map.of(
          CatalogProperties.VIEW_DEFAULT_PREFIX + "key1", "catalog-default-key1",
          CatalogProperties.VIEW_DEFAULT_PREFIX + "key2", "catalog-default-key2",
          CatalogProperties.VIEW_DEFAULT_PREFIX + "key3", "catalog-default-key3",
          CatalogProperties.VIEW_OVERRIDE_PREFIX + "key3", "catalog-override-key3",
          CatalogProperties.VIEW_OVERRIDE_PREFIX + "key4", "catalog-override-key4");

  @Inject ServiceIdentityProvider serviceIdentityProvider;
  @Inject StorageCredentialCache storageCredentialCache;
  @Inject PolarisDiagnostics diagServices;

  @Inject
  @Identifier("test")
  PolarisEventListener polarisEventListener;

  @Inject PolarisEventDispatcher polarisEventDispatcher;
  @Inject PolarisEventMetadataFactory eventMetadataFactory;
  @Inject ResolverFactory resolverFactory;
  @Inject ResolutionManifestFactory resolutionManifestFactory;
  @Inject PolarisMetaStoreManager metaStoreManager;
  @Inject UserSecretsManager userSecretsManager;
  @Inject CallContext callContext;
  @Inject RealmConfig realmConfig;
  @Inject StorageAccessConfigProvider storageAccessConfigProvider;
  @Inject FileIOFactory fileIOFactory;

  private LocalIcebergCatalog catalog;

  private String realmName;
  private PolarisCallContext polarisContext;
  private PolarisPrincipal authenticatedRoot;
  private PolarisAuthorizer authorizer;
  private ReservedProperties reservedProperties;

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
        polarisContext,
        resolutionManifestFactory,
        metaStoreManager,
        userSecretsManager,
        serviceIdentityProvider,
        authenticatedRoot,
        authorizer,
        reservedProperties);
  }

  @BeforeEach
  public void before(TestInfo testInfo) {
    storageCredentialCache.invalidateAll();

    realmName =
        "realm_%s_%s"
            .formatted(
                testInfo.getTestMethod().map(Method::getName).orElse("test"), System.nanoTime());
    bootstrapRealm(realmName);
    RealmContext realmContext = () -> realmName;
    QuarkusMock.installMockForType(realmContext, RealmContext.class);
    polarisContext = callContext.getPolarisCallContext();

    PrincipalEntity rootPrincipal =
        metaStoreManager.findRootPrincipal(polarisContext).orElseThrow();
    authenticatedRoot =
        PolarisPrincipal.of(
            rootPrincipal.getName(),
            ImmutableAttributeMap.builder()
                .put(PolarisPrincipalAttributes.PRINCIPAL_ENTITY_ATTRIBUTE_KEY, rootPrincipal)
                .put(PolarisPrincipalAttributes.PRINCIPAL_ROLE_ALL_ATTRIBUTE_KEY, true)
                .build(),
            Set.of());

    authorizer = new PolarisAuthorizerImpl();
    reservedProperties = ReservedProperties.NONE;

    newAdminService()
        .createCatalog(
            new CreateCatalogRequest(
                new CatalogEntity.Builder()
                    .setName(CATALOG_NAME)
                    .addProperty(
                        FeatureConfiguration.ALLOW_EXTERNAL_METADATA_FILE_LOCATION.catalogConfig(),
                        "true")
                    .addProperty(
                        FeatureConfiguration.ALLOW_UNSTRUCTURED_TABLE_LOCATION.catalogConfig(),
                        "true")
                    .addProperty(
                        FeatureConfiguration.DROP_WITH_PURGE_ENABLED.catalogConfig(), "true")
                    .setDefaultBaseLocation("file://tmp")
                    .setStorageConfigurationInfo(
                        realmConfig,
                        new FileStorageConfigInfo(
                            StorageConfigInfo.StorageTypeEnum.FILE,
                            List.of("file://tmp", "*"),
                            null))
                    .build()
                    .asCatalog(serviceIdentityProvider)));

    PolarisPassthroughResolutionView passthroughView =
        new PolarisPassthroughResolutionView(
            resolutionManifestFactory, authenticatedRoot, CATALOG_NAME);

    testPolarisEventListener = (TestPolarisEventListener) polarisEventListener;
    testPolarisEventListener.clear();
    this.catalog =
        new LocalIcebergCatalog(
            diagServices,
            resolverFactory,
            metaStoreManager,
            polarisContext,
            passthroughView,
            authenticatedRoot,
            Mockito.mock(),
            storageAccessConfigProvider,
            fileIOFactory,
            polarisEventDispatcher,
            eventMetadataFactory);
    Map<String, String> properties =
        ImmutableMap.<String, String>builder()
            .put(CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO")
            .putAll(VIEW_PREFIXES)
            .build();
    this.catalog.initialize(CATALOG_NAME, properties);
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

  @Override
  protected Catalog tableCatalog() {
    return catalog;
  }

  @Override
  protected boolean requiresNamespaceCreate() {
    return true;
  }

  @Test
  public void testEventsAreEmitted() {
    LocalIcebergCatalog catalog = catalog();
    catalog.createNamespace(TestData.NAMESPACE);
    View view =
        catalog
            .buildView(TestData.TABLE)
            .withDefaultNamespace(TestData.NAMESPACE)
            .withSchema(TestData.SCHEMA)
            .withQuery("a", "b")
            .create();

    // Clear after setup; refresh events are delivered asynchronously via Vert.x.
    testPolarisEventListener.clear();

    String key = "foo";
    String valOld = "bar1";
    String valNew = "bar2";
    view.updateProperties().set(key, valOld).commit();
    view.updateProperties().set(key, valNew).commit();

    await()
        .atMost(Duration.ofSeconds(10))
        .until(() ->
            testPolarisEventListener.hasEvent(PolarisEventType.BEFORE_REFRESH_VIEW)
                && testPolarisEventListener.hasEvent(PolarisEventType.AFTER_REFRESH_VIEW));

    PolarisEvent beforeRefreshEvent =
        testPolarisEventListener.getLatest(PolarisEventType.BEFORE_REFRESH_VIEW);
    Assertions.assertThat(
            beforeRefreshEvent.attributes().getRequired(EventAttributes.VIEW_IDENTIFIER))
        .isEqualTo(TestData.TABLE);

    PolarisEvent afterRefreshEvent =
        testPolarisEventListener.getLatest(PolarisEventType.AFTER_REFRESH_VIEW);
    Assertions.assertThat(
            afterRefreshEvent.attributes().getRequired(EventAttributes.VIEW_IDENTIFIER))
        .isEqualTo(TestData.TABLE);
  }

  @Test
  public void testCommitReportsConcurrentDropAsNotFound() {
    LocalIcebergCatalog catalog = catalog();
    catalog.createNamespace(TestData.NAMESPACE);
    catalog
        .buildView(TestData.TABLE)
        .withDefaultNamespace(TestData.NAMESPACE)
        .withSchema(TestData.SCHEMA)
        .withQuery("a", "b")
        .create();

    // Drop the view after the commit has resolved it, but before the update is written.
    PolarisMetaStoreManager spiedManager = Mockito.spy(metaStoreManager);
    Mockito.doAnswer(
            invocation -> {
              Assertions.assertThat(catalog.dropView(TestData.TABLE)).isTrue();
              return invocation.callRealMethod();
            })
        .when(spiedManager)
        .updateEntityPropertiesIfNotChanged(Mockito.any(), Mockito.any(), Mockito.any());
    LocalIcebergCatalog spiedCatalog =
        new LocalIcebergCatalog(
            diagServices,
            resolverFactory,
            spiedManager,
            polarisContext,
            new PolarisPassthroughResolutionView(
                resolutionManifestFactory, authenticatedRoot, CATALOG_NAME),
            authenticatedRoot,
            Mockito.mock(),
            storageAccessConfigProvider,
            fileIOFactory,
            polarisEventDispatcher,
            eventMetadataFactory);
    spiedCatalog.initialize(
        CATALOG_NAME,
        ImmutableMap.<String, String>builder()
            .put(CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO")
            .putAll(VIEW_PREFIXES)
            .build());
    View view = spiedCatalog.loadView(TestData.TABLE);

    Assertions.assertThatThrownBy(() -> view.updateProperties().set("key", "value").commit())
        .isInstanceOf(concurrentDropOnCommitException());
  }

  /**
   * The exception a view commit throws when the view is dropped concurrently. Backends report this
   * race differently, but it must map to a 404 rather than a 500.
   */
  protected Class<? extends RuntimeException> concurrentDropOnCommitException() {
    // The relational backend can no longer resolve the dropped view's path.
    return NotFoundException.class;
  }

  @Test
  public void testFailedViewCommitDeletesOrphanMetadataFile() {
    List<String> writtenLocations = new ArrayList<>();
    List<String> deletedLocations = new ArrayList<>();
    FileIOFactory spiedFactory = Mockito.spy(fileIOFactory);
    Mockito.doAnswer(
            inv -> {
              FileIO real = (FileIO) inv.callRealMethod();
              FileIO spy = Mockito.spy(real);
              Mockito.doAnswer(
                      out -> {
                        writtenLocations.add(out.getArgument(0));
                        return out.callRealMethod();
                      })
                  .when(spy)
                  .newOutputFile(Mockito.anyString());
              Mockito.doAnswer(
                      del -> {
                        deletedLocations.add(del.getArgument(0));
                        return del.callRealMethod();
                      })
                  .when(spy)
                  .deleteFile(Mockito.anyString());
              return spy;
            })
        .when(spiedFactory)
        .loadFileIO(Mockito.any(), Mockito.any(), Mockito.any());

    PolarisPassthroughResolutionView passthroughView =
        new PolarisPassthroughResolutionView(
            resolutionManifestFactory, authenticatedRoot, CATALOG_NAME);
    LocalIcebergCatalog spiedCatalog =
        new LocalIcebergCatalog(
            diagServices,
            resolverFactory,
            metaStoreManager,
            polarisContext,
            passthroughView,
            authenticatedRoot,
            Mockito.mock(),
            storageAccessConfigProvider,
            spiedFactory,
            polarisEventDispatcher,
            eventMetadataFactory);
    spiedCatalog.initialize(
        CATALOG_NAME,
        ImmutableMap.<String, String>builder()
            .put(CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO")
            .putAll(VIEW_PREFIXES)
            .build());

    spiedCatalog.createNamespace(TestData.NAMESPACE);
    spiedCatalog
        .buildView(TestData.TABLE)
        .withDefaultNamespace(TestData.NAMESPACE)
        .withSchema(TestData.SCHEMA)
        .withQuery("a", "b")
        .create();

    ViewOperations staleOps = ((BaseView) spiedCatalog.loadView(TestData.TABLE)).operations();
    ViewMetadata staleBase = staleOps.current();

    spiedCatalog.loadView(TestData.TABLE).updateProperties().set("concurrent", "true").commit();

    Set<String> legitimateWrites = new HashSet<>(writtenLocations);

    ViewMetadata attempted =
        ViewMetadata.buildFrom(staleBase).setProperties(Map.of("orphan-check", "v1")).build();

    Assertions.assertThatThrownBy(() -> staleOps.commit(staleBase, attempted))
        .isInstanceOf(CommitFailedException.class);

    List<String> orphanCandidates =
        writtenLocations.stream().filter(loc -> !legitimateWrites.contains(loc)).toList();
    Assertions.assertThat(orphanCandidates).isNotEmpty();
    Assertions.assertThat(deletedLocations).containsAll(orphanCandidates);
  }

  @Test
  public void testViewCommitRetriesConcurrentModificationAtFinalTransaction() {
    PolarisMetaStoreManager spyMetaStore = Mockito.spy(metaStoreManager);
    PolarisPassthroughResolutionView passthroughView =
        new PolarisPassthroughResolutionView(
            resolutionManifestFactory, authenticatedRoot, CATALOG_NAME);
    LocalIcebergCatalog spiedCatalog =
        new LocalIcebergCatalog(
            diagServices,
            resolverFactory,
            spyMetaStore,
            polarisContext,
            passthroughView,
            authenticatedRoot,
            Mockito.mock(),
            storageAccessConfigProvider,
            fileIOFactory,
            polarisEventDispatcher,
            eventMetadataFactory);
    spiedCatalog.initialize(
        CATALOG_NAME,
        ImmutableMap.<String, String>builder()
            .put(CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO")
            .putAll(VIEW_PREFIXES)
            .build());

    spiedCatalog.createNamespace(TestData.NAMESPACE);
    spiedCatalog
        .buildView(TestData.TABLE)
        .withDefaultNamespace(TestData.NAMESPACE)
        .withSchema(TestData.SCHEMA)
        .withQuery("a", "b")
        .create();
    ViewOperations ops = ((BaseView) spiedCatalog.loadView(TestData.TABLE)).operations();

    // Lose the final compare-and-set once, as when another commit lands after the earlier
    // metadata location check.
    Mockito.doReturn(
            new EntityResult(BaseResult.ReturnStatus.TARGET_ENTITY_CONCURRENTLY_MODIFIED, null))
        .doCallRealMethod()
        .when(spyMetaStore)
        .updateEntityPropertiesIfNotChanged(Mockito.any(), Mockito.any(), Mockito.any());

    UpdateTableRequest request =
        new UpdateTableRequest(
            List.of(), List.of(new MetadataUpdate.SetProperties(Map.of("test-key", "test-value"))));
    new CatalogHandlerUtils(5, false).commit(ops, request);

    Assertions.assertThat(spiedCatalog.loadView(TestData.TABLE).properties())
        .containsEntry("test-key", "test-value");
  }
}
