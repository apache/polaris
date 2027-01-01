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
package org.apache.polaris.service.storage;

import com.google.api.client.http.javanet.NetHttpTransport;
import com.google.auth.http.HttpTransportFactory;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.ServiceOptions;
import io.quarkus.arc.ClientProxy;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import java.time.Clock;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.entity.PolarisEntity;
import org.apache.polaris.core.storage.CredentialVendingContext;
import org.apache.polaris.core.storage.LocationGrant;
import org.apache.polaris.core.storage.PolarisStorageConfigurationInfo;
import org.apache.polaris.core.storage.PolarisStorageConfigurationInfo.StorageType;
import org.apache.polaris.core.storage.PolarisStorageIntegration;
import org.apache.polaris.core.storage.PolarisStorageIntegrationFactory;
import org.apache.polaris.core.storage.PolarisStorageIntegrationProvider;
import org.apache.polaris.core.storage.StorageAccessConfig;
import org.apache.polaris.core.storage.aws.AwsStorageConfigurationInfo;
import org.apache.polaris.core.storage.azure.AzureCredentialsStorageIntegration;
import org.apache.polaris.core.storage.azure.AzureStorageConfigurationInfo;
import org.apache.polaris.core.storage.cache.StorageCredentialCache;
import org.apache.polaris.core.storage.gcp.GcpCredentialsStorageIntegration;
import org.apache.polaris.core.storage.gcp.GcpStorageConfigurationInfo;
import org.apache.polaris.service.catalog.validation.IcebergPropertiesValidation;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Provider that returns a {@link PolarisStorageIntegration} for a resolved entity path. A fresh
 * integration is constructed per call; the per-config state inside each integration is a thin
 * wrapper over shared, application-scoped resources (the credential vending mechanism registry, GCP
 * credentials supplier, Google HTTP transport factory, request-scope realm config).
 *
 * <p>Storage types whose credential vending lives in an extension module — currently {@link
 * StorageType#HF} — are served by the {@link PolarisStorageIntegrationFactory} bean the extension
 * installs, resolved once during injection.
 */
@ApplicationScoped
public class PolarisStorageIntegrationProviderImpl implements PolarisStorageIntegrationProvider {

  private static final Logger LOGGER =
      LoggerFactory.getLogger(PolarisStorageIntegrationProviderImpl.class);

  private final S3CredentialVendingMechanisms mechanisms;
  private final Function<GcpStorageConfigurationInfo, GcpCredentialsStorageIntegration> gcpFactory;
  private final Function<AzureStorageConfigurationInfo, AzureCredentialsStorageIntegration>
      azureFactory;
  private final RealmConfig realmConfig;

  /**
   * The factories extension modules install, by storage type. Constructor injection cannot carry
   * them: the constructors this class exposes for tests and fixtures take no {@link Instance}, and
   * adding one to the injected constructor would make every direct construction pass an empty
   * instance. Method injection fills the field, so a test can register a factory too.
   */
  private Map<StorageType, PolarisStorageIntegrationFactory> extensionFactories = Map.of();

  @SuppressWarnings("CdiInjectionPointsInspection")
  @Inject
  public PolarisStorageIntegrationProviderImpl(
      StorageConfiguration storageConfiguration,
      S3CredentialVendingMechanisms mechanisms,
      RealmConfig realmConfig,
      Clock clock,
      StorageCredentialCache cache,
      AzureCredentialsFactory azureCredentials) {
    this.realmConfig = realmConfig;
    this.mechanisms = mechanisms;
    Supplier<GoogleCredentials> gcpCredsProvider =
        storageConfiguration.gcpCredentialsSupplier(clock);
    HttpTransportFactory gcpTransportFactory =
        ServiceOptions.getFromServiceLoader(HttpTransportFactory.class, NetHttpTransport::new);
    this.gcpFactory =
        storageConfig ->
            new GcpCredentialsStorageIntegration(
                gcpCredsProvider.get(), gcpTransportFactory, cache, storageConfig, realmConfig);
    this.azureFactory =
        storageConfig ->
            new AzureCredentialsStorageIntegration(
                azureCredentials.credential(storageConfig), cache, storageConfig, realmConfig);
  }

  /**
   * Method injection: resolves the factories that extension modules contribute, once, before the
   * first request.
   */
  @Inject
  void registerExtensionFactories(
      @Any Instance<PolarisStorageIntegrationFactory> installedFactories) {
    this.extensionFactories = index(installedFactories);
  }

  public PolarisStorageIntegrationProviderImpl(
      S3CredentialVendingMechanisms mechanisms,
      Supplier<GoogleCredentials> gcpCredsProvider,
      StorageCredentialCache cache,
      RealmConfig realmConfig) {
    this(mechanisms, gcpCredsProvider, cache, realmConfig, List.of());
  }

  /**
   * For tests and fixtures that assemble the server by hand: the integrations an extension module
   * would contribute.
   */
  public PolarisStorageIntegrationProviderImpl(
      S3CredentialVendingMechanisms mechanisms,
      Supplier<GoogleCredentials> gcpCredsProvider,
      StorageCredentialCache cache,
      RealmConfig realmConfig,
      List<PolarisStorageIntegrationFactory> extensionFactories) {
    this.realmConfig = realmConfig;
    this.mechanisms = mechanisms;
    this.extensionFactories = index(extensionFactories);
    HttpTransportFactory gcpTransportFactory =
        ServiceOptions.getFromServiceLoader(HttpTransportFactory.class, NetHttpTransport::new);
    this.gcpFactory =
        storageConfig ->
            new GcpCredentialsStorageIntegration(
                gcpCredsProvider.get(), gcpTransportFactory, cache, storageConfig, realmConfig);
    this.azureFactory =
        storageConfig -> new AzureCredentialsStorageIntegration(cache, storageConfig, realmConfig);
  }

  @Override
  public @Nullable PolarisStorageIntegration getStorageIntegration(
      @NonNull List<PolarisEntity> resolvedEntityPath) {
    return PolarisStorageConfigurationInfo.findStorageConfigFromHierarchy(resolvedEntityPath)
        .map(this::createIntegration)
        .orElse(null);
  }

  private PolarisStorageIntegration createIntegration(
      PolarisStorageConfigurationInfo storageConfig) {
    return switch (storageConfig.getStorageType()) {
      case S3 -> {
        AwsStorageConfigurationInfo awsConfig = (AwsStorageConfigurationInfo) storageConfig;
        // The only check at vending time: the realm allowlist on the explicit value, then the
        // registry. Catalog create and update ran the same two checks before the config was stored.
        IcebergPropertiesValidation.validateS3CredentialVendingMechanismAllowed(
            realmConfig, awsConfig.getCredentialVendingMechanism());
        yield mechanisms
            .require(awsConfig.resolvedCredentialVendingMechanism())
            .integrationFor(awsConfig);
      }
      case GCS -> gcpFactory.apply((GcpStorageConfigurationInfo) storageConfig);
      case AZURE -> azureFactory.apply((AzureStorageConfigurationInfo) storageConfig);
      case HF -> extensionFactory(StorageType.HF).integrationFor(storageConfig);
      case FILE -> FILE_INTEGRATION;
    };
  }

  /**
   * The factory an extension module installed for a storage type. A missing factory is a
   * server-side misconfiguration: the catalog passed the realm allowlist when it was created, so
   * the deployment changed afterwards, for example by dropping the extension. The message names the
   * storage type and never a server property, because it reaches the client.
   */
  private PolarisStorageIntegrationFactory extensionFactory(StorageType storageType) {
    PolarisStorageIntegrationFactory factory = extensionFactories.get(storageType);
    if (factory == null) {
      LOGGER.warn(
          "No storage integration factory is installed for storage type {}; a catalog of this type"
              + " cannot vend credentials",
          storageType);
      throw new IllegalStateException(
          "No storage integration is available for storage type " + storageType);
    }
    return factory;
  }

  /**
   * Index the installed factories by storage type, creating each bean now so that a failure to
   * build one aborts startup instead of the first request. A normal-scoped bean hands out a client
   * proxy, which repopulates the request-scoped realm config on each call.
   */
  private static Map<StorageType, PolarisStorageIntegrationFactory> index(
      Iterable<PolarisStorageIntegrationFactory> factories) {
    Map<StorageType, PolarisStorageIntegrationFactory> byType = new EnumMap<>(StorageType.class);
    for (PolarisStorageIntegrationFactory factory : factories) {
      PolarisStorageIntegrationFactory unwrapped = ClientProxy.unwrap(factory);
      PolarisStorageIntegrationFactory previous =
          byType.putIfAbsent(unwrapped.getStorageType(), factory);
      if (previous != null) {
        throw new IllegalStateException(
            "Two storage integration factories handle storage type " + unwrapped.getStorageType());
      }
    }
    return Collections.unmodifiableMap(byType);
  }

  /**
   * Singleton integration for FILE storage. FILE backends do not support credential vending, so
   * there's no per-config state and no caching to worry about.
   */
  private static final PolarisStorageIntegration FILE_INTEGRATION =
      new PolarisStorageIntegration() {
        @Override
        public StorageAccessConfig getStorageAccessConfig(
            @NonNull List<LocationGrant> grants,
            @NonNull Optional<String> refreshEndpoint,
            @NonNull CredentialVendingContext context) {
          return StorageAccessConfig.builder().supportsCredentialVending(false).build();
        }
      };
}
