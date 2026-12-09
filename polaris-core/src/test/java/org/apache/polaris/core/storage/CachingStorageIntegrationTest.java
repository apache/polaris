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
package org.apache.polaris.core.storage;

import static org.apache.polaris.core.config.RealmConfigurationSource.EMPTY_CONFIG;
import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.config.RealmConfigImpl;
import org.apache.polaris.core.context.RealmContext;
import org.apache.polaris.core.storage.aws.AwsStorageConfigurationInfo;
import org.apache.polaris.core.storage.azure.AzureStorageConfigurationInfo;
import org.apache.polaris.core.storage.cache.StorageCredentialCache;
import org.apache.polaris.core.storage.cache.StorageCredentialCacheConfig;
import org.apache.polaris.core.storage.cache.StorageCredentialCacheKey;
import org.apache.polaris.core.storage.gcp.GcpStorageConfigurationInfo;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class CachingStorageIntegrationTest {

  private static final RealmContext REALM_CONTEXT = () -> "testRealm";
  private static final RealmConfig REALM_CONFIG = new RealmConfigImpl(EMPTY_CONFIG, REALM_CONTEXT);
  private static final Instant EXPIRES_AT = Instant.ofEpochMilli(Long.MAX_VALUE);
  private static final List<LocationGrant> READ_GRANTS =
      List.of(new LocationGrant(Set.of("s3://bucket"), Set.of(PolarisStorageActions.READ)));
  private static final List<LocationGrant> NO_ACTION_GRANTS =
      List.of(new LocationGrant(Set.of("s3://bucket"), Set.of()));

  @ParameterizedTest
  @MethodSource("storageConfigurationsAndRefreshEndpointProperties")
  void cachesCredentialsIndependentlyOfRefreshEndpoint(
      PolarisStorageConfigurationInfo storageConfig,
      StorageAccessProperty refreshEndpointProperty) {
    StorageCredentialCacheConfig cacheConfig = () -> 10_000;
    AtomicInteger loadCount = new AtomicInteger();
    TestCachingStorageIntegration integration =
        new TestCachingStorageIntegration(
            new StorageCredentialCache(cacheConfig),
            storageConfig,
            refreshEndpointProperty,
            loadCount);

    StorageAccessConfig serverConfig =
        integration.getStorageAccessConfig(
            READ_GRANTS, Optional.empty(), CredentialVendingContext.empty());
    StorageAccessConfig firstClientConfig =
        integration.getStorageAccessConfig(
            READ_GRANTS, Optional.of("/v1/first/credentials"), CredentialVendingContext.empty());
    StorageAccessConfig secondClientConfig =
        integration.getStorageAccessConfig(
            READ_GRANTS, Optional.of("/v1/second/credentials"), CredentialVendingContext.empty());

    assertThat(loadCount).hasValue(1);
    assertThat(serverConfig.get(refreshEndpointProperty)).isNull();
    assertThat(firstClientConfig.get(refreshEndpointProperty)).isEqualTo("/v1/first/credentials");
    assertThat(secondClientConfig.get(refreshEndpointProperty)).isEqualTo("/v1/second/credentials");
    assertThat(firstClientConfig.credentials()).containsEntry("key", "value");
    assertThat(firstClientConfig.extraProperties()).containsEntry("extra", "value");
    assertThat(firstClientConfig.internalProperties()).containsEntry("internal", "value");
    assertThat(firstClientConfig.expiresAt()).contains(EXPIRES_AT);
    assertThat(firstClientConfig.supportsCredentialVending()).isFalse();
  }

  /**
   * The refresh endpoint is only meaningful when credentials were vended. When the backend returns
   * no credentials (for example because vending is disabled for the storage configuration), the
   * endpoint must not be advertised to the client even if the caller offered one.
   */
  @ParameterizedTest
  @MethodSource("storageConfigurationsAndRefreshEndpointProperties")
  void omitsRefreshEndpointWhenNoCredentialsWereVended(
      PolarisStorageConfigurationInfo storageConfig,
      StorageAccessProperty refreshEndpointProperty) {
    StorageCredentialCacheConfig cacheConfig = () -> 10_000;
    AtomicInteger loadCount = new AtomicInteger();
    TestCachingStorageIntegration integration =
        new TestCachingStorageIntegration(
            new StorageCredentialCache(cacheConfig),
            storageConfig,
            refreshEndpointProperty,
            loadCount,
            false);

    StorageAccessConfig firstClientConfig =
        integration.getStorageAccessConfig(
            READ_GRANTS, Optional.of("/v1/first/credentials"), CredentialVendingContext.empty());
    StorageAccessConfig secondClientConfig =
        integration.getStorageAccessConfig(
            READ_GRANTS, Optional.of("/v1/second/credentials"), CredentialVendingContext.empty());

    assertThat(loadCount).hasValue(1);
    for (StorageAccessConfig clientConfig : List.of(firstClientConfig, secondClientConfig)) {
      assertThat(clientConfig.credentials()).isEmpty();
      assertThat(clientConfig.get(refreshEndpointProperty)).isNull();
      assertThat(clientConfig.extraProperties()).containsEntry("extra", "value");
    }
  }

  @ParameterizedTest
  @MethodSource("storageConfigurationsAndRefreshEndpointProperties")
  void doesNotLoadCredentialsWhenNoActionsWereRequested(
      PolarisStorageConfigurationInfo storageConfig,
      StorageAccessProperty refreshEndpointProperty) {
    AtomicInteger loadCount = new AtomicInteger();
    TestCachingStorageIntegration integration =
        new TestCachingStorageIntegration(
            new StorageCredentialCache(() -> 10_000),
            storageConfig,
            refreshEndpointProperty,
            loadCount);

    StorageAccessConfig clientConfig =
        integration.getStorageAccessConfig(
            NO_ACTION_GRANTS, Optional.of("/v1/credentials"), CredentialVendingContext.empty());

    assertThat(loadCount).hasValue(0);
    assertThat(clientConfig.credentials()).isEmpty();
    assertThat(clientConfig.get(refreshEndpointProperty)).isNull();
    assertThat(clientConfig.extraProperties()).containsEntry("extra", "value");
  }

  private static Stream<Arguments> storageConfigurationsAndRefreshEndpointProperties() {
    return Stream.of(
        Arguments.of(
            AwsStorageConfigurationInfo.builder().addAllowedLocation("s3://bucket").build(),
            StorageAccessProperty.AWS_REFRESH_CREDENTIALS_ENDPOINT),
        Arguments.of(
            GcpStorageConfigurationInfo.builder().addAllowedLocation("gs://bucket").build(),
            StorageAccessProperty.GCS_REFRESH_CREDENTIALS_ENDPOINT),
        Arguments.of(
            AzureStorageConfigurationInfo.builder()
                .addAllowedLocation("abfs://container@account.example/")
                .tenantId("tenant-id")
                .build(),
            StorageAccessProperty.AZURE_REFRESH_CREDENTIALS_ENDPOINT));
  }

  private static final class TestCachingStorageIntegration
      extends CachingStorageIntegration<PolarisStorageConfigurationInfo> {

    private final AtomicInteger loadCount;
    private final StorageAccessProperty refreshEndpointProperty;
    private final boolean vendCredentials;

    private TestCachingStorageIntegration(
        StorageCredentialCache cache,
        PolarisStorageConfigurationInfo storageConfig,
        StorageAccessProperty refreshEndpointProperty,
        AtomicInteger loadCount) {
      this(cache, storageConfig, refreshEndpointProperty, loadCount, true);
    }

    private TestCachingStorageIntegration(
        StorageCredentialCache cache,
        PolarisStorageConfigurationInfo storageConfig,
        StorageAccessProperty refreshEndpointProperty,
        AtomicInteger loadCount,
        boolean vendCredentials) {
      super(cache, REALM_CONFIG, storageConfig);
      this.refreshEndpointProperty = refreshEndpointProperty;
      this.loadCount = loadCount;
      this.vendCredentials = vendCredentials;
    }

    @Override
    protected StorageCredentialCacheKey buildCacheKey(
        @NonNull List<LocationGrant> grants, @NonNull CredentialVendingContext context) {
      return new TestStorageCredentialCacheKey(REALM_CONFIG, loadCount, vendCredentials);
    }

    @Override
    protected StorageAccessConfig addExtraProperties(
        @NonNull StorageAccessConfig accessConfig, @NonNull Optional<String> refreshEndpoint) {
      StorageAccessConfig configWithExtraProperties =
          StorageAccessConfig.builder()
              .from(accessConfig)
              .putExtraProperty("extra", "value")
              .build();
      return refreshEndpoint
          .map(endpoint ->
              withExtraProperty(configWithExtraProperties, refreshEndpointProperty, endpoint))
          .orElse(configWithExtraProperties);
    }
  }

  private record TestStorageCredentialCacheKey(
      RealmConfig realmConfig, AtomicInteger loadCount, boolean vendCredentials)
      implements StorageCredentialCacheKey {

    @Override
    public StorageAccessConfig load() {
      loadCount.incrementAndGet();
      StorageAccessConfig.Builder builder = StorageAccessConfig.builder();
      if (vendCredentials) {
        builder.putCredential("key", "value");
      }
      return builder
          .putInternalProperty("internal", "value")
          .expiresAt(EXPIRES_AT)
          .supportsCredentialVending(false)
          .build();
    }
  }
}
