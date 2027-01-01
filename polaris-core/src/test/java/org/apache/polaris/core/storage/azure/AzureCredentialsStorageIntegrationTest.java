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

package org.apache.polaris.core.storage.azure;

import static org.apache.polaris.core.config.FeatureConfiguration.AZURE_PER_PRINCIPAL_CREDENTIAL_CACHING_ENABLED;
import static org.apache.polaris.core.config.FeatureConfiguration.AZURE_RETRY_COUNT;
import static org.apache.polaris.core.config.FeatureConfiguration.AZURE_RETRY_DELAY_MILLIS;
import static org.apache.polaris.core.config.FeatureConfiguration.AZURE_RETRY_JITTER_FACTOR;
import static org.apache.polaris.core.config.FeatureConfiguration.AZURE_TIMEOUT_MILLIS;
import static org.apache.polaris.core.config.FeatureConfiguration.STORAGE_CREDENTIAL_DURATION_SECONDS;
import static org.apache.polaris.core.storage.azure.AzureCredentialsStorageIntegration.toAccessConfig;

import com.azure.core.credential.AccessToken;
import com.azure.core.credential.TokenCredential;
import com.azure.core.credential.TokenRequestContext;
import com.azure.core.exception.ClientAuthenticationException;
import com.azure.identity.DefaultAzureCredential;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobContainerClientBuilder;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.BlobServiceClientBuilder;
import com.azure.storage.blob.models.UserDelegationKey;
import com.azure.storage.blob.sas.BlobSasPermission;
import com.azure.storage.blob.sas.BlobServiceSasSignatureValues;
import com.azure.storage.file.datalake.DataLakeDirectoryClient;
import com.azure.storage.file.datalake.DataLakeFileSystemClient;
import com.azure.storage.file.datalake.DataLakeFileSystemClientBuilder;
import com.azure.storage.file.datalake.DataLakePathClientBuilder;
import com.azure.storage.file.datalake.DataLakeServiceClient;
import com.azure.storage.file.datalake.DataLakeServiceClientBuilder;
import com.azure.storage.file.datalake.sas.DataLakeServiceSasSignatureValues;
import com.azure.storage.file.datalake.sas.PathSasPermission;
import com.google.common.collect.MoreCollectors;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.config.RealmConfigImpl;
import org.apache.polaris.core.storage.CredentialVendingContext;
import org.apache.polaris.core.storage.LocationGrant;
import org.apache.polaris.core.storage.PolarisStorageActions;
import org.apache.polaris.core.storage.StorageAccessConfig;
import org.apache.polaris.core.storage.StorageAccessProperty;
import org.apache.polaris.core.storage.cache.StorageCredentialCache;
import org.apache.polaris.core.storage.cache.StorageCredentialCacheKey;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Answers;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;
import reactor.core.publisher.Mono;

public class AzureCredentialsStorageIntegrationTest {

  private static final String BLOB_LOCATION =
      "wasbs://container@account.blob.core.windows.net/path";
  private static final String ADLS_LOCATION =
      "abfss://container@account.dfs.core.windows.net/path/table";

  @Test
  public void testAzureCredentialFormatting() {
    Instant expiresAt = Instant.ofEpochMilli(Long.MAX_VALUE);
    AzureLocation adlsLocation =
        new AzureLocation("abfss://container@myaccount." + AzureLocation.ADLS_ENDPOINT + "/path");
    AzureLocation blobLocation =
        new AzureLocation("wasbs://container@myaccount." + AzureLocation.BLOB_ENDPOINT + "/path");

    StorageAccessConfig adlsNoRefreshResult = toAccessConfig("sasToken", adlsLocation, expiresAt);
    Assertions.assertThat(adlsNoRefreshResult.credentials()).hasSize(5);
    Assertions.assertThat(adlsNoRefreshResult.credentials())
        .containsKey("adls.sas-token.myaccount." + AzureLocation.ADLS_ENDPOINT);
    Assertions.assertThat(adlsNoRefreshResult.credentials())
        .containsKey("adls.sas-token-expires-at-ms.myaccount." + AzureLocation.ADLS_ENDPOINT);
    Assertions.assertThat(adlsNoRefreshResult.credentials())
        .containsKey("adls.sas-token.myaccount");
    Assertions.assertThat(adlsNoRefreshResult.credentials())
        .containsKey(StorageAccessProperty.AZURE_SAS_TOKEN_BARE.getPropertyName());
    Assertions.assertThat(adlsNoRefreshResult.credentials())
        .containsEntry(StorageAccessProperty.AZURE_SAS_TOKEN_BARE.getPropertyName(), "sasToken");
    Assertions.assertThat(adlsNoRefreshResult.credentials())
        .containsEntry(StorageAccessProperty.AZURE_ACCOUNT_NAME.getPropertyName(), "myaccount");
    Assertions.assertThat(adlsNoRefreshResult.credentials())
        .doesNotContainKey(
            StorageAccessProperty.AZURE_REFRESH_CREDENTIALS_ENDPOINT.getPropertyName());

    AzureCredentialsStorageIntegration integration =
        new AzureCredentialsStorageIntegration(
            AzureStorageConfigurationInfo.builder()
                .addAllowedLocation("abfs://container@account.example/")
                .tenantId("tenant-id")
                .build(),
            Mockito.mock(RealmConfig.class));
    StorageAccessConfig adlsWithRefreshResult =
        integration.addExtraProperties(adlsNoRefreshResult, Optional.of("endpoint/credentials"));
    Assertions.assertThat(adlsWithRefreshResult.credentials())
        .containsExactlyEntriesOf(adlsNoRefreshResult.credentials());
    Assertions.assertThat(adlsWithRefreshResult.extraProperties())
        .containsEntry(
            StorageAccessProperty.AZURE_REFRESH_CREDENTIALS_ENDPOINT.getPropertyName(),
            "endpoint/credentials");

    // Blob location.
    StorageAccessConfig blobResult = toAccessConfig("sasToken", blobLocation, expiresAt);
    Assertions.assertThat(blobResult.credentials()).hasSize(5);
    Assertions.assertThat(blobResult.credentials()).containsKey("adls.sas-token.myaccount");
    Assertions.assertThat(blobResult.credentials())
        .containsKey("adls.sas-token.myaccount." + AzureLocation.BLOB_ENDPOINT);
    Assertions.assertThat(blobResult.credentials())
        .containsKey("adls.sas-token-expires-at-ms.myaccount.blob.core.windows.net");
    Assertions.assertThat(blobResult.credentials())
        .containsEntry(StorageAccessProperty.AZURE_SAS_TOKEN_BARE.getPropertyName(), "sasToken");
    Assertions.assertThat(blobResult.credentials())
        .containsEntry(StorageAccessProperty.AZURE_ACCOUNT_NAME.getPropertyName(), "myaccount");
  }

  @ParameterizedTest
  @CsvSource({"3600,3900", "604800,604740"})
  void computeUsesAdjustedKeyStartAndMatchingExpiry(
      int configuredDurationSeconds, int expectedKeyDurationSeconds) {
    VendedCredentials vendedCredentials = vendCredentials(configuredDurationSeconds);

    Assertions.assertThat(
            vendedCredentials
                .keyStart()
                .toInstant()
                .until(vendedCredentials.sasExpiry().toInstant(), ChronoUnit.SECONDS))
        .isEqualTo(expectedKeyDurationSeconds);
    Assertions.assertThat(vendedCredentials.keyEnd()).isEqualTo(vendedCredentials.sasExpiry());
    Assertions.assertThat(vendedCredentials.accessConfig().expiresAt())
        .contains(vendedCredentials.sasExpiry().toInstant());
  }

  private static final String NAMED_LOCATION =
      "wasbs://container@account.blob.core.windows.net/path";

  private static TokenCredential credentialWithToken(String token) {
    TokenCredential credential = Mockito.mock(TokenCredential.class);
    Mockito.when(credential.getToken(Mockito.any(TokenRequestContext.class)))
        .thenReturn(Mono.just(new AccessToken(token, OffsetDateTime.now().plusHours(1))));
    return credential;
  }

  private static AzureStorageConfigurationInfo namedConfig(String storageName) {
    return AzureStorageConfigurationInfo.builder()
        .addAllowedLocation(NAMED_LOCATION)
        .tenantId("tenant-id")
        .storageName(storageName)
        .build();
  }

  private static AzureStorageCredentialCacheKey cacheKey(
      String storageName, TokenCredential credential) {
    return AzureStorageCredentialCacheKey.of(
        "realm",
        namedConfig(storageName),
        false,
        Set.of(NAMED_LOCATION),
        Set.of(),
        Optional.empty(),
        credential,
        Mockito.mock(RealmConfig.class));
  }

  @Test
  void twoStorageNamesNeverShareACachedCredential() {
    TokenCredential teamA = credentialWithToken("token-a");
    TokenCredential teamB = credentialWithToken("token-b");
    StorageCredentialCache cache = new StorageCredentialCache(() -> 10_000);
    RealmConfig realmConfig = new RealmConfigImpl((realm, name) -> null, () -> "realm");
    List<LocationGrant> grants =
        List.of(new LocationGrant(Set.of(NAMED_LOCATION), Set.of(PolarisStorageActions.READ)));

    // The SAS names the token of the credential that minted it, so what each name receives shows
    // which credential was used.
    try (MockedConstruction<BlobServiceClientBuilder> ignored =
            Mockito.mockConstruction(
                BlobServiceClientBuilder.class,
                Mockito.withSettings().defaultAnswer(Answers.RETURNS_SELF),
                (builder, context) -> {
                  String[] token = new String[1];
                  Mockito.when(builder.credential(Mockito.any(TokenCredential.class)))
                      .thenAnswer(invocation -> {
                        token[0] =
                            invocation
                                .<TokenCredential>getArgument(0)
                                .getToken(new TokenRequestContext())
                                .block()
                                .getToken();
                        return builder;
                      });
                  BlobServiceClient serviceClient = Mockito.mock(BlobServiceClient.class);
                  UserDelegationKey delegationKey = Mockito.mock(UserDelegationKey.class);
                  Mockito.when(delegationKey.getValue()).thenAnswer(i -> token[0]);
                  Mockito.when(serviceClient.getUserDelegationKey(Mockito.any(), Mockito.any()))
                      .thenReturn(delegationKey);
                  Mockito.when(builder.buildClient()).thenReturn(serviceClient);
                });
        MockedConstruction<BlobContainerClientBuilder> ignoredContainerBuilder =
            Mockito.mockConstruction(
                BlobContainerClientBuilder.class,
                Mockito.withSettings().defaultAnswer(Answers.RETURNS_SELF),
                (builder, context) -> {
                  BlobContainerClient containerClient = Mockito.mock(BlobContainerClient.class);
                  Mockito.when(
                          containerClient.generateUserDelegationSas(
                              Mockito.any(BlobServiceSasSignatureValues.class),
                              Mockito.any(UserDelegationKey.class)))
                      .thenAnswer(i -> "sas-of-" + i.<UserDelegationKey>getArgument(1).getValue());
                  Mockito.when(builder.buildClient()).thenReturn(containerClient);
                })) {
      for (int i = 0; i < 2; i++) {
        Assertions.assertThat(sasOf(teamA, cache, "team-a", realmConfig, grants))
            .isEqualTo("sas-of-token-a");
        Assertions.assertThat(sasOf(teamB, cache, "team-b", realmConfig, grants))
            .isEqualTo("sas-of-token-b");
      }
    }

    // The second round came from the cache: each credential was asked for a token only once.
    Mockito.verify(teamA).getToken(Mockito.any(TokenRequestContext.class));
    Mockito.verify(teamB).getToken(Mockito.any(TokenRequestContext.class));
  }

  private static String sasOf(
      TokenCredential credential,
      StorageCredentialCache cache,
      String storageName,
      RealmConfig realmConfig,
      List<LocationGrant> grants) {
    return new AzureCredentialsStorageIntegration(
            credential, cache, namedConfig(storageName), realmConfig)
        .getStorageAccessConfig(grants, Optional.empty(), CredentialVendingContext.empty())
        .credentials()
        .get(StorageAccessProperty.AZURE_SAS_TOKEN_BARE.getPropertyName());
  }

  @Test
  void cacheKeyIdentityFollowsStorageNameNotCredential() {
    TokenCredential credential = Mockito.mock(TokenCredential.class);

    Assertions.assertThat(cacheKey("team-a", credential))
        .isEqualTo(cacheKey("team-a", Mockito.mock(TokenCredential.class)))
        .isNotEqualTo(cacheKey("team-b", credential))
        .isNotEqualTo(cacheKey(null, credential));
  }

  @ParameterizedTest(name = "list={0}, write={1}")
  @CsvSource({
    // allowList, hasWriteGrant, read, add, write, delete, list
    "false,false,true,false,false,false,false",
    "false,true,true,true,true,true,false",
    "true,false,true,false,false,false,true"
  })
  void grantDecidesBlobSasPermissions(
      boolean allowList,
      boolean hasWriteGrant,
      boolean read,
      boolean add,
      boolean write,
      boolean delete,
      boolean list) {
    BlobSasPermission permissions = vendCredentials(3600, allowList, hasWriteGrant).permissions();

    Assertions.assertThat(permissions.hasReadPermission()).as("read").isEqualTo(read);
    Assertions.assertThat(permissions.hasAddPermission()).as("add").isEqualTo(add);
    Assertions.assertThat(permissions.hasWritePermission()).as("write").isEqualTo(write);
    Assertions.assertThat(permissions.hasDeletePermission()).as("delete").isEqualTo(delete);
    Assertions.assertThat(permissions.hasListPermission()).as("list").isEqualTo(list);
  }

  @ParameterizedTest
  @CsvSource({
    "READ,false,false",
    "LIST,true,false",
    "WRITE,false,true",
    "DELETE,false,true",
    "ALL,true,true"
  })
  void grantActionDecidesListAndWriteFlagsOfTheCacheKey(
      PolarisStorageActions action, boolean expectList, boolean expectWrite) {
    AzureStorageCredentialCacheKey key =
        cacheKeyFor(List.of(new LocationGrant(Set.of(BLOB_LOCATION), Set.of(action))));

    Assertions.assertThat(key.allowedListAction()).isEqualTo(expectList);
    Assertions.assertThat(key.allowedReadLocations()).containsExactly(BLOB_LOCATION);
    Assertions.assertThat(key.allowedWriteLocations())
        .isEqualTo(expectWrite ? Set.of(BLOB_LOCATION) : Set.of());
  }

  @Test
  void onlyLocationsWithAWriteGrantAreWriteLocationsInTheCacheKey() {
    String readOnly = "wasbs://container@account.blob.core.windows.net/read-only";
    String writable = "wasbs://container@account.blob.core.windows.net/writable";

    AzureStorageCredentialCacheKey key =
        cacheKeyFor(
            List.of(
                new LocationGrant(Set.of(readOnly), Set.of(PolarisStorageActions.READ)),
                new LocationGrant(
                    Set.of(writable),
                    Set.of(PolarisStorageActions.READ, PolarisStorageActions.WRITE))));

    Assertions.assertThat(key.allowedListAction()).isFalse();
    Assertions.assertThat(key.allowedReadLocations()).containsExactlyInAnyOrder(readOnly, writable);
    Assertions.assertThat(key.allowedWriteLocations()).containsExactly(writable);
  }

  @Test
  void hierarchicalAdlsWriteGrantScopesSasToThePathWithReadAddWriteDelete() {
    AdlsSas sas = vendAdlsSas(true, false, true);

    Assertions.assertThat(sas.token()).isEqualTo("sas-of-path");
    Assertions.assertThat(sas.pathName()).isEqualTo("path/table");
    PathSasPermission permissions = sas.permissions();
    Assertions.assertThat(permissions.hasReadPermission()).as("read").isTrue();
    Assertions.assertThat(permissions.hasAddPermission()).as("add").isTrue();
    Assertions.assertThat(permissions.hasWritePermission()).as("write").isTrue();
    Assertions.assertThat(permissions.hasDeletePermission()).as("delete").isTrue();
    Assertions.assertThat(permissions.hasListPermission()).as("list").isFalse();
  }

  @Test
  void hierarchicalAdlsReadGrantScopesSasToThePathWithReadOnly() {
    AdlsSas sas = vendAdlsSas(true, false, false);

    Assertions.assertThat(sas.token()).isEqualTo("sas-of-path");
    Assertions.assertThat(sas.pathName()).isEqualTo("path/table");
    PathSasPermission permissions = sas.permissions();
    Assertions.assertThat(permissions.hasReadPermission()).as("read").isTrue();
    Assertions.assertThat(permissions.hasAddPermission()).as("add").isFalse();
    Assertions.assertThat(permissions.hasWritePermission()).as("write").isFalse();
    Assertions.assertThat(permissions.hasDeletePermission()).as("delete").isFalse();
    Assertions.assertThat(permissions.hasListPermission()).as("list").isFalse();
  }

  @Test
  void nonHierarchicalAdlsSasCoversTheWholeFileSystemWithTheSameFlags() {
    AdlsSas sas = vendAdlsSas(false, true, true);

    Assertions.assertThat(sas.token()).isEqualTo("sas-of-file-system");
    Assertions.assertThat(sas.pathName()).isNull();
    PathSasPermission permissions = sas.permissions();
    Assertions.assertThat(permissions.hasReadPermission()).as("read").isTrue();
    Assertions.assertThat(permissions.hasAddPermission()).as("add").isTrue();
    Assertions.assertThat(permissions.hasWritePermission()).as("write").isTrue();
    Assertions.assertThat(permissions.hasDeletePermission()).as("delete").isTrue();
    Assertions.assertThat(permissions.hasListPermission()).as("list").isTrue();
  }

  private static AzureStorageCredentialCacheKey cacheKeyFor(List<LocationGrant> grants) {
    StorageCredentialCache cache = Mockito.mock(StorageCredentialCache.class);
    Mockito.when(cache.getOrLoad(Mockito.any())).thenReturn(StorageAccessConfig.builder().build());

    new AzureCredentialsStorageIntegration(
            Mockito.mock(TokenCredential.class),
            cache,
            namedConfig(null),
            new RealmConfigImpl((realm, name) -> null, () -> "realm"))
        .getStorageAccessConfig(grants, Optional.empty(), CredentialVendingContext.empty());

    ArgumentCaptor<StorageCredentialCacheKey> keyCaptor =
        ArgumentCaptor.forClass(StorageCredentialCacheKey.class);
    Mockito.verify(cache).getOrLoad(keyCaptor.capture());
    return (AzureStorageCredentialCacheKey) keyCaptor.getValue();
  }

  private static AdlsSas vendAdlsSas(boolean hierarchical, boolean allowList, boolean hasWrite) {
    DefaultAzureCredential credential = Mockito.mock(DefaultAzureCredential.class);
    Mockito.when(credential.getToken(Mockito.any(TokenRequestContext.class)))
        .thenReturn(
            Mono.just(
                new AccessToken("access-token", OffsetDateTime.now().plus(Duration.ofHours(1)))));

    AtomicReference<DataLakeServiceSasSignatureValues> sasValues = new AtomicReference<>();
    AtomicReference<String> pathName = new AtomicReference<>();
    com.azure.storage.file.datalake.models.UserDelegationKey delegationKey =
        Mockito.mock(com.azure.storage.file.datalake.models.UserDelegationKey.class);
    DataLakeServiceClient serviceClient = Mockito.mock(DataLakeServiceClient.class);
    Mockito.when(serviceClient.getUserDelegationKey(Mockito.any(), Mockito.any()))
        .thenReturn(delegationKey);
    DataLakeDirectoryClient directoryClient = Mockito.mock(DataLakeDirectoryClient.class);
    Mockito.when(
            directoryClient.generateUserDelegationSas(
                Mockito.any(DataLakeServiceSasSignatureValues.class), Mockito.same(delegationKey)))
        .thenAnswer(i -> {
          sasValues.set(i.getArgument(0));
          return "sas-of-path";
        });
    DataLakeFileSystemClient fileSystemClient = Mockito.mock(DataLakeFileSystemClient.class);
    Mockito.when(
            fileSystemClient.generateUserDelegationSas(
                Mockito.any(DataLakeServiceSasSignatureValues.class), Mockito.same(delegationKey)))
        .thenAnswer(i -> {
          sasValues.set(i.getArgument(0));
          return "sas-of-file-system";
        });

    AzureStorageConfigurationInfo storageConfig =
        AzureStorageConfigurationInfo.builder()
            .addAllowedLocation(ADLS_LOCATION)
            .tenantId("tenant-id")
            .hierarchical(hierarchical)
            .build();
    AzureStorageCredentialCacheKey key =
        AzureStorageCredentialCacheKey.of(
            "realm",
            storageConfig,
            allowList,
            Set.of(ADLS_LOCATION),
            hasWrite ? Set.of(ADLS_LOCATION) : Set.of(),
            Optional.empty(),
            credential,
            realmConfigWithDuration(3600));

    try (MockedConstruction<DataLakeServiceClientBuilder> ignored =
            Mockito.mockConstruction(
                DataLakeServiceClientBuilder.class,
                Mockito.withSettings().defaultAnswer(Answers.RETURNS_SELF),
                (builder, context) ->
                    Mockito.when(builder.buildClient()).thenReturn(serviceClient));
        MockedConstruction<DataLakePathClientBuilder> ignoredPathBuilder =
            Mockito.mockConstruction(
                DataLakePathClientBuilder.class,
                Mockito.withSettings().defaultAnswer(Answers.RETURNS_SELF),
                (builder, context) -> {
                  Mockito.when(builder.pathName(Mockito.anyString()))
                      .thenAnswer(i -> {
                        pathName.set(i.getArgument(0));
                        return builder;
                      });
                  Mockito.when(builder.buildDirectoryClient()).thenReturn(directoryClient);
                });
        MockedConstruction<DataLakeFileSystemClientBuilder> ignoredFileSystemBuilder =
            Mockito.mockConstruction(
                DataLakeFileSystemClientBuilder.class,
                Mockito.withSettings().defaultAnswer(Answers.RETURNS_SELF),
                (builder, context) ->
                    Mockito.when(builder.buildClient()).thenReturn(fileSystemClient))) {
      StorageAccessConfig accessConfig = AzureCredentialsStorageIntegration.compute(key);

      String token =
          accessConfig
              .credentials()
              .get(StorageAccessProperty.AZURE_SAS_TOKEN_BARE.getPropertyName());
      return new AdlsSas(
          token, pathName.get(), PathSasPermission.parse(sasValues.get().getPermissions()));
    }
  }

  @ParameterizedTest
  @CsvSource({
    "wasbs,blob,false,blob-container",
    "wasbs,blob,true,adls-directory",
    "abfss,dfs,false,adls-filesystem",
    "abfss,dfs,true,adls-directory"
  })
  void sasKindFollowsEndpointAndHierarchicalFlag(
      String scheme, String endpoint, boolean hierarchical, String expectedSas) {
    String location = scheme + "://container@account." + endpoint + ".core.windows.net/path";
    TokenCredential credential = credentialWithToken("access-token");
    AzureStorageConfigurationInfo storageConfig =
        AzureStorageConfigurationInfo.builder()
            .addAllowedLocation(location)
            .tenantId("tenant-id")
            .hierarchical(hierarchical)
            .build();
    AzureStorageCredentialCacheKey key =
        AzureStorageCredentialCacheKey.of(
            "realm",
            storageConfig,
            false,
            Set.of(location),
            Set.of(),
            Optional.empty(),
            credential,
            realmConfigWithDuration(3600));

    BlobServiceClient blobServiceClient = Mockito.mock(BlobServiceClient.class);
    Mockito.when(blobServiceClient.getUserDelegationKey(Mockito.any(), Mockito.any()))
        .thenReturn(Mockito.mock(UserDelegationKey.class));
    BlobContainerClient blobContainerClient = Mockito.mock(BlobContainerClient.class);
    Mockito.when(
            blobContainerClient.generateUserDelegationSas(
                Mockito.any(BlobServiceSasSignatureValues.class), Mockito.any()))
        .thenReturn("blob-container");

    DataLakeServiceClient dataLakeServiceClient = Mockito.mock(DataLakeServiceClient.class);
    Mockito.when(dataLakeServiceClient.getUserDelegationKey(Mockito.any(), Mockito.any()))
        .thenReturn(Mockito.mock(com.azure.storage.file.datalake.models.UserDelegationKey.class));
    DataLakeDirectoryClient directoryClient = Mockito.mock(DataLakeDirectoryClient.class);
    Mockito.when(
            directoryClient.generateUserDelegationSas(
                Mockito.any(DataLakeServiceSasSignatureValues.class), Mockito.any()))
        .thenReturn("adls-directory");
    DataLakeFileSystemClient fileSystemClient = Mockito.mock(DataLakeFileSystemClient.class);
    Mockito.when(
            fileSystemClient.generateUserDelegationSas(
                Mockito.any(DataLakeServiceSasSignatureValues.class), Mockito.any()))
        .thenReturn("adls-filesystem");

    List<DataLakePathClientBuilder> pathBuilders = new ArrayList<>();
    try (MockedConstruction<BlobServiceClientBuilder> ignored1 =
            Mockito.mockConstruction(
                BlobServiceClientBuilder.class,
                Mockito.withSettings().defaultAnswer(Answers.RETURNS_SELF),
                (builder, context) ->
                    Mockito.when(builder.buildClient()).thenReturn(blobServiceClient));
        MockedConstruction<BlobContainerClientBuilder> ignored2 =
            Mockito.mockConstruction(
                BlobContainerClientBuilder.class,
                Mockito.withSettings().defaultAnswer(Answers.RETURNS_SELF),
                (builder, context) ->
                    Mockito.when(builder.buildClient()).thenReturn(blobContainerClient));
        MockedConstruction<DataLakeServiceClientBuilder> ignored3 =
            Mockito.mockConstruction(
                DataLakeServiceClientBuilder.class,
                Mockito.withSettings().defaultAnswer(Answers.RETURNS_SELF),
                (builder, context) ->
                    Mockito.when(builder.buildClient()).thenReturn(dataLakeServiceClient));
        MockedConstruction<DataLakePathClientBuilder> ignored4 =
            Mockito.mockConstruction(
                DataLakePathClientBuilder.class,
                Mockito.withSettings().defaultAnswer(Answers.RETURNS_SELF),
                (builder, context) -> {
                  pathBuilders.add(builder);
                  Mockito.when(builder.buildDirectoryClient()).thenReturn(directoryClient);
                });
        MockedConstruction<DataLakeFileSystemClientBuilder> ignored5 =
            Mockito.mockConstruction(
                DataLakeFileSystemClientBuilder.class,
                Mockito.withSettings().defaultAnswer(Answers.RETURNS_SELF),
                (builder, context) ->
                    Mockito.when(builder.buildClient()).thenReturn(fileSystemClient))) {
      StorageAccessConfig accessConfig = AzureCredentialsStorageIntegration.compute(key);

      Assertions.assertThat(
              accessConfig
                  .credentials()
                  .get(StorageAccessProperty.AZURE_SAS_TOKEN_BARE.getPropertyName()))
          .isEqualTo(expectedSas);
      Assertions.assertThat(accessConfig.credentials())
          .containsKey(
              StorageAccessProperty.AZURE_SAS_TOKEN_ACCOUNT_HOST.getPropertyName()
                  + ".account."
                  + endpoint
                  + ".core.windows.net");
      if (expectedSas.equals("adls-directory")) {
        Assertions.assertThat(pathBuilders).hasSize(1);
        Mockito.verify(pathBuilders.get(0)).pathName("path");
      } else {
        Assertions.assertThat(pathBuilders).isEmpty();
      }
    }
  }

  /**
   * Without a correlation ID, tokens for the same storage scope and permissions that are created in
   * the same second have the same signature, so the storage logs could not tell them apart.
   */
  @ParameterizedTest
  @CsvSource({"wasbs,blob,false", "wasbs,blob,true", "abfss,dfs,false", "abfss,dfs,true"})
  void everyMintGetsItsOwnSignatureAndCredentialId(
      String scheme, String endpoint, boolean hierarchical) {
    String location = scheme + "://container@account." + endpoint + ".core.windows.net/path";
    AzureStorageCredentialCacheKey key =
        AzureStorageCredentialCacheKey.of(
            "realm",
            AzureStorageConfigurationInfo.builder()
                .addAllowedLocation(location)
                .tenantId("tenant-id")
                .hierarchical(hierarchical)
                .build(),
            true,
            Set.of(location),
            Set.of(),
            Optional.empty(),
            credentialWithToken("access-token"),
            realmConfigWithDuration(3600));

    // Twenty tokens take much less than twenty seconds, so several have the same timestamps.
    List<StorageAccessConfig> minted =
        withRealSigner(() -> Stream.generate(key::load).limit(20).toList());

    List<String> tokens =
        minted.stream()
            .map(c ->
                c.credentials().get(StorageAccessProperty.AZURE_SAS_TOKEN_BARE.getPropertyName()))
            .toList();
    Assertions.assertThat(tokens.stream().map(t -> sasParameter(t, "se")).distinct().count())
        .as("distinct expirations")
        .isLessThan(tokens.size());
    Assertions.assertThat(tokens).map(t -> sasParameter(t, "sig")).doesNotHaveDuplicates();
    Assertions.assertThat(tokens)
        .map(t -> sasParameter(t, "scid"))
        .doesNotHaveDuplicates()
        .allSatisfy(id -> Assertions.assertThat(UUID.fromString(id)).hasToString(id));
    Assertions.assertThat(minted)
        .map(StorageAccessConfig::credentialId)
        .doesNotHaveDuplicates()
        .allSatisfy(id -> Assertions.assertThat(id).get().asString().matches("[0-9A-F]{64}"));
  }

  @Test
  void credentialIdIsTheHashOfTheDecodedSignature() {
    StorageAccessConfig accessConfig =
        toAccessConfig(
            "sv=2026-10-06&scid=correlation-id&sig=abc%2Bdef%2Fghi%3D&sp=r",
            new AzureLocation(ADLS_LOCATION), Instant.now());

    // printf 'abc+def/ghi=' | sha256sum
    Assertions.assertThat(accessConfig.credentialId())
        .contains("E73836922B260EC506391A79133705EA0BB28ACACBF4D3135232938711DF1FC9");
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "sas-token",
        // without a usable sig
        "scid=correlation-id",
        "scid=correlation-id&sig=",
        "scid=correlation-id&sig=%zz",
        "scid=correlation-id&xsig=abc",
        // without a usable scid
        "sig=abc",
        "scid=&sig=abc",
        "xscid=correlation-id&sig=abc"
      })
  void tokenWithoutUsableSignatureIsVendedWithoutCredentialId(String sasToken) {
    StorageAccessConfig accessConfig =
        toAccessConfig(sasToken, new AzureLocation(ADLS_LOCATION), Instant.now());

    Assertions.assertThat(accessConfig.credentialId()).isEmpty();
    Assertions.assertThat(accessConfig.credentials())
        .containsEntry(StorageAccessProperty.AZURE_SAS_TOKEN_BARE.getPropertyName(), sasToken);
  }

  @Test
  void principalsShareACachedTokenByDefault() {
    PrincipalVending vending = new PrincipalVending(ADLS_LOCATION, true, Map.of());

    StorageAccessConfig alice = vending.vendToClient("alice");

    Assertions.assertThat(vending.vendToClient("bob").credentialId())
        .isEqualTo(alice.credentialId());
    Assertions.assertThat(vending.vendToServer("bob").credentialId())
        .isEqualTo(alice.credentialId());
    vending.assertMinted(1);
  }

  @ParameterizedTest
  @CsvSource({"wasbs,blob,false", "wasbs,blob,true", "abfss,dfs,false", "abfss,dfs,true"})
  void perPrincipalCachingNeverSharesATokenBetweenPrincipals(
      String scheme, String endpoint, boolean hierarchical) {
    PrincipalVending vending =
        new PrincipalVending(
            scheme + "://container@account." + endpoint + ".core.windows.net/path",
            hierarchical,
            Map.of(AZURE_PER_PRINCIPAL_CREDENTIAL_CACHING_ENABLED.key(), true));

    StorageAccessConfig alice = vending.vendToClient("alice");
    StorageAccessConfig bob = vending.vendToClient("bob");

    Assertions.assertThat(alice.credentialId()).isPresent().isNotEqualTo(bob.credentialId());
    Assertions.assertThat(alice.credentials().values())
        .filteredOn(value -> value.contains("sig="))
        .isNotEmpty()
        .doesNotContainAnyElementsOf(bob.credentials().values());
    vending.assertMinted(2);

    // The same principal gets its cached token again, and so does Polaris in its requests.
    Assertions.assertThat(vending.vendToClient("alice").credentials())
        .isEqualTo(alice.credentials());
    Assertions.assertThat(vending.vendToServer("alice").credentials())
        .isEqualTo(alice.credentials());
    Assertions.assertThat(vending.vendToServer("bob").credentials()).isEqualTo(bob.credentials());
    vending.assertMinted(2);
  }

  @Test
  void perPrincipalCachingSharesATokenBetweenRequestsWithoutPrincipal() {
    PrincipalVending vending =
        new PrincipalVending(
            ADLS_LOCATION,
            true,
            Map.of(AZURE_PER_PRINCIPAL_CREDENTIAL_CACHING_ENABLED.key(), true));

    StorageAccessConfig alice = vending.vendToClient("alice");
    StorageAccessConfig withoutPrincipal = vending.vendToServer(null);

    Assertions.assertThat(withoutPrincipal.credentialId())
        .isPresent()
        .isNotEqualTo(alice.credentialId());
    Assertions.assertThat(vending.vendToServer("").credentials())
        .isEqualTo(withoutPrincipal.credentials());
    vending.assertMinted(2);
  }

  /** Vends tokens for one location from one cache. */
  private static class PrincipalVending {
    private final TokenCredential credential = credentialWithToken("access-token");
    private final AzureCredentialsStorageIntegration integration;
    private final String location;

    PrincipalVending(String location, boolean hierarchical, Map<String, Object> config) {
      this.location = location;
      this.integration =
          new AzureCredentialsStorageIntegration(
              credential,
              new StorageCredentialCache(() -> 10_000),
              AzureStorageConfigurationInfo.builder()
                  .addAllowedLocation(location)
                  .tenantId("tenant-id")
                  .hierarchical(hierarchical)
                  .build(),
              new RealmConfigImpl((realm, name) -> config.get(name), () -> "realm"));
    }

    StorageAccessConfig vendToClient(String principalName) {
      return vend(principalName, Optional.of("endpoint/credentials"));
    }

    /** What Polaris does to commit to the table: the same access, but nothing to refresh. */
    StorageAccessConfig vendToServer(String principalName) {
      return vend(principalName, Optional.empty());
    }

    private StorageAccessConfig vend(String principalName, Optional<String> refreshEndpoint) {
      LocationGrant grant =
          new LocationGrant(
              Set.of(location),
              Set.of(
                  PolarisStorageActions.READ,
                  PolarisStorageActions.LIST,
                  PolarisStorageActions.WRITE));
      return withRealSigner(() ->
          integration.getStorageAccessConfig(
              List.of(grant),
              refreshEndpoint,
              CredentialVendingContext.builder()
                  .realm(Optional.of("realm"))
                  .principalName(Optional.ofNullable(principalName))
                  .build()));
    }

    /** Each new token needs one access token. */
    void assertMinted(int count) {
      Mockito.verify(credential, Mockito.times(count))
          .getToken(Mockito.any(TokenRequestContext.class));
    }
  }

  private static String sasParameter(String sasToken, String name) {
    return Stream.of(sasToken.split("&"))
        .filter(parameter -> parameter.startsWith(name + "="))
        .map(parameter -> parameter.substring(name.length() + 1))
        .collect(MoreCollectors.onlyElement());
  }

  /**
   * Runs the action with the signer of the Azure SDK. Only the request for the user delegation key
   * is replaced: it always returns the same key value.
   */
  private static <T> T withRealSigner(Supplier<T> action) {
    String keyValue = Base64.getEncoder().encodeToString(new byte[32]);
    BlobServiceClient blobService = Mockito.mock(BlobServiceClient.class);
    Mockito.when(blobService.getUserDelegationKey(Mockito.any(), Mockito.any()))
        .thenAnswer(i ->
            new UserDelegationKey()
                .setSignedObjectId("object-id")
                .setSignedTenantId("tenant-id")
                .setSignedStart(i.getArgument(0))
                .setSignedExpiry(i.getArgument(1))
                .setSignedService("b")
                .setSignedVersion("2023-11-03")
                .setValue(keyValue));
    DataLakeServiceClient dataLakeService = Mockito.mock(DataLakeServiceClient.class);
    Mockito.when(dataLakeService.getUserDelegationKey(Mockito.any(), Mockito.any()))
        .thenAnswer(i ->
            new com.azure.storage.file.datalake.models.UserDelegationKey()
                .setSignedObjectId("object-id")
                .setSignedTenantId("tenant-id")
                .setSignedStart(i.getArgument(0))
                .setSignedExpiry(i.getArgument(1))
                .setSignedService("b")
                .setSignedVersion("2023-11-03")
                .setValue(keyValue));
    try (MockedConstruction<BlobServiceClientBuilder> ignoredBlob =
            Mockito.mockConstruction(
                BlobServiceClientBuilder.class,
                Mockito.withSettings().defaultAnswer(Answers.RETURNS_SELF),
                (builder, context) -> Mockito.when(builder.buildClient()).thenReturn(blobService));
        MockedConstruction<DataLakeServiceClientBuilder> ignoredDataLake =
            Mockito.mockConstruction(
                DataLakeServiceClientBuilder.class,
                Mockito.withSettings().defaultAnswer(Answers.RETURNS_SELF),
                (builder, context) ->
                    Mockito.when(builder.buildClient()).thenReturn(dataLakeService))) {
      return action.get();
    }
  }

  private static VendedCredentials vendCredentials(int configuredDurationSeconds) {
    return vendCredentials(configuredDurationSeconds, false, false);
  }

  private static VendedCredentials vendCredentials(
      int configuredDurationSeconds, boolean allowList, boolean hasWrite) {
    DefaultAzureCredential credential = Mockito.mock(DefaultAzureCredential.class);
    Mockito.when(credential.getToken(Mockito.any(TokenRequestContext.class)))
        .thenReturn(
            Mono.just(
                new AccessToken("access-token", OffsetDateTime.now().plus(Duration.ofHours(1)))));

    BlobServiceClient blobServiceClient = Mockito.mock(BlobServiceClient.class);
    UserDelegationKey userDelegationKey = Mockito.mock(UserDelegationKey.class);
    Mockito.when(blobServiceClient.getUserDelegationKey(Mockito.any(), Mockito.any()))
        .thenReturn(userDelegationKey);

    BlobContainerClient blobContainerClient = Mockito.mock(BlobContainerClient.class);
    Mockito.when(
            blobContainerClient.generateUserDelegationSas(
                Mockito.any(BlobServiceSasSignatureValues.class), Mockito.same(userDelegationKey)))
        .thenReturn("sas-token");

    RealmConfig realmConfig = realmConfigWithDuration(configuredDurationSeconds);
    AzureStorageConfigurationInfo storageConfig =
        AzureStorageConfigurationInfo.builder()
            .addAllowedLocation(BLOB_LOCATION)
            .tenantId("tenant-id")
            .build();
    AzureStorageCredentialCacheKey key =
        AzureStorageCredentialCacheKey.of(
            "realm",
            storageConfig,
            allowList,
            Set.of(BLOB_LOCATION),
            hasWrite ? Set.of(BLOB_LOCATION) : Set.of(),
            Optional.empty(),
            credential,
            realmConfig);

    try (MockedConstruction<BlobServiceClientBuilder> ignored =
            Mockito.mockConstruction(
                BlobServiceClientBuilder.class,
                Mockito.withSettings().defaultAnswer(Answers.RETURNS_SELF),
                (builder, context) ->
                    Mockito.when(builder.buildClient()).thenReturn(blobServiceClient));
        MockedConstruction<BlobContainerClientBuilder> ignoredContainerBuilder =
            Mockito.mockConstruction(
                BlobContainerClientBuilder.class,
                Mockito.withSettings().defaultAnswer(Answers.RETURNS_SELF),
                (builder, context) ->
                    Mockito.when(builder.buildClient()).thenReturn(blobContainerClient))) {
      StorageAccessConfig accessConfig = AzureCredentialsStorageIntegration.compute(key);

      ArgumentCaptor<OffsetDateTime> keyStartCaptor = ArgumentCaptor.forClass(OffsetDateTime.class);
      ArgumentCaptor<OffsetDateTime> keyEndCaptor = ArgumentCaptor.forClass(OffsetDateTime.class);
      Mockito.verify(blobServiceClient)
          .getUserDelegationKey(keyStartCaptor.capture(), keyEndCaptor.capture());
      ArgumentCaptor<BlobServiceSasSignatureValues> sasValuesCaptor =
          ArgumentCaptor.forClass(BlobServiceSasSignatureValues.class);
      Mockito.verify(blobContainerClient)
          .generateUserDelegationSas(sasValuesCaptor.capture(), Mockito.same(userDelegationKey));
      return new VendedCredentials(
          keyStartCaptor.getValue(),
          keyEndCaptor.getValue(),
          sasValuesCaptor.getValue().getExpiryTime(),
          BlobSasPermission.parse(sasValuesCaptor.getValue().getPermissions()),
          accessConfig);
    }
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "AADSTS7000215: Invalid client secret provided for app 'app-team-a'",
        // Retriable, so it fails once the retries are exhausted.
        "AADSTS50078: 503 Service Unavailable for app 'app-team-a'"
      })
  void tokenFetchFailureKeepsTheEntraMessageOutOfTheError(String entraMessage) {
    // azure-identity reports a failed sign-in like this, without an HTTP response.
    ClientAuthenticationException failure = new ClientAuthenticationException(entraMessage, null);
    TokenCredential credential = Mockito.mock(TokenCredential.class);
    Mockito.when(credential.getToken(Mockito.any(TokenRequestContext.class)))
        .thenReturn(Mono.error(failure));
    AzureStorageCredentialCacheKey key =
        AzureStorageCredentialCacheKey.of(
            "realm",
            namedConfig("team-a"),
            false,
            Set.of(NAMED_LOCATION),
            Set.of(),
            Optional.empty(),
            credential,
            realmConfigWithDuration(3600));

    Assertions.assertThatThrownBy(key::load)
        .hasMessage("Failed to fetch Azure access token")
        .hasMessageNotContaining("tenant-id")
        .hasRootCause(failure);
  }

  @Test
  void emptyTokenResponseFailsWithoutNamingTheTenant() {
    TokenCredential credential = Mockito.mock(TokenCredential.class);
    Mockito.when(credential.getToken(Mockito.any(TokenRequestContext.class)))
        .thenReturn(Mono.empty());
    AzureStorageCredentialCacheKey key =
        AzureStorageCredentialCacheKey.of(
            "realm",
            namedConfig("team-a"),
            false,
            Set.of(NAMED_LOCATION),
            Set.of(),
            Optional.empty(),
            credential,
            realmConfigWithDuration(3600));

    Assertions.assertThatThrownBy(key::load)
        .isExactlyInstanceOf(RuntimeException.class)
        .hasMessage("Failed to fetch Azure access token")
        .hasMessageNotContaining("tenant-id")
        .hasNoCause();
  }

  private static RealmConfig realmConfigWithDuration(int durationSeconds) {
    RealmConfig realmConfig = Mockito.mock(RealmConfig.class);
    Mockito.when(realmConfig.getConfig(AZURE_TIMEOUT_MILLIS)).thenReturn(1_000);
    Mockito.when(realmConfig.getConfig(AZURE_RETRY_COUNT)).thenReturn(0);
    Mockito.when(realmConfig.getConfig(AZURE_RETRY_DELAY_MILLIS)).thenReturn(1);
    Mockito.when(realmConfig.getConfig(AZURE_RETRY_JITTER_FACTOR)).thenReturn(0.0);
    Mockito.when(realmConfig.getConfig(STORAGE_CREDENTIAL_DURATION_SECONDS))
        .thenReturn(durationSeconds);
    return realmConfig;
  }

  private record AdlsSas(String token, String pathName, PathSasPermission permissions) {}

  private record VendedCredentials(
      OffsetDateTime keyStart,
      OffsetDateTime keyEnd,
      OffsetDateTime sasExpiry,
      BlobSasPermission permissions,
      StorageAccessConfig accessConfig) {}
}
