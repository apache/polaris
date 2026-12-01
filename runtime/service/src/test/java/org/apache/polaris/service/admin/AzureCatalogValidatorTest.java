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
package org.apache.polaris.service.admin;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.List;
import org.apache.polaris.core.admin.model.AwsStorageConfigInfo;
import org.apache.polaris.core.admin.model.AzureStorageConfigInfo;
import org.apache.polaris.core.admin.model.Catalog;
import org.apache.polaris.core.admin.model.CatalogProperties;
import org.apache.polaris.core.admin.model.PolarisCatalog;
import org.apache.polaris.core.admin.model.StorageConfigInfo;
import org.apache.polaris.core.config.FeatureConfiguration;
import org.apache.polaris.core.config.RealmConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class AzureCatalogValidatorTest {

  private static final String ADLS_LOCATION = "abfss://container@account.dfs.core.windows.net/path";
  private static final String BLOB_LOCATION =
      "wasbs://container@account.blob.core.windows.net/path";

  @Test
  void constructionDoesNotReadRealmConfiguration() {
    RealmConfig contextualConfig = mock(RealmConfig.class);

    new CatalogConfigValidators(List.of(new AzureCatalogValidator(contextualConfig)));

    verifyNoInteractions(contextualConfig);
  }

  @Test
  void readsRealmConfigurationOnEveryValidation() {
    RealmConfig contextualConfig = mock(RealmConfig.class);
    when(contextualConfig.getConfig(FeatureConfiguration.ENFORCE_AZURE_HIERARCHICAL_DFS_ENDPOINT))
        .thenReturn(false, true);
    CatalogConfigValidators validators =
        new CatalogConfigValidators(List.of(new AzureCatalogValidator(contextualConfig)));
    Catalog catalog = azureCatalog(true, BLOB_LOCATION);

    assertThatCode(() -> validators.validate(catalog)).doesNotThrowAnyException();
    assertThatThrownBy(() -> validators.validate(catalog))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "wasbs://container@account.blob.core.windows.net/path",
        "wasb://container@account.blob.core.windows.net/path",
        "abfss://container@account.blob.core.windows.net/path",
        "abfs://container@account.blob.core.windows.net/path",
        "wasbs://container@account.BLOB.core.windows.net/path"
      })
  void hierarchicalCatalogWithBlobEndpointLocationIsRejected(String location) {
    AzureCatalogValidator validator = validatorWithFlag(true);

    assertThatThrownBy(() -> validator.validate(azureCatalog(true, location)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(location)
        .hasMessageContaining(FeatureConfiguration.ENFORCE_AZURE_HIERARCHICAL_DFS_ENDPOINT.key());
  }

  @Test
  void oneBlobEndpointLocationAmongAdlsLocationsIsRejected() {
    AzureCatalogValidator validator = validatorWithFlag(true);

    assertThatThrownBy(() -> validator.validate(azureCatalog(true, ADLS_LOCATION, BLOB_LOCATION)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(BLOB_LOCATION);
  }

  @Test
  void hierarchicalCatalogWithAdlsEndpointLocationsPasses() {
    RealmConfig realmConfig = mock(RealmConfig.class);
    AzureCatalogValidator validator = new AzureCatalogValidator(realmConfig);

    assertThatCode(() -> validator.validate(azureCatalog(true, ADLS_LOCATION)))
        .doesNotThrowAnyException();
    verifyNoInteractions(realmConfig);
  }

  @ParameterizedTest
  @CsvSource(
      value = {"false", "null"},
      nullValues = "null")
  void nonHierarchicalCatalogWithBlobEndpointLocationPasses(Boolean hierarchical) {
    RealmConfig realmConfig = mock(RealmConfig.class);
    AzureCatalogValidator validator = new AzureCatalogValidator(realmConfig);

    assertThatCode(() -> validator.validate(azureCatalog(hierarchical, BLOB_LOCATION)))
        .doesNotThrowAnyException();
    verifyNoInteractions(realmConfig);
  }

  @Test
  void hierarchicalCatalogWithBlobEndpointLocationPassesWhenFlagIsDisabled() {
    AzureCatalogValidator validator = validatorWithFlag(false);

    assertThatCode(() -> validator.validate(azureCatalog(true, BLOB_LOCATION)))
        .doesNotThrowAnyException();
  }

  @Test
  void skipsCatalogsWithoutAzureStorageConfig() {
    RealmConfig realmConfig = mock(RealmConfig.class);
    AzureCatalogValidator validator = new AzureCatalogValidator(realmConfig);
    Catalog s3Catalog =
        PolarisCatalog.builder()
            .setType(Catalog.TypeEnum.INTERNAL)
            .setName("s3-catalog")
            .setProperties(CatalogProperties.builder("s3://bucket/path").build())
            .setStorageConfigInfo(
                AwsStorageConfigInfo.builder()
                    .setStorageType(StorageConfigInfo.StorageTypeEnum.S3)
                    .setRoleArn("arn:aws:iam::123456789012:role/my-role")
                    .setAllowedLocations(List.of("s3://bucket/path"))
                    .build())
            .build();

    assertThatCode(() -> validator.validate(s3Catalog)).doesNotThrowAnyException();
    assertThatCode(() -> validator.validate(mock(Catalog.class))).doesNotThrowAnyException();
    verifyNoInteractions(realmConfig);
  }

  @Test
  void ignoresLocationsThatAreNotAzureLocations() {
    RealmConfig realmConfig = mock(RealmConfig.class);
    AzureCatalogValidator validator = new AzureCatalogValidator(realmConfig);

    assertThatCode(() ->
            validator.validate(
                azureCatalog(true, "s3://bucket/path", "not a location", ADLS_LOCATION)))
        .doesNotThrowAnyException();
    verifyNoInteractions(realmConfig);
  }

  @ParameterizedTest
  @ValueSource(strings = {"empty", "null"})
  void defaultBaseLocationOnBlobEndpointIsRejectedWhenAllowedLocationsAreOmitted(String omitted) {
    AzureCatalogValidator validator = validatorWithFlag(true);
    List<String> allowedLocations = omitted.equals("empty") ? List.of() : null;

    assertThatThrownBy(() ->
            validator.validate(
                azureCatalogWithDefaultBaseLocation(BLOB_LOCATION, allowedLocations)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(BLOB_LOCATION);
  }

  @Test
  void defaultBaseLocationOnAdlsEndpointPassesWhenAllowedLocationsAreOmitted() {
    RealmConfig realmConfig = mock(RealmConfig.class);
    AzureCatalogValidator validator = new AzureCatalogValidator(realmConfig);

    assertThatCode(
            () -> validator.validate(azureCatalogWithDefaultBaseLocation(ADLS_LOCATION, null)))
        .doesNotThrowAnyException();
    verifyNoInteractions(realmConfig);
  }

  private static AzureCatalogValidator validatorWithFlag(boolean enforced) {
    RealmConfig realmConfig = mock(RealmConfig.class);
    when(realmConfig.getConfig(FeatureConfiguration.ENFORCE_AZURE_HIERARCHICAL_DFS_ENDPOINT))
        .thenReturn(enforced);
    return new AzureCatalogValidator(realmConfig);
  }

  private static Catalog azureCatalogWithDefaultBaseLocation(
      String defaultBaseLocation, List<String> allowedLocations) {
    return PolarisCatalog.builder()
        .setType(Catalog.TypeEnum.INTERNAL)
        .setName("azure-catalog")
        .setProperties(CatalogProperties.builder(defaultBaseLocation).build())
        .setStorageConfigInfo(
            AzureStorageConfigInfo.builder()
                .setStorageType(StorageConfigInfo.StorageTypeEnum.AZURE)
                .setTenantId("tenant-id")
                .setHierarchical(true)
                .setAllowedLocations(allowedLocations)
                .build())
        .build();
  }

  private static Catalog azureCatalog(Boolean hierarchical, String... allowedLocations) {
    return PolarisCatalog.builder()
        .setType(Catalog.TypeEnum.INTERNAL)
        .setName("azure-catalog")
        .setProperties(CatalogProperties.builder(allowedLocations[0]).build())
        .setStorageConfigInfo(
            AzureStorageConfigInfo.builder()
                .setStorageType(StorageConfigInfo.StorageTypeEnum.AZURE)
                .setTenantId("tenant-id")
                .setHierarchical(hierarchical)
                .setAllowedLocations(List.of(allowedLocations))
                .build())
        .build();
  }
}
