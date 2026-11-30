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
package org.apache.polaris.extension.storage.huggingface;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.iceberg.CatalogProperties;
import org.apache.polaris.core.config.FeatureConfiguration;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.config.RealmConfigImpl;
import org.apache.polaris.core.storage.CredentialVendingContext;
import org.apache.polaris.core.storage.LocationGrant;
import org.apache.polaris.core.storage.PolarisStorageActions;
import org.apache.polaris.core.storage.StorageAccessConfig;
import org.apache.polaris.core.storage.StorageAccessProperty;
import org.apache.polaris.core.storage.hf.HfStorageConfigurationInfo;
import org.junit.jupiter.api.Test;

/**
 * Vending for a Hugging Face catalog: which token is returned, and what else the config carries.
 */
class HfCredentialsStorageIntegrationTest {

  private static final String TOKEN = "hf_default";
  private static final String NAMED_TOKEN = "hf_named";
  private static final String REFRESH_ENDPOINT =
      "http://localhost:8181/api/catalog/v1/oauth/tokens";
  private static final String RESOLVE_BY_NAME_KEY =
      FeatureConfiguration.RESOLVE_CREDENTIALS_BY_STORAGE_NAME.key();

  private static final HfStorageConfigurationInfo CONFIG =
      HfStorageConfigurationInfo.builder()
          .addAllowedLocation("hf://buckets/my-org/my-bucket/")
          .build();
  private static final HfStorageConfigurationInfo NAMED_CONFIG =
      HfStorageConfigurationInfo.builder()
          .addAllowedLocation("hf://buckets/my-org/my-bucket/")
          .storageName("prod")
          .build();

  private static final List<LocationGrant> GRANTS =
      List.of(
          new LocationGrant(
              Set.of("hf://buckets/my-org/my-bucket/db/table"), Set.of(PolarisStorageActions.ALL)));

  private static final CredentialVendingContext CONTEXT =
      CredentialVendingContext.builder()
          .realm(Optional.of("realm"))
          .catalogName(Optional.of("catalog"))
          .build();

  private static RealmConfig realmConfig(Map<String, Object> values) {
    return new RealmConfigImpl((rc, name) -> values.get(name), () -> "realm");
  }

  private static HfTokenResolver tokens() {
    return new HfTokenResolverImpl(Optional.of(TOKEN), Map.of("prod", NAMED_TOKEN));
  }

  private static StorageAccessConfig vend(
      HfStorageConfigurationInfo config, Optional<String> endpoint, RealmConfig realmConfig) {
    return new HfCredentialsStorageIntegration(tokens(), endpoint, realmConfig, config)
        .getStorageAccessConfig(GRANTS, Optional.of(REFRESH_ENDPOINT), CONTEXT);
  }

  @Test
  void vendsTheDefaultTokenAndTheFileIo() {
    StorageAccessConfig accessConfig = vend(CONFIG, Optional.empty(), realmConfig(Map.of()));

    assertThat(accessConfig.credentials())
        .containsExactly(Map.entry(StorageAccessProperty.HF_TOKEN.getPropertyName(), TOKEN));
    assertThat(accessConfig.supportsCredentialVending()).isTrue();
    // The client needs a FileIO that understands hf:// locations.
    assertThat(accessConfig.extraProperties())
        .containsEntry(
            CatalogProperties.FILE_IO_IMPL, HfStorageConfigurationInfo.FILE_IO_IMPL_CLASS_NAME);
  }

  @Test
  void theVendedCredentialNeverExpires() {
    StorageAccessConfig accessConfig = vend(CONFIG, Optional.empty(), realmConfig(Map.of()));

    // A Hugging Face token cannot be scoped or shortened, so Polaris has no expiry to report and
    // no refresh endpoint to advertise.
    assertThat(accessConfig.expiresAt()).isEmpty();
    // The refresh endpoint the caller offered is dropped: there is nothing for a client to refresh.
    assertThat(accessConfig.extraProperties()).doesNotContainValue(REFRESH_ENDPOINT);
  }

  @Test
  void theEndpointIsVendedOnlyWhenConfigured() {
    assertThat(vend(CONFIG, Optional.empty(), realmConfig(Map.of())).extraProperties())
        .doesNotContainKey(StorageAccessProperty.HF_ENDPOINT.getPropertyName());

    assertThat(
            vend(CONFIG, Optional.of("https://hub.example.test"), realmConfig(Map.of()))
                .extraProperties())
        .containsEntry(
            StorageAccessProperty.HF_ENDPOINT.getPropertyName(), "https://hub.example.test");
  }

  @Test
  void aBlankEndpointCountsAsAbsent() {
    assertThat(vend(CONFIG, Optional.of(" "), realmConfig(Map.of())).extraProperties())
        .doesNotContainKey(StorageAccessProperty.HF_ENDPOINT.getPropertyName());
  }

  @Test
  void theStorageNameSelectsATokenOnlyWhenTheRealmAllowsIt() {
    // Use a fresh resolver per call: a named catalog uses the named token only when the realm sets
    // RESOLVE_CREDENTIALS_BY_STORAGE_NAME.
    assertThat(
            vend(NAMED_CONFIG, Optional.empty(), realmConfig(Map.of()))
                .credentials()
                .get(StorageAccessProperty.HF_TOKEN.getPropertyName()))
        .isEqualTo(TOKEN);
    assertThat(
            vend(NAMED_CONFIG, Optional.empty(), realmConfig(Map.of(RESOLVE_BY_NAME_KEY, true)))
                .credentials()
                .get(StorageAccessProperty.HF_TOKEN.getPropertyName()))
        .isEqualTo(NAMED_TOKEN);
  }

  @Test
  void anUnknownStorageNameFailsAsAServerMisconfiguration() {
    HfStorageConfigurationInfo unknown =
        HfStorageConfigurationInfo.builder()
            .addAllowedLocation("hf://buckets/my-org/my-bucket/")
            .storageName("absent")
            .build();

    // The message reaches the client, so it names no server property.
    assertThatThrownBy(
            () -> vend(unknown, Optional.empty(), realmConfig(Map.of(RESOLVE_BY_NAME_KEY, true))))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("absent")
        .hasMessageNotContaining("polaris.storage");
  }

  @Test
  void aMissingDefaultTokenFailsAsAServerMisconfiguration() {
    HfCredentialsStorageIntegration integration =
        new HfCredentialsStorageIntegration(
            new HfTokenResolverImpl(Optional.empty(), Map.of()),
            Optional.empty(),
            realmConfig(Map.of()),
            CONFIG);

    assertThatThrownBy(() -> integration.getStorageAccessConfig(GRANTS, Optional.empty(), CONTEXT))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("No Hugging Face access token");
  }
}
