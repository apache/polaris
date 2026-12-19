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

import java.util.Map;
import java.util.Optional;
import org.apache.polaris.core.config.FeatureConfiguration;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.config.RealmConfigImpl;
import org.apache.polaris.core.storage.hf.HfStorageConfigurationInfo;
import org.apache.polaris.core.storage.hf.ImmutableHfStorageConfigurationInfo;
import org.junit.jupiter.api.Test;

class HfTokenResolverTest {

  private static final String RESOLVE_BY_NAME_KEY =
      FeatureConfiguration.RESOLVE_CREDENTIALS_BY_STORAGE_NAME.key();

  private static RealmConfig realmConfig(Map<String, Object> values) {
    return new RealmConfigImpl((rc, name) -> values.get(name), () -> "realm");
  }

  private static HfStorageConfigurationInfo config(String storageName) {
    ImmutableHfStorageConfigurationInfo.Builder builder =
        HfStorageConfigurationInfo.builder().addAllowedLocation("hf://buckets/a/b/");
    return storageName == null ? builder.build() : builder.storageName(storageName).build();
  }

  @Test
  void anUnnamedStorageNameSelectsTheDefaultToken() {
    HfTokenResolver resolver =
        new HfTokenResolverImpl(Optional.of("hf_default"), Map.of("prod", "hf_prod"));

    assertThat(resolver.resolve(null)).contains("hf_default");
  }

  @Test
  void aNamedStorageNameSelectsTheNamedToken() {
    HfTokenResolver resolver =
        new HfTokenResolverImpl(Optional.of("hf_default"), Map.of("prod", "hf_prod"));

    assertThat(resolver.resolve("prod")).contains("hf_prod");
    assertThat(resolver.resolve("absent")).isEmpty();
  }

  @Test
  void theRealmFlagDecidesWhichStorageNameIsUsed() {
    HfStorageConfigurationInfo config = config("prod");

    assertThat(HfTokenResolver.effectiveStorageName(realmConfig(Map.of()), config)).isNull();
    assertThat(
            HfTokenResolver.effectiveStorageName(
                realmConfig(Map.of(RESOLVE_BY_NAME_KEY, true)), config))
        .isEqualTo("prod");
  }

  @Test
  void theConfigurationAdapterKeepsNoTokenMaterialInToString() {
    HfTokenResolver resolver =
        new HfTokenResolverImpl(Optional.of("hf_secret-value"), Map.of("prod", "hf_other-secret"));

    assertThat(resolver.toString())
        .contains("defaultToken=present")
        .contains("prod")
        .doesNotContain("hf_secret-value")
        .doesNotContain("hf_other-secret");
  }

  @Test
  void theMissingTokenMessageNamesThePropertyToSet() {
    assertThat(HfTokenResolver.missingTokenMessage(null))
        .contains("polaris.storage.hugging-face.token");
    assertThat(HfTokenResolver.missingTokenMessage("prod"))
        .contains("polaris.storage.hugging-face.prod.token");
  }
}
