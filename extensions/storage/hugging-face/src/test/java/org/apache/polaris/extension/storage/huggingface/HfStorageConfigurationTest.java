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

import io.smallrye.config.EnvConfigSource;
import io.smallrye.config.PropertiesConfigSource;
import io.smallrye.config.SmallRyeConfigBuilder;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Builds a real {@code SmallRyeConfig} over {@link HfStorageConfiguration}, so the tests cover the
 * key names and the map of named tokens. The values are dummy tokens, not secrets.
 */
class HfStorageConfigurationTest {

  private static final String PREFIX = "polaris.storage.hugging-face.";
  private static final String TOKEN = "hf_test-default";
  private static final String PROD_TOKEN = "hf_test-prod";
  private static final String ENDPOINT = "https://hub.example.test";

  private static HfStorageConfiguration mapProperties(Map<String, String> properties) {
    return new SmallRyeConfigBuilder()
        .withMapping(HfStorageConfiguration.class)
        .withSources(new PropertiesConfigSource(properties, "test-properties"))
        .build()
        .getConfigMapping(HfStorageConfiguration.class);
  }

  private static HfStorageConfiguration mapEnvironment(Map<String, String> environment) {
    return new SmallRyeConfigBuilder()
        .withMapping(HfStorageConfiguration.class)
        .withSources(new EnvConfigSource(environment, 300))
        .build()
        .getConfigMapping(HfStorageConfiguration.class);
  }

  @Test
  void noKeysGiveNoTokenAndNoEndpoint() {
    HfStorageConfiguration mapping = mapProperties(Map.of());

    assertThat(mapping.token()).isEmpty();
    assertThat(mapping.endpoint()).isEmpty();
    assertThat(mapping.storages()).isEmpty();
  }

  @Test
  void defaultTokenIsRead() {
    assertThat(mapProperties(Map.of(PREFIX + "token", TOKEN)).token()).contains(TOKEN);
  }

  @Test
  void endpointIsRead() {
    assertThat(mapProperties(Map.of(PREFIX + "endpoint", ENDPOINT)).endpoint()).contains(ENDPOINT);
  }

  @Test
  void namedTokensAreRead() {
    HfStorageConfiguration mapping =
        mapProperties(
            Map.of(
                PREFIX + "token",
                TOKEN,
                PREFIX + "prod.token",
                PROD_TOKEN,
                PREFIX + "team-a.token",
                "hf_test-team-a",
                PREFIX + "\"quoted.eu\".token",
                "hf_test-quoted"));

    assertThat(mapping.token()).contains(TOKEN);
    assertThat(mapping.storages().get("prod").token()).isEqualTo(PROD_TOKEN);
    assertThat(mapping.storages().get("team-a").token()).isEqualTo("hf_test-team-a");
    // A name that holds a dot must be quoted, and the quotes are part of the map key.
    assertThat(mapping.storages().get("quoted.eu").token()).isEqualTo("hf_test-quoted");
  }

  @Test
  void environmentVariablesUseTheLowerCasedStorageName() {
    HfStorageConfiguration mapping =
        mapEnvironment(
            Map.of(
                "POLARIS_STORAGE_HUGGING_FACE_TOKEN", TOKEN,
                "POLARIS_STORAGE_HUGGING_FACE_PROD_TOKEN", PROD_TOKEN));

    assertThat(mapping.token()).contains(TOKEN);
    assertThat(mapping.storages()).containsOnlyKeys("prod");
    assertThat(mapping.storages().get("prod").token()).isEqualTo(PROD_TOKEN);
  }
}
