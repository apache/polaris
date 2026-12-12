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
package org.apache.polaris.service.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import io.smallrye.config.PropertiesConfigSource;
import io.smallrye.config.SmallRyeConfigBuilder;
import java.util.Map;
import org.apache.polaris.core.config.ProductionReadinessCheck;
import org.apache.polaris.core.config.RealmConfigurationSource;
import org.apache.polaris.service.context.RealmContextConfiguration;
import org.apache.polaris.service.storage.StorageConfiguration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ProductionReadinessChecksGcpCredentialsTest {

  private final ProductionReadinessChecks checks =
      new ProductionReadinessChecks(
          mock(RealmConfigurationSource.class), mock(RealmContextConfiguration.class));

  @ParameterizedTest
  @ValueSource(strings = {"credentials-file", "credentials"})
  void aGcpAccessTokenIgnoredByUnnamedCredentialsIsReported(String property) {
    ProductionReadinessCheck result =
        checks.checkGcpCredentials(
            configFrom(
                Map.of(
                    "polaris.storage.gcp.token",
                    "gcp-token",
                    "polaris.storage.gcp." + property,
                    "/secrets/unnamed.json")));

    assertThat(result.getErrors())
        .singleElement()
        .satisfies(error -> {
          assertThat(error.severe()).isFalse();
          assertThat(error.offendingProperty()).isEqualTo("polaris.storage.gcp.token");
          assertThat(error.message())
              .doesNotContain("gcp-token")
              .doesNotContain("/secrets/unnamed.json");
        });
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "polaris.storage.gcp.token",
        "polaris.storage.gcp.credentials-file",
        "polaris.storage.gcp.team-a.credentials-file"
      })
  void oneGcpCredentialsSourceIsReady(String property) {
    assertThat(checks.checkGcpCredentials(configFrom(Map.of(property, "value"))).ready()).isTrue();
  }

  @Test
  void noGcpCredentialsIsReady() {
    assertThat(checks.checkGcpCredentials(configFrom(Map.of())).ready()).isTrue();
  }

  private static StorageConfiguration configFrom(Map<String, String> properties) {
    return new SmallRyeConfigBuilder()
        .withMapping(StorageConfiguration.class)
        .withSources(new PropertiesConfigSource(properties, "test", 100))
        .build()
        .getConfigMapping(StorageConfiguration.class);
  }
}
