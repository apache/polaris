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
package org.apache.polaris.extension.auth.opa;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.time.Duration;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Unit tests for OpaHttpClientFactory. */
public class OpaHttpClientFactoryTest {

  @TempDir Path tempDir;

  @Test
  void testCreateHttpClientWithHttpUrl() throws Exception {
    OpaAuthorizationConfig.HttpConfig httpConfig =
        ImmutableHttpConfig.builder().timeout(Duration.ofSeconds(5)).verifySsl(true).build();

    try (CloseableHttpClient client = OpaHttpClientFactory.createHttpClient(httpConfig)) {
      assertThat(client).isNotNull();
    }
  }

  @Test
  void testCreateHttpClientWithHttpsUrl() throws Exception {
    OpaAuthorizationConfig.HttpConfig httpConfig =
        ImmutableHttpConfig.builder().timeout(Duration.ofSeconds(5)).verifySsl(false).build();

    try (CloseableHttpClient client = OpaHttpClientFactory.createHttpClient(httpConfig)) {
      assertThat(client).isNotNull();
    }
  }

  @Test
  void testCreateHttpClientFailsForMissingTrustStore() {
    OpaAuthorizationConfig.HttpConfig httpConfig =
        ImmutableHttpConfig.builder()
            .timeout(Duration.ofSeconds(5))
            .verifySsl(true)
            .trustStorePath(tempDir.resolve("missing-truststore.jks"))
            .build();

    assertThatThrownBy(() -> OpaHttpClientFactory.createHttpClient(httpConfig))
        .isInstanceOf(RuntimeException.class)
        .hasMessageContaining("Failed to create HTTP client for OPA communication");
  }

  @Test
  void testDefaultTimeoutBoundsConnectLeaseAndResponse() {
    OpaAuthorizationConfig.HttpConfig httpConfig =
        ImmutableHttpConfig.builder().timeout(Duration.ofSeconds(2)).verifySsl(true).build();

    RequestConfig requestConfig = OpaHttpClientFactory.buildRequestConfig(httpConfig);
    ConnectionConfig connectionConfig = OpaHttpClientFactory.buildConnectionConfig(httpConfig);

    assertThat(requestConfig.getConnectionRequestTimeout().toMilliseconds()).isEqualTo(2000L);
    assertThat(requestConfig.getResponseTimeout().toMilliseconds()).isEqualTo(2000L);
    assertThat(connectionConfig.getConnectTimeout().toMilliseconds()).isEqualTo(2000L);
  }

  @Test
  void testPerPhaseTimeoutsOverrideTheDefault() {
    OpaAuthorizationConfig.HttpConfig httpConfig =
        ImmutableHttpConfig.builder()
            .timeout(Duration.ofSeconds(2))
            .connectTimeout(Duration.ofMillis(500))
            .connectionRequestTimeout(Duration.ofSeconds(1))
            .responseTimeout(Duration.ofSeconds(5))
            .verifySsl(true)
            .build();

    RequestConfig requestConfig = OpaHttpClientFactory.buildRequestConfig(httpConfig);
    ConnectionConfig connectionConfig = OpaHttpClientFactory.buildConnectionConfig(httpConfig);

    assertThat(connectionConfig.getConnectTimeout().toMilliseconds()).isEqualTo(500L);
    assertThat(requestConfig.getConnectionRequestTimeout().toMilliseconds()).isEqualTo(1000L);
    assertThat(requestConfig.getResponseTimeout().toMilliseconds()).isEqualTo(5000L);
  }

  @Test
  void testUnsetPerPhaseTimeoutFallsBackToDefault() {
    OpaAuthorizationConfig.HttpConfig httpConfig =
        ImmutableHttpConfig.builder()
            .timeout(Duration.ofSeconds(2))
            .responseTimeout(Duration.ofSeconds(5))
            .verifySsl(true)
            .build();

    RequestConfig requestConfig = OpaHttpClientFactory.buildRequestConfig(httpConfig);
    ConnectionConfig connectionConfig = OpaHttpClientFactory.buildConnectionConfig(httpConfig);

    // response has its own value; connect and lease fall back to the default timeout
    assertThat(requestConfig.getResponseTimeout().toMilliseconds()).isEqualTo(5000L);
    assertThat(requestConfig.getConnectionRequestTimeout().toMilliseconds()).isEqualTo(2000L);
    assertThat(connectionConfig.getConnectTimeout().toMilliseconds()).isEqualTo(2000L);
  }
}
