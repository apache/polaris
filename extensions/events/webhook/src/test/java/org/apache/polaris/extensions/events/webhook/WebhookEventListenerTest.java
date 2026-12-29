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
package org.apache.polaris.extensions.events.webhook;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.micrometer.core.instrument.MeterRegistry;
import io.quarkus.restclient.config.RestClientsConfig;
import java.net.URI;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

/**
 * Listener checks that do not need HTTP. Live POSTs go through the production REST client in {@link
 * WebhookEventListenerQuarkusTest} and {@code WebhookEventListenerIT}.
 */
class WebhookEventListenerTest {

  @Test
  void failsFastWhenEndpointNotConfigured() {
    WebhookEventListener listener = listenerWithUrl(Optional.empty(), true);
    assertThatThrownBy(listener::start)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining(WebhookEventListener.REST_CLIENT_URL);
  }

  @Test
  void failsFastWhenHttpsRequiredButHttpConfigured() {
    WebhookEventListener listener = listenerWithUrl(Optional.of("http://example.com/hook"), true);
    assertThatThrownBy(listener::start)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("https");
  }

  @Test
  void isTransientClassification() {
    assertThat(WebhookEventListener.isTransient(500, null)).isTrue();
    assertThat(WebhookEventListener.isTransient(429, null)).isTrue();
    assertThat(WebhookEventListener.isTransient(408, null)).isTrue();
    assertThat(WebhookEventListener.isTransient(425, null)).isTrue();
    assertThat(WebhookEventListener.isTransient(400, null)).isFalse();
    assertThat(WebhookEventListener.isTransient(401, null)).isFalse();
    assertThat(WebhookEventListener.isTransient(404, null)).isFalse();
    assertThat(WebhookEventListener.isTransient(null, new RuntimeException("io"))).isTrue();
  }

  @Test
  void validateEndpointHttps() {
    assertThatThrownBy(() ->
            WebhookEventListener.validateEndpoint(URI.create("http://example.com/hook"), true))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("https");
    WebhookEventListener.validateEndpoint(URI.create("https://example.com/hook"), true);
    WebhookEventListener.validateEndpoint(URI.create("http://localhost/hook"), false);
  }

  @Test
  void reservedHeaderDetection() {
    assertThat(WebhookEventListener.isReservedHeader("Polaris-Signature-256")).isTrue();
    assertThat(WebhookEventListener.isReservedHeader("Polaris-Event")).isTrue();
    assertThat(WebhookEventListener.isReservedHeader("content-type")).isTrue();
    assertThat(WebhookEventListener.isReservedHeader("Authorization")).isFalse();
  }

  private static WebhookEventListener listenerWithUrl(Optional<String> url, boolean requireHttps) {
    WebhookEventListenerConfiguration config = mock(WebhookEventListenerConfiguration.class);
    when(config.secret()).thenReturn(Optional.empty());
    when(config.requireHttps()).thenReturn(requireHttps);

    RestClientsConfig restClients = mock(RestClientsConfig.class);
    RestClientsConfig.RestClientConfig clientConfig =
        mock(RestClientsConfig.RestClientConfig.class);
    when(restClients.clients()).thenReturn(Map.of(WebhookHttpClient.class.getName(), clientConfig));
    when(clientConfig.overrideUri()).thenReturn(Optional.empty());
    when(clientConfig.uri()).thenReturn(Optional.empty());
    when(clientConfig.url()).thenReturn(url);

    return new WebhookEventListener(config, mock(MeterRegistry.class), null, restClients);
  }
}
