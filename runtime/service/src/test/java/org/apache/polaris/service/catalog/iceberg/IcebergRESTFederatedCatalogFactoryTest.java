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
package org.apache.polaris.service.catalog.iceberg;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.sun.net.httpserver.Headers;
import jakarta.enterprise.inject.Instance;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Stream;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.polaris.core.connection.ImplicitAuthenticationParametersDpo;
import org.apache.polaris.core.connection.iceberg.IcebergRestConnectionConfigInfoDpo;
import org.apache.polaris.core.credentials.PolarisCredentialManager;
import org.apache.polaris.core.credentials.connection.ConnectionCredentials;
import org.apache.polaris.service.catalog.iceberg.ObservedRESTClient.Failure;
import org.apache.polaris.service.catalog.iceberg.ObservedRESTClient.FailureMapper;
import org.apache.polaris.service.catalog.iceberg.ObservedRESTClient.FailureObserver;
import org.apache.polaris.service.catalog.iceberg.ObservedRESTClient.Stage;
import org.apache.polaris.service.distcache.HttpTestServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

class IcebergRESTFederatedCatalogFactoryTest {

  @Test
  @ExtendWith(MockitoExtension.class)
  void mapsConfigFailureWithoutObserver(
      @Mock Instance<FailureObserver> observers, @Mock Instance<FailureMapper> mappers)
      throws IOException {
    List<Failure> failures = new ArrayList<>();
    RuntimeException mapped = new IllegalStateException("Mapped config failure");
    when(observers.isUnsatisfied()).thenReturn(true);
    when(mappers.get())
        .thenReturn(failure -> {
          failures.add(failure);
          return mapped;
        });
    var factory = new IcebergRESTFederatedCatalogFactory(observers, mappers);
    try (HttpTestServer server =
        new HttpTestServer(
            "/v1/config",
            exchange -> {
              byte[] body =
                  """
                  {"error":{"code":403,"type":"FixtureError","message":"Denied"}}
                  """
                      .getBytes(StandardCharsets.UTF_8);
              exchange.getResponseHeaders().add("Content-Type", "application/json");
              exchange.sendResponseHeaders(401, body.length);
              try (OutputStream out = exchange.getResponseBody()) {
                out.write(body);
              }
            })) {
      var config =
          new IcebergRestConnectionConfigInfoDpo(
              server.getUri().toString(),
              new ImplicitAuthenticationParametersDpo(),
              null,
              "remote-catalog",
              Map.of());
      var credentials = mock(PolarisCredentialManager.class);
      when(credentials.getConnectionCredentials(config)).thenReturn(ConnectionCredentials.EMPTY);

      assertThatThrownBy(() -> factory.createCatalog(config, credentials, Map.of()))
          .isSameAs(mapped);
      assertThat(failures)
          .singleElement()
          .satisfies(failure -> {
            assertThat(failure.stage()).isEqualTo(Stage.CONFIG);
            assertThat(failure.wireStatus()).isEqualTo(OptionalInt.of(401));
            assertThat(failure.error().code()).isEqualTo(403);
          });
    }
  }

  static Stream<Arguments> headerProperties() {
    return Stream.of(
        Arguments.of(
            Map.of("header.x-goog-user-project", "test-project"),
            Map.of(),
            "x-goog-user-project",
            "test-project"),
        Arguments.of(Map.of(), Map.of("header.x-custom", "test-value"), "x-custom", "test-value"));
  }

  @ParameterizedTest
  @MethodSource("headerProperties")
  void headerPropertiesAreSentOnEveryRemoteRequest(
      Map<String, String> connectionProperties,
      Map<String, String> catalogProperties,
      String headerName,
      String headerValue)
      throws IOException {
    Map<String, Headers> requestHeadersByPath = new ConcurrentHashMap<>();
    try (HttpTestServer server =
        new HttpTestServer(
            "/",
            exchange -> {
              String path = exchange.getRequestURI().getPath();
              requestHeadersByPath.put(path, exchange.getRequestHeaders());
              String json =
                  path.endsWith("/namespaces")
                      ? "{\"namespaces\":[]}"
                      : "{\"defaults\":{},\"overrides\":{}}";
              byte[] body = json.getBytes(StandardCharsets.UTF_8);
              exchange.getResponseHeaders().add("Content-Type", "application/json");
              exchange.sendResponseHeaders(200, body.length);
              try (OutputStream out = exchange.getResponseBody()) {
                out.write(body);
              }
            })) {
      IcebergRestConnectionConfigInfoDpo connectionConfig =
          new IcebergRestConnectionConfigInfoDpo(
              server.getUri().toString(),
              new ImplicitAuthenticationParametersDpo(),
              null,
              "remote-catalog",
              connectionProperties);
      PolarisCredentialManager credentialManager = mock(PolarisCredentialManager.class);
      when(credentialManager.getConnectionCredentials(connectionConfig))
          .thenReturn(ConnectionCredentials.EMPTY);

      try (RESTCatalog catalog =
          (RESTCatalog)
              new IcebergRESTFederatedCatalogFactory()
                  .createCatalog(connectionConfig, credentialManager, catalogProperties)) {
        catalog.listNamespaces();

        // The config request carries the headers regardless (RESTSessionCatalog#fetchConfig passes
        // them explicitly); the requests after initialization depend on the HTTP client being built
        // with them.
        assertThat(requestHeadersByPath).containsKeys("/v1/config", "/v1/namespaces");
        assertThat(requestHeadersByPath.get("/v1/config").getFirst(headerName))
            .isEqualTo(headerValue);
        assertThat(requestHeadersByPath.get("/v1/namespaces").getFirst(headerName))
            .isEqualTo(headerValue);
      }
    }
  }
}
