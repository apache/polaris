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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.sun.net.httpserver.Headers;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Stream;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.polaris.core.connection.ImplicitAuthenticationParametersDpo;
import org.apache.polaris.core.connection.iceberg.IcebergRestConnectionConfigInfoDpo;
import org.apache.polaris.core.credentials.PolarisCredentialManager;
import org.apache.polaris.core.credentials.connection.ConnectionCredentials;
import org.apache.polaris.service.distcache.HttpTestServer;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class IcebergRESTFederatedCatalogFactoryTest {

  static Stream<Arguments> headerProperties() {
    return Stream.of(
        Arguments.of(
            Map.of("header.x-goog-user-project", "test-project"),
            Map.of(),
            "x-goog-user-project",
            "test-project"),
        Arguments.of(
            Map.of("header.x-arbitrary-connection-header", "conn-val"),
            Map.of(),
            "x-arbitrary-connection-header",
            "conn-val"),
        Arguments.of(
            Map.of("header.x-override", "conn-override"),
            Map.of("header.x-override", "cat-val"),
            "x-override",
            "conn-override"),
        Arguments.of(
            Map.of("header.X-Override", "conn-override"),
            Map.of("header.x-override", "cat-val"),
            "x-override",
            "conn-override"),
        Arguments.of(
            Map.of("header.x-override", "conn-override"),
            Map.of("header.X-Override", "cat-val"),
            "x-override",
            "conn-override"),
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
        assertThat(requestHeadersByPath.get("/v1/config").get(headerName))
            .containsExactly(headerValue);
        assertThat(requestHeadersByPath.get("/v1/namespaces").get(headerName))
            .containsExactly(headerValue);
      }
    }
  }
}
