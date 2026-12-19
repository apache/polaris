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

import static org.apache.polaris.core.admin.model.Catalog.TypeEnum.EXTERNAL;
import static org.apache.polaris.service.catalog.iceberg.ObservedRESTClient.Stage.CATALOG_OPERATION;
import static org.apache.polaris.service.catalog.iceberg.ObservedRESTClient.Stage.CONFIG;
import static org.apache.polaris.service.catalog.iceberg.ObservedRESTClient.Stage.OAUTH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import com.sun.net.httpserver.HttpExchange;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import jakarta.ws.rs.client.Entity;
import jakarta.ws.rs.core.Response;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.iceberg.rest.responses.ErrorResponseParser;
import org.apache.polaris.core.admin.model.AuthenticationParameters;
import org.apache.polaris.core.admin.model.AwsStorageConfigInfo;
import org.apache.polaris.core.admin.model.CatalogProperties;
import org.apache.polaris.core.admin.model.ConnectionConfigInfo;
import org.apache.polaris.core.admin.model.CreateCatalogRequest;
import org.apache.polaris.core.admin.model.ExternalCatalog;
import org.apache.polaris.core.admin.model.IcebergRestConnectionConfigInfo;
import org.apache.polaris.core.admin.model.OAuthClientCredentialsParameters;
import org.apache.polaris.core.admin.model.StorageConfigInfo;
import org.apache.polaris.core.entity.PolarisEntityConstants;
import org.apache.polaris.service.catalog.iceberg.ObservedRESTClient.Failure;
import org.apache.polaris.service.catalog.iceberg.ObservedRESTClient.Stage;
import org.apache.polaris.service.distcache.HttpTestServer;
import org.apache.polaris.service.it.env.ClientCredentials;
import org.apache.polaris.service.it.env.PolarisApiEndpoints;
import org.apache.polaris.service.it.env.PolarisClient;
import org.apache.polaris.service.it.ext.PolarisIntegrationTestExtension;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

@QuarkusTest
@TestProfile(FederationDiagnosticsTest.Profile.class)
@ExtendWith(PolarisIntegrationTestExtension.class)
class FederationDiagnosticsTest {
  public static class Profile implements QuarkusTestProfile {
    @Produces
    @Singleton
    FailureRecorder failureRecorder() {
      return new FailureRecorder();
    }

    @Override
    public Map<String, String> getConfigOverrides() {
      return Map.of("polaris.features.\"ENABLE_CATALOG_FEDERATION\"", "true");
    }
  }

  static class FailureRecorder implements ObservedRESTClient.FailureObserver {
    private final List<Failure> failures = new CopyOnWriteArrayList<>();

    @Override
    public void onFailure(Failure failure) {
      failures.add(failure);
    }
  }

  @Inject FailureRecorder failureRecorder;

  private static final String TOKEN =
      "{\"access_token\":\"fixture-token\",\"token_type\":\"Bearer\"}";
  private static final String CATALOG_CONFIG = "{\"defaults\":{},\"overrides\":{}}";
  private static final String NAMESPACES = "{\"namespaces\":[[\"remote\"]]}";
  private static final String INVALID_CLIENT = "{\"error\":\"invalid_client\"}";

  enum Scenario {
    NAMESPACE_RETRIED(CATALOG_OPERATION, 200, NAMESPACES, 200, null),
    CONFIG_EMPTY_BODY(CONFIG, 401, "", 401, "NotAuthorizedException"),
    SUCCESS(CATALOG_OPERATION, 200, NAMESPACES, 200, null),
    TOKEN_UNAUTHORIZED(OAUTH, 401, INVALID_CLIENT, 401, "NotAuthorizedException"),
    TOKEN_BAD_CLIENT(OAUTH, 400, INVALID_CLIENT, 401, "NotAuthorizedException"),
    TOKEN_BAD_SCOPE(OAUTH, 400, "{\"error\":\"invalid_scope\"}", 400, "BadRequestException"),
    TOKEN_TEXT(OAUTH, 401, "plain text", 503, "RESTException"),
    TOKEN_BUSY(OAUTH, 503, "{\"error\":\"temporarily_unavailable\"}", 503, "RESTException"),
    TOKEN_UNREACHABLE(OAUTH, 0, "", 503, "RESTException"),
    CONFIG_UNAUTHORIZED(CONFIG, 401, catalogError(401), 401, "NotAuthorizedException"),
    CONFIG_FORBIDDEN(CONFIG, 403, catalogError(403), 403, "ForbiddenException"),
    CONFIG_UNREACHABLE(CONFIG, 0, "", 503, "RESTException"),
    NAMESPACE_FORBIDDEN(CATALOG_OPERATION, 403, catalogError(403), 403, "ForbiddenException"),
    CONFIG_BODY_DISAGREES(CONFIG, 401, catalogError(403), 403, "ForbiddenException");
    final Stage stage;
    final int wireStatus;
    final String body;
    final int polarisStatus;
    final String exception;

    Scenario(Stage stage, int wireStatus, String body, int polarisStatus, String exception) {
      this.stage = stage;
      this.wireStatus = wireStatus;
      this.body = body;
      this.polarisStatus = polarisStatus;
      this.exception = exception;
    }

    List<Stage> stages() {
      List<Stage> all = List.of(OAUTH, CONFIG, CATALOG_OPERATION);
      return all.subList(0, all.indexOf(stage) + 1);
    }
  }

  private static String catalogError(int code) {
    return "{\"error\":{\"code\":"
        + code
        + ",\"type\":\"FixtureError\",\"message\":\"fixture detail\"}}";
  }

  @ParameterizedTest
  @EnumSource(Scenario.class)
  void listNamespaces(
      Scenario scenario, PolarisApiEndpoints endpoints, ClientCredentials credentials)
      throws Exception {
    failureRecorder.failures.clear();
    List<Stage> visits = new CopyOnWriteArrayList<>();
    String name = "fed" + UUID.randomUUID().toString().replace("-", "");
    try (HttpTestServer idp =
            new HttpTestServer("/issuer/token", ex -> reply(ex, OAUTH, scenario, visits));
        HttpTestServer remote =
            new HttpTestServer(
                "/",
                ex -> {
                  String path = ex.getRequestURI().getPath();
                  switch (path) {
                    case "/v1/config" -> reply(ex, CONFIG, scenario, visits);
                    case "/v1/namespaces" -> reply(ex, CATALOG_OPERATION, scenario, visits);
                    default -> throw new IllegalArgumentException("Unexpected catalog route");
                  }
                });
        Socket reserved = new Socket();
        PolarisClient client = PolarisClient.polarisClient(endpoints)) {
      // Reserve a loopback port without a listener for connection-refused cases.
      reserved.bind(new InetSocketAddress("127.0.0.1", 0));
      URI unavailable = new URI("http://127.0.0.1:" + reserved.getLocalPort() + "/");
      URI catalogUri = scenario == Scenario.CONFIG_UNREACHABLE ? unavailable : remote.getUri();
      URI tokenUri =
          (scenario == Scenario.TOKEN_UNREACHABLE ? unavailable : idp.getUri())
              .resolve("issuer/token");
      var catalog = externalCatalog(name, catalogUri, tokenUri);
      String adminToken = client.obtainToken(credentials);
      var management = client.managementApi(adminToken);
      try (Response created =
          management.request("v1/catalogs").post(Entity.json(new CreateCatalogRequest(catalog)))) {
        assertThat(created.getStatus())
            .as("create catalog: %s", created.readEntity(String.class))
            .isEqualTo(201);
      }
      try {
        assertThat(visits).isEmpty();
        management.makeAdmin(PolarisEntityConstants.getNameOfPrincipalServiceAdminRole(), catalog);
        if (scenario == Scenario.SUCCESS) {
          try (Response denied =
              client.catalogApiPlain().request("v1/{cat}/namespaces", Map.of("cat", name)).get()) {
            assertThat(denied.getStatus()).isEqualTo(401);
            assertThat(visits).isEmpty();
          }
        }
        String requestId = UUID.randomUUID().toString();
        try (Response result =
            client
                .catalogApi(adminToken)
                .request("v1/{cat}/namespaces", Map.of("cat", name))
                .header("X-Request-ID", requestId)
                .get()) {
          String body = result.readEntity(String.class);
          assertThat(result.getStatus())
              .as("namespace response: %s", body)
              .isEqualTo(scenario.polarisStatus);
          assertThat(result.getHeaderString("X-Request-ID")).isEqualTo(requestId);
          if (scenario.exception != null) {
            var error = ErrorResponseParser.fromJson(body);
            assertThat(error.type()).isEqualTo(scenario.exception);
            assertThat(error.code()).isEqualTo(scenario.polarisStatus);
          } else {
            assertThat(body).contains("\"remote\"");
          }
        }
        List<Stage> stages =
            scenario == Scenario.NAMESPACE_RETRIED
                ? List.of(OAUTH, CONFIG, CATALOG_OPERATION, CATALOG_OPERATION)
                : scenario.stages();
        assertThat(visits)
            .containsExactlyElementsOf(
                scenario.wireStatus == 0 ? stages.subList(0, stages.size() - 1) : stages);
        if (scenario.exception == null || scenario.wireStatus == 0) {
          assertThat(failureRecorder.failures).isEmpty();
        } else {
          int parsedCode = scenario == Scenario.CONFIG_BODY_DISAGREES ? 403 : scenario.wireStatus;
          assertThat(failureRecorder.failures)
              .extracting(Failure::stage, Failure::wireStatus, failure -> failure.error().code())
              .containsExactly(
                  tuple(scenario.stage, OptionalInt.of(scenario.wireStatus), parsedCode));
        }
      } finally {
        management.dropCatalog(name);
      }
    }
  }

  private static ExternalCatalog externalCatalog(String name, URI uri, URI tokenUri) {
    String base = "s3://fixture/" + name;
    return ExternalCatalog.builder()
        .setType(EXTERNAL)
        .setName(name)
        .setProperties(new CatalogProperties(base))
        .setStorageConfigInfo(
            AwsStorageConfigInfo.builder(StorageConfigInfo.StorageTypeEnum.S3)
                .setRoleArn("arn:aws:iam::123456789012:role/fixture")
                .setAllowedLocations(List.of(base + "/"))
                .build())
        .setConnectionConfigInfo(
            IcebergRestConnectionConfigInfo.builder()
                .setConnectionType(ConnectionConfigInfo.ConnectionTypeEnum.ICEBERG_REST)
                .setRemoteCatalogName("remote")
                .setUri(uri.toString())
                .setAuthenticationParameters(
                    OAuthClientCredentialsParameters.builder()
                        .setAuthenticationType(
                            AuthenticationParameters.AuthenticationTypeEnum.OAUTH)
                        .setClientId("fixture")
                        .setClientSecret("fixture-secret")
                        .setTokenUri(tokenUri.toString())
                        .build())
                .build())
        .build();
  }

  private static void reply(
      HttpExchange exchange, Stage stage, Scenario scenario, List<Stage> visits)
      throws IOException {
    boolean firstNamespace = !visits.contains(CATALOG_OPERATION);
    visits.add(stage);
    boolean selected = stage == scenario.stage;
    String body = selected ? scenario.body : stage == OAUTH ? TOKEN : CATALOG_CONFIG;
    byte[] content = body.getBytes(StandardCharsets.UTF_8);
    try (exchange) {
      exchange
          .getResponseHeaders()
          .set(
              "Content-Type",
              selected && scenario == Scenario.TOKEN_TEXT ? "text/plain" : "application/json");
      if (stage == OAUTH) {
        assertThat(exchange.getRequestMethod()).isEqualTo("POST");
      } else {
        assertThat(exchange.getRequestMethod()).isEqualTo("GET");
        assertThat(
                "Bearer fixture-token"
                    .equals(exchange.getRequestHeaders().getFirst("Authorization")))
            .isTrue();
      }
      if (scenario == Scenario.NAMESPACE_RETRIED && stage == CATALOG_OPERATION && firstNamespace) {
        exchange.sendResponseHeaders(503, -1);
        return;
      }
      exchange.sendResponseHeaders(
          selected ? scenario.wireStatus : 200, content.length == 0 ? -1 : content.length);
      exchange.getResponseBody().write(content);
    }
  }
}
