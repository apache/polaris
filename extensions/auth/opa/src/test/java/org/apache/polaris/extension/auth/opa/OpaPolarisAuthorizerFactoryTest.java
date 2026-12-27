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
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.polaris.core.auth.AuthorizationRequest;
import org.apache.polaris.core.auth.AuthorizationState;
import org.apache.polaris.core.auth.PolarisAuthorizableOperation;
import org.apache.polaris.core.auth.PolarisAuthorizer;
import org.apache.polaris.core.auth.PolarisPrincipal;
import org.apache.polaris.core.auth.TargetlessAuthorizationIntent;
import org.apache.polaris.core.collection.AttributeMap;
import org.apache.polaris.core.collection.AttributeMap.AttributeKey;
import org.apache.polaris.core.collection.ImmutableAttributeMap;
import org.apache.polaris.core.context.RealmContext;
import org.apache.polaris.core.persistence.resolver.PolarisResolutionManifest;
import org.apache.polaris.extension.auth.opa.token.FileBearerTokenProvider;
import org.apache.polaris.nosql.async.java.JavaPoolAsyncExec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class OpaPolarisAuthorizerFactoryTest {

  @TempDir Path tempDir;

  @Test
  public void testFactoryWithStaticTokenConfiguration() {
    OpaAuthorizationConfig opaConfig =
        defaultConfig(
            tenantConfig(
                URI.create("http://localhost:8181/v1/data/polaris/authz/allow"),
                ImmutableAuthenticationConfig.builder()
                    .type(OpaAuthorizationConfig.AuthenticationType.BEARER)
                    .bearer(
                        ImmutableBearerTokenConfig.builder()
                            .staticToken(
                                ImmutableStaticTokenConfig.builder()
                                    .value("static-token-value")
                                    .build())
                            .build())
                    .build(),
                defaultHttp()));

    try (JavaPoolAsyncExec asyncExec = new JavaPoolAsyncExec()) {
      RealmContext realmContext = () -> "test-realm";
      OpaPolarisAuthorizerFactory factory =
          new OpaPolarisAuthorizerFactory(
              opaConfig, Clock.systemUTC(), asyncExec, () -> null, realmContext);

      OpaPolarisAuthorizer authorizer = (OpaPolarisAuthorizer) factory.create(null);

      assertThat(authorizer).isNotNull();
    }
  }

  @Test
  public void testFactoryWithFileBasedTokenConfiguration() throws IOException {
    Path tokenFile = tempDir.resolve("bearer-token.txt");
    String tokenValue = "file-based-token-value";
    Files.writeString(tokenFile, tokenValue);

    OpaAuthorizationConfig opaConfig =
        defaultConfig(
            tenantConfig(
                URI.create("http://localhost:8181/v1/data/polaris/authz/allow"),
                ImmutableAuthenticationConfig.builder()
                    .type(OpaAuthorizationConfig.AuthenticationType.BEARER)
                    .bearer(
                        ImmutableBearerTokenConfig.builder()
                            .fileBased(
                                ImmutableFileBasedConfig.builder()
                                    .path(tokenFile)
                                    .refreshInterval(Duration.ofMinutes(5))
                                    .jwtExpirationRefresh(true)
                                    .jwtExpirationBuffer(Duration.ofMinutes(1))
                                    .build())
                            .build())
                    .build(),
                defaultHttp()));

    try (JavaPoolAsyncExec asyncExec = new JavaPoolAsyncExec()) {
      RealmContext realmContext = () -> "test-realm";
      OpaPolarisAuthorizerFactory factory =
          new OpaPolarisAuthorizerFactory(
              opaConfig, Clock.systemUTC(), asyncExec, () -> null, realmContext);

      OpaPolarisAuthorizer authorizer = (OpaPolarisAuthorizer) factory.create(null);

      assertThat(authorizer).isNotNull();

      try (FileBearerTokenProvider provider =
          new FileBearerTokenProvider(
              tokenFile,
              Duration.ofMinutes(5),
              true,
              Duration.ofMinutes(1),
              Duration.ofSeconds(10),
              Duration.ofSeconds(1),
              asyncExec,
              Clock.systemUTC()::instant)) {

        String actualToken = provider.getToken();
        assertThat(actualToken).isEqualTo(tokenValue);
      }
    }
  }

  @Test
  public void testFactoryWithNoTokenConfiguration() {
    OpaAuthorizationConfig opaConfig =
        defaultConfig(
            tenantConfig(
                URI.create("http://localhost:8181/v1/data/polaris/authz/allow"),
                ImmutableAuthenticationConfig.builder()
                    .type(OpaAuthorizationConfig.AuthenticationType.NONE)
                    .build(),
                defaultHttp()));

    try (JavaPoolAsyncExec asyncExec = new JavaPoolAsyncExec()) {
      RealmContext realmContext = () -> "test-realm";
      OpaPolarisAuthorizerFactory factory =
          new OpaPolarisAuthorizerFactory(
              opaConfig, Clock.systemUTC(), asyncExec, () -> null, realmContext);

      OpaPolarisAuthorizer authorizer = (OpaPolarisAuthorizer) factory.create(null);

      assertThat(authorizer).isNotNull();
    }
  }

  @Test
  public void testFactoryPassesRealmToAuthorizerContext() throws Exception {
    final String[] capturedRequestBody = new String[1];

    HttpServer server = createServerWithRequestCapture(capturedRequestBody);
    try {
      OpaAuthorizationConfig opaConfig =
          defaultConfig(
              tenantConfig(
                  URI.create(
                      "http://localhost:"
                          + server.getAddress().getPort()
                          + "/v1/data/polaris/allow"),
                  ImmutableAuthenticationConfig.builder()
                      .type(OpaAuthorizationConfig.AuthenticationType.NONE)
                      .build(),
                  defaultHttp()));

      try (JavaPoolAsyncExec asyncExec = new JavaPoolAsyncExec()) {
        RealmContext realmContext = () -> "factory-realm";
        OpaPolarisAuthorizerFactory factory =
            new OpaPolarisAuthorizerFactory(
                opaConfig, Clock.systemUTC(), asyncExec, () -> null, realmContext);

        OpaPolarisAuthorizer authorizer = (OpaPolarisAuthorizer) factory.create(null);

        PolarisPrincipal principal =
            PolarisPrincipal.of("alice", AttributeMap.EMPTY, Set.of("admin"));
        assertThatNoException()
            .isThrownBy(() ->
                authorizer
                    .authorize(
                        new AuthorizationState(mock(PolarisResolutionManifest.class)),
                        new AuthorizationRequest(
                            principal,
                            List.of(
                                new TargetlessAuthorizationIntent(
                                    PolarisAuthorizableOperation.GET_CATALOG))))
                    .throwIfDenied());

        ObjectMapper mapper = JsonMapper.builder().build();
        JsonNode root = mapper.readTree(capturedRequestBody[0]);
        assertThat(root.path("input").path("context").get("realm").asText())
            .isEqualTo("factory-realm");
        factory.cleanup();
      }
    } finally {
      server.stop(0);
    }
  }

  @Test
  public void testFactoryRejectsContentAfterTheOpaResponse() throws Exception {
    HttpServer server =
        createServer(new String[1], "{\"result\":{\"allow\":true}} {\"result\":{\"allow\":false}}");
    try (JavaPoolAsyncExec asyncExec = new JavaPoolAsyncExec()) {
      OpaPolarisAuthorizerFactory factory =
          new OpaPolarisAuthorizerFactory(
              defaultConfig(tenantConfigWithContextProperties(server, Map.of())),
              Clock.systemUTC(),
              asyncExec,
              () -> null,
              () -> "realm");
      PolarisAuthorizer authorizer = factory.create(null);
      assertThatThrownBy(() -> authorizeGetCatalog(authorizer))
          .hasMessage("OPA query failed")
          .hasCauseInstanceOf(JsonProcessingException.class);
      factory.cleanup();
    } finally {
      server.stop(0);
    }
  }

  @Test
  public void testFactoryPassesContextPropertiesToAuthorizerContext() throws Exception {
    final String[] capturedRequestBody = new String[1];

    HttpServer server = createServerWithRequestCapture(capturedRequestBody);
    try {
      OpaAuthorizationConfig opaConfig =
          defaultConfig(
              ImmutableOpaAuthorizationTenantConfig.builder()
                  .policyUri(
                      URI.create(
                          "http://localhost:"
                              + server.getAddress().getPort()
                              + "/v1/data/polaris/allow"))
                  .contextProperties(Map.of("group", "example-group", "tier", "qa"))
                  .auth(
                      ImmutableAuthenticationConfig.builder()
                          .type(OpaAuthorizationConfig.AuthenticationType.NONE)
                          .build())
                  .http(defaultHttp())
                  .build());

      try (JavaPoolAsyncExec asyncExec = new JavaPoolAsyncExec()) {
        OpaPolarisAuthorizerFactory factory =
            new OpaPolarisAuthorizerFactory(
                opaConfig, Clock.systemUTC(), asyncExec, () -> null, () -> "test-realm");

        try {
          OpaPolarisAuthorizer authorizer = (OpaPolarisAuthorizer) factory.create(null);

          PolarisPrincipal principal =
              PolarisPrincipal.of("alice", AttributeMap.EMPTY, Set.of("admin"));
          authorizer
              .authorize(
                  new AuthorizationState(mock(PolarisResolutionManifest.class)),
                  new AuthorizationRequest(
                      principal,
                      List.of(
                          new TargetlessAuthorizationIntent(
                              PolarisAuthorizableOperation.GET_CATALOG))))
              .throwIfDenied();

          ObjectMapper mapper = JsonMapper.builder().build();
          JsonNode properties =
              mapper
                  .readTree(capturedRequestBody[0])
                  .path("input")
                  .path("context")
                  .path("properties");
          assertThat(properties.path("group").asText()).isEqualTo("example-group");
          assertThat(properties.path("tier").asText()).isEqualTo("qa");
          assertThat(properties.size()).isEqualTo(2);
        } finally {
          factory.cleanup();
        }
      }
    } finally {
      server.stop(0);
    }
  }

  @Test
  public void testFactoryUsesTenantSpecificConfiguration() throws Exception {
    final String[] defaultRequestBody = new String[1];
    final String[] tenant1RequestBody = new String[1];

    HttpServer defaultServer = createServerWithRequestCapture(defaultRequestBody);
    HttpServer tenant1Server = createServerWithRequestCapture(tenant1RequestBody);
    try {
      OpaAuthorizationConfig opaConfig =
          ImmutableOpaAuthorizationConfig.builder()
              .putTenant(
                  OpaAuthorizationConfig.DEFAULT_TENANT_KEY,
                  tenantConfigWithContextProperties(defaultServer, Map.of("tier", "default")))
              .putTenant(
                  "tenant1",
                  tenantConfigWithContextProperties(tenant1Server, Map.of("tier", "tenant1")))
              .build();

      try (JavaPoolAsyncExec asyncExec = new JavaPoolAsyncExec()) {
        OpaPolarisAuthorizerFactory factory =
            new OpaPolarisAuthorizerFactory(
                opaConfig, Clock.systemUTC(), asyncExec, () -> null, () -> "test-realm");
        try {
          authorizeGetCatalog(factory.create(null));
          assertThat(defaultRequestBody[0]).isNotNull();
          assertThat(tenant1RequestBody[0]).isNull();
          assertThat(contextProperties(defaultRequestBody[0]).path("tier").asText())
              .isEqualTo("default");

          defaultRequestBody[0] = null;
          authorizeGetCatalog(factory.create("tenant1"));
          assertThat(defaultRequestBody[0]).isNull();
          assertThat(tenant1RequestBody[0]).isNotNull();
          assertThat(contextProperties(tenant1RequestBody[0]).path("tier").asText())
              .isEqualTo("tenant1");

          assertThat(factory.initializedTenantKeys())
              .containsExactlyInAnyOrder(OpaAuthorizationConfig.DEFAULT_TENANT_KEY, "tenant1");
        } finally {
          factory.cleanup();
        }
      }
    } finally {
      defaultServer.stop(0);
      tenant1Server.stop(0);
    }
  }

  @Test
  public void testFactoryUsesDistinctRealmValues() throws Exception {
    final String[] capturedRequestBody = new String[1];

    HttpServer server = createServerWithRequestCapture(capturedRequestBody);
    try {
      OpaAuthorizationConfig opaConfig =
          defaultConfig(
              tenantConfig(
                  URI.create(
                      "http://localhost:"
                          + server.getAddress().getPort()
                          + "/v1/data/polaris/allow"),
                  ImmutableAuthenticationConfig.builder()
                      .type(OpaAuthorizationConfig.AuthenticationType.NONE)
                      .build(),
                  defaultHttp()));

      try (JavaPoolAsyncExec asyncExec = new JavaPoolAsyncExec()) {
        RealmContext realmContext = () -> "realm-b";
        OpaPolarisAuthorizerFactory factory =
            new OpaPolarisAuthorizerFactory(
                opaConfig, Clock.systemUTC(), asyncExec, () -> null, realmContext);

        OpaPolarisAuthorizer authorizer = (OpaPolarisAuthorizer) factory.create(null);

        PolarisPrincipal principal =
            PolarisPrincipal.of("alice", AttributeMap.EMPTY, Set.of("admin"));
        assertThatNoException()
            .isThrownBy(() ->
                authorizer
                    .authorize(
                        new AuthorizationState(mock(PolarisResolutionManifest.class)),
                        new AuthorizationRequest(
                            principal,
                            List.of(
                                new TargetlessAuthorizationIntent(
                                    PolarisAuthorizableOperation.GET_CATALOG))))
                    .throwIfDenied());

        ObjectMapper mapper = JsonMapper.builder().build();
        JsonNode root = mapper.readTree(capturedRequestBody[0]);
        assertThat(root.path("input").path("context").get("realm").asText()).isEqualTo("realm-b");
        factory.cleanup();
      }
    } finally {
      server.stop(0);
    }
  }

  @Test
  public void testFactoryPassesResolvedRequestIdToAuthorizerContext() throws Exception {
    final String[] capturedRequestBody = new String[1];

    HttpServer server = createServerWithRequestCapture(capturedRequestBody);
    try {
      OpaAuthorizationConfig opaConfig =
          defaultConfig(
              tenantConfig(
                  URI.create(
                      "http://localhost:"
                          + server.getAddress().getPort()
                          + "/v1/data/polaris/allow"),
                  ImmutableAuthenticationConfig.builder()
                      .type(OpaAuthorizationConfig.AuthenticationType.NONE)
                      .build(),
                  defaultHttp()));

      try (JavaPoolAsyncExec asyncExec = new JavaPoolAsyncExec()) {
        RealmContext realmContext = () -> "test-realm";
        OpaPolarisAuthorizerFactory factory =
            new OpaPolarisAuthorizerFactory(
                opaConfig,
                Clock.systemUTC(),
                asyncExec,
                () -> "factory-test-request-id",
                realmContext);

        OpaPolarisAuthorizer authorizer = (OpaPolarisAuthorizer) factory.create(null);

        PolarisPrincipal principal =
            PolarisPrincipal.of(
                "eve",
                ImmutableAttributeMap.builder()
                    .put(new AttributeKey<>("department"), "finance")
                    .build(),
                Set.of("auditor"));
        assertThatNoException()
            .isThrownBy(() ->
                authorizer
                    .authorize(
                        new AuthorizationState(mock(PolarisResolutionManifest.class)),
                        new AuthorizationRequest(
                            principal,
                            List.of(
                                new TargetlessAuthorizationIntent(
                                    PolarisAuthorizableOperation.LOAD_VIEW))))
                    .throwIfDenied());

        JsonNode root = JsonMapper.builder().build().readTree(capturedRequestBody[0]);
        assertThat(root.at("/input/context/request_id").asText())
            .isEqualTo("factory-test-request-id");
      }
    } finally {
      server.stop(0);
    }
  }

  @Test
  public void testFactoryResolvesFreshRequestIdPerCreateCall() throws Exception {
    final String[] capturedRequestBody = new String[1];

    HttpServer server = createServerWithRequestCapture(capturedRequestBody);
    try {
      OpaAuthorizationConfig opaConfig =
          defaultConfig(
              tenantConfig(
                  URI.create(
                      "http://localhost:"
                          + server.getAddress().getPort()
                          + "/v1/data/polaris/allow"),
                  ImmutableAuthenticationConfig.builder()
                      .type(OpaAuthorizationConfig.AuthenticationType.NONE)
                      .build(),
                  defaultHttp()));

      AtomicInteger requestCounter = new AtomicInteger();
      try (JavaPoolAsyncExec asyncExec = new JavaPoolAsyncExec()) {
        RealmContext realmContext = () -> "test-realm";
        OpaPolarisAuthorizerFactory factory =
            new OpaPolarisAuthorizerFactory(
                opaConfig,
                Clock.systemUTC(),
                asyncExec,
                () -> "request-" + requestCounter.incrementAndGet(),
                realmContext);

        PolarisPrincipal principal =
            PolarisPrincipal.of(
                "eve",
                ImmutableAttributeMap.builder()
                    .put(new AttributeKey<>("department"), "finance")
                    .build(),
                Set.of("auditor"));
        // First "request": factory.create() is called fresh, as it would be for each incoming
        // HTTP request via the @RequestScoped PolarisAuthorizer producer.
        OpaPolarisAuthorizer firstAuthorizer = (OpaPolarisAuthorizer) factory.create(null);
        assertThatNoException()
            .isThrownBy(() ->
                firstAuthorizer
                    .authorize(
                        new AuthorizationState(mock(PolarisResolutionManifest.class)),
                        new AuthorizationRequest(
                            principal,
                            List.of(
                                new TargetlessAuthorizationIntent(
                                    PolarisAuthorizableOperation.LOAD_VIEW))))
                    .throwIfDenied());
        JsonNode firstRoot = JsonMapper.builder().build().readTree(capturedRequestBody[0]);
        assertThat(firstRoot.at("/input/context/request_id").asText()).isEqualTo("request-1");

        // Second "request": a new authorizer is created against the same long-lived factory,
        // and must pick up a distinct, freshly-resolved request ID rather than reusing the first.
        OpaPolarisAuthorizer secondAuthorizer = (OpaPolarisAuthorizer) factory.create(null);
        assertThatNoException()
            .isThrownBy(() ->
                secondAuthorizer
                    .authorize(
                        new AuthorizationState(mock(PolarisResolutionManifest.class)),
                        new AuthorizationRequest(
                            principal,
                            List.of(
                                new TargetlessAuthorizationIntent(
                                    PolarisAuthorizableOperation.LOAD_VIEW))))
                    .throwIfDenied());
        JsonNode secondRoot = JsonMapper.builder().build().readTree(capturedRequestBody[0]);
        assertThat(secondRoot.at("/input/context/request_id").asText()).isEqualTo("request-2");
      }
    } finally {
      server.stop(0);
    }
  }

  @Test
  public void testCreateFailsWhenTrustStorePathIsInvalid() {
    Path missingTrustStore = tempDir.resolve("does-not-exist.jks");
    OpaAuthorizationConfig opaConfig =
        defaultConfig(
            tenantConfig(
                URI.create("http://localhost:8181/v1/data/polaris/authz/allow"),
                ImmutableAuthenticationConfig.builder()
                    .type(OpaAuthorizationConfig.AuthenticationType.NONE)
                    .build(),
                ImmutableHttpConfig.builder()
                    .timeout(Duration.ofSeconds(2))
                    .verifySsl(true)
                    .trustStorePath(missingTrustStore)
                    .build()));

    try (JavaPoolAsyncExec asyncExec = new JavaPoolAsyncExec()) {
      OpaPolarisAuthorizerFactory factory =
          new OpaPolarisAuthorizerFactory(
              opaConfig, Clock.systemUTC(), asyncExec, () -> null, () -> "test-realm");

      assertThatThrownBy(() -> factory.create(null))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("Failed to create HTTP client for OPA communication");
    }
  }

  @Test
  public void testFactoryWithNamedTenant() {
    OpaAuthorizationConfig.AuthenticationConfig noAuth =
        ImmutableAuthenticationConfig.builder()
            .type(OpaAuthorizationConfig.AuthenticationType.NONE)
            .build();
    OpaAuthorizationConfig opaConfig =
        ImmutableOpaAuthorizationConfig.builder()
            .putTenant(
                "tenant1",
                tenantConfig(
                    URI.create("http://opa-tenant1:8181/v1/data/polaris/authz/allow"),
                    noAuth,
                    defaultHttp()))
            .build();

    try (JavaPoolAsyncExec asyncExec = new JavaPoolAsyncExec()) {
      OpaPolarisAuthorizerFactory factory =
          new OpaPolarisAuthorizerFactory(
              opaConfig, Clock.systemUTC(), asyncExec, () -> null, () -> "test-realm");

      assertThat(factory.create("tenant1")).isNotNull();
      assertThatThrownBy(() -> factory.create("unknown"))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("polaris.authorization.opa.unknown.policy-uri must be configured");
      // no default tenant configured
      assertThatThrownBy(() -> factory.create(null))
          .isInstanceOf(IllegalStateException.class)
          .hasMessageContaining("polaris.authorization.opa.policy-uri must be configured");
      for (String reserved : OpaAuthorizationConfig.RESERVED_TENANT_KEYS) {
        assertThatThrownBy(() -> factory.create(reserved))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("'" + reserved + "' is a reserved name");
      }
      factory.cleanup();
    }
  }

  private static OpaAuthorizationConfig.OpaAuthorizationTenantConfig
      tenantConfigWithContextProperties(HttpServer server, Map<String, String> contextProperties) {
    return ImmutableOpaAuthorizationTenantConfig.builder()
        .policyUri(
            URI.create(
                "http://localhost:" + server.getAddress().getPort() + "/v1/data/polaris/allow"))
        .contextProperties(contextProperties)
        .auth(
            ImmutableAuthenticationConfig.builder()
                .type(OpaAuthorizationConfig.AuthenticationType.NONE)
                .build())
        .http(defaultHttp())
        .build();
  }

  private static void authorizeGetCatalog(PolarisAuthorizer authorizer) {
    authorizer
        .authorize(
            new AuthorizationState(mock(PolarisResolutionManifest.class)),
            new AuthorizationRequest(
                PolarisPrincipal.of("alice", AttributeMap.EMPTY, Set.of("admin")),
                List.of(
                    new TargetlessAuthorizationIntent(PolarisAuthorizableOperation.GET_CATALOG))))
        .throwIfDenied();
  }

  private static JsonNode contextProperties(String requestBody) throws IOException {
    return JsonMapper.builder()
        .build()
        .readTree(requestBody)
        .path("input")
        .path("context")
        .path("properties");
  }

  private HttpServer createServerWithRequestCapture(String[] capturedRequestBody)
      throws IOException {
    return createServer(capturedRequestBody, "{\"result\":{\"allow\":true}}");
  }

  private HttpServer createServer(String[] capturedRequestBody, String response)
      throws IOException {
    HttpServer server = HttpServer.create(new InetSocketAddress(0), 0);
    server.createContext(
        "/v1/data/polaris/allow",
        new HttpHandler() {
          @Override
          public void handle(HttpExchange exchange) throws IOException {
            byte[] requestBytes = exchange.getRequestBody().readAllBytes();
            capturedRequestBody[0] = new String(requestBytes, StandardCharsets.UTF_8);

            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, response.length());
            try (OutputStream os = exchange.getResponseBody()) {
              os.write(response.getBytes(StandardCharsets.UTF_8));
            }
          }
        });
    server.start();
    return server;
  }

  private static OpaAuthorizationConfig.OpaAuthorizationTenantConfig tenantConfig(
      URI policyUri,
      OpaAuthorizationConfig.AuthenticationConfig auth,
      OpaAuthorizationConfig.HttpConfig http) {
    return ImmutableOpaAuthorizationTenantConfig.builder()
        .policyUri(policyUri)
        .auth(auth)
        .http(http)
        .build();
  }

  private static OpaAuthorizationConfig defaultConfig(
      OpaAuthorizationConfig.OpaAuthorizationTenantConfig tenant) {
    return ImmutableOpaAuthorizationConfig.builder()
        .putTenant(OpaAuthorizationConfig.DEFAULT_TENANT_KEY, tenant)
        .build();
  }

  private static OpaAuthorizationConfig.HttpConfig defaultHttp() {
    return ImmutableHttpConfig.builder().timeout(Duration.ofSeconds(2)).verifySsl(true).build();
  }
}
