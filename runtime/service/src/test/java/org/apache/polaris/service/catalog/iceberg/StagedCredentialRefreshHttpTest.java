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

import static io.restassured.RestAssured.given;
import static org.apache.polaris.service.admin.PolarisAuthzTestBase.SCHEMA;
import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.CoreMatchers.is;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.quarkus.test.InjectMock;
import io.quarkus.test.junit.QuarkusTest;
import io.restassured.http.ContentType;
import java.util.EnumSet;
import java.util.Map;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.credentials.ImmutableCredential;
import org.apache.iceberg.rest.responses.ImmutableLoadCredentialsResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.polaris.service.catalog.AccessDelegationMode;
import org.junit.jupiter.api.Test;

@QuarkusTest
class StagedCredentialRefreshHttpTest {
  private static final String PATH =
      "/api/catalog/polaris/v1/catalog/namespaces/ns/staged-creates/tbl/credentials";

  @InjectMock IcebergCatalogHandlerFactory handlers;

  @Test
  void testRefreshRequiresCatalogAuthenticationAndOneToken() {
    given()
        .header(StagedCredentialTokens.TOKEN_HEADER, "missing-auth")
        .post(PATH)
        .then()
        .statusCode(401);

    String bearerToken = obtainBearerToken();

    given()
        .auth()
        .oauth2(bearerToken)
        .post(PATH)
        .then()
        .statusCode(400)
        .header("Cache-Control", "no-store")
        .body("error.type", is("BadRequestException"));
    given()
        .auth()
        .oauth2(bearerToken)
        .header(StagedCredentialTokens.TOKEN_HEADER, "first", "second")
        .post(PATH)
        .then()
        .statusCode(400)
        .header("Cache-Control", "no-store")
        .body("error.type", is("BadRequestException"));
  }

  @Test
  void testNegotiatedEndpointRoundTripsMultilevelNamespace() {
    String endpoint = "polaris/v1/catalog/namespaces/parent%1Fchild/staged-creates/tbl/credentials";
    String location = "s3://bucket/parent/child/table-location";
    String token = "staged-token";
    var namespace = Namespace.of("parent", "child");
    var handler = mock(IcebergCatalogHandler.class);
    when(handlers.createHandler(eq("catalog"), any())).thenReturn(handler);
    when(handler.createTableStagedWithRefresh(
            eq(namespace),
            any(),
            eq(EnumSet.of(AccessDelegationMode.VENDED_CREDENTIALS)),
            eq(endpoint),
            any()))
        .thenReturn(
            LoadTableResponse.builder()
                .withTableMetadata(
                    TableMetadata.newTableMetadata(
                        SCHEMA, PartitionSpec.unpartitioned(), location, Map.of()))
                .addAllConfig(
                    Map.of(
                        StagedCredentialTokens.ENDPOINT_PROPERTY, endpoint,
                        StagedCredentialTokens.TOKEN_PROPERTY, token))
                .build());
    when(handler.refreshStagedCredentials(
            eq(TableIdentifier.of(namespace, "tbl")), eq(token), any()))
        .thenReturn(
            ImmutableLoadCredentialsResponse.builder()
                .addCredentials(
                    ImmutableCredential.builder()
                        .prefix(location)
                        .config(Map.of("test-credential", "value"))
                        .build())
                .build());

    String authorization = obtainBearerToken();
    Map<String, String> config =
        given()
            .auth()
            .oauth2(authorization)
            .urlEncodingEnabled(false)
            .header(StagedCredentialTokens.OPT_IN_HEADER, "true")
            .header("X-Iceberg-Access-Delegation", "vended-credentials")
            .contentType(ContentType.JSON)
            .body(
                """
                {
                  "name": "tbl",
                  "stage-create": true,
                  "schema": {"type": "struct", "schema-id": 0, "fields": [
                    {"id": 1, "name": "id", "required": true, "type": "long"}
                  ]}
                }
                """)
            .post("/api/catalog/v1/catalog/namespaces/parent%1Fchild/tables")
            .then()
            .statusCode(200)
            .header("Cache-Control", "no-store")
            .extract()
            .path("config");
    assertThat(config)
        .containsEntry(StagedCredentialTokens.ENDPOINT_PROPERTY, endpoint)
        .containsEntry(StagedCredentialTokens.TOKEN_PROPERTY, token);

    given()
        .auth()
        .oauth2(authorization)
        .urlEncodingEnabled(false)
        .header(
            StagedCredentialTokens.TOKEN_HEADER, config.get(StagedCredentialTokens.TOKEN_PROPERTY))
        .post("/api/catalog/" + config.get(StagedCredentialTokens.ENDPOINT_PROPERTY))
        .then()
        .statusCode(200)
        .header("Cache-Control", "no-store")
        .body("storage-credentials[0].prefix", is(location));
  }

  private static String obtainBearerToken() {
    return given()
        .contentType(ContentType.URLENC)
        .formParam("grant_type", "client_credentials")
        .formParam("scope", "PRINCIPAL_ROLE:ALL")
        .formParam("client_id", "test-admin")
        .formParam("client_secret", "test-secret")
        .post("/api/catalog/v1/oauth/tokens")
        .then()
        .statusCode(200)
        .extract()
        .path("access_token");
  }
}
