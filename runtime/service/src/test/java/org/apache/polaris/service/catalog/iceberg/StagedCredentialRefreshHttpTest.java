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
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.rest.credentials.ImmutableCredential;
import org.apache.iceberg.rest.responses.ImmutableLoadCredentialsResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.polaris.core.storage.StorageAccessProperty;
import org.apache.polaris.service.catalog.AccessDelegationMode;
import org.junit.jupiter.api.Test;

@QuarkusTest
class StagedCredentialRefreshHttpTest {
  private static final String PATH = "/api/catalog/v1/catalog/namespaces/ns/tables/tbl/credentials";

  @InjectMock IcebergCatalogHandlerFactory handlers;

  @Test
  void testRefreshRequiresCatalogAuthentication() {
    given()
        .queryParam(StagedCredentialTokens.TOKEN_QUERY_PARAMETER, "missing-auth")
        .get(PATH)
        .then()
        .statusCode(401);
  }

  @Test
  void testTokenBearingErrorIsNotCacheable() {
    var handler = mock(IcebergCatalogHandler.class);
    when(handlers.createHandler(eq("catalog"), any())).thenReturn(handler);
    when(handler.loadCredentials(
            eq(TableIdentifier.of("ns", "tbl")),
            eq(Optional.of("v1/catalog/namespaces/ns/tables/tbl/credentials")),
            eq(List.of("first", "second")),
            any()))
        .thenThrow(new BadRequestException("Supply exactly one staged location token"));
    given()
        .auth()
        .oauth2(obtainBearerToken())
        .queryParam(StagedCredentialTokens.TOKEN_QUERY_PARAMETER, "first", "second")
        .get(PATH)
        .then()
        .statusCode(400)
        .header("Cache-Control", "no-store")
        .body("error.type", is("BadRequestException"));
  }

  @Test
  void testNegotiatedEndpointRoundTripsMultilevelNamespace() {
    String endpoint = "v1/catalog/namespaces/parent%1Fchild/tables/tbl/credentials";
    String location = "s3://bucket/parent/child/table-location";
    String token = "staged-token";
    String stagedUrl = endpoint + "?polaris.staging.token=" + token;
    String endpointProperty =
        StorageAccessProperty.AWS_REFRESH_CREDENTIALS_ENDPOINT.getPropertyName();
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
                .addAllConfig(Map.of(endpointProperty, stagedUrl))
                .build());
    when(handler.loadCredentials(
            eq(TableIdentifier.of(namespace, "tbl")),
            eq(Optional.of(endpoint)),
            eq(List.of(token)),
            any()))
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
    assertThat(config).containsEntry(endpointProperty, stagedUrl);

    given()
        .auth()
        .oauth2(authorization)
        .urlEncodingEnabled(false)
        .get("/api/catalog/" + config.get(endpointProperty) + "&planId=plan")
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
