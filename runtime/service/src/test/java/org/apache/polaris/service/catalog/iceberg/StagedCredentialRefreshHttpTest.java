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
import java.util.Optional;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.rest.credentials.ImmutableCredential;
import org.apache.iceberg.rest.responses.ImmutableLoadCredentialsResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.polaris.service.catalog.AccessDelegationMode;
import org.junit.jupiter.api.Test;

@QuarkusTest
class StagedCredentialRefreshHttpTest {
  private static final String PATH = "/api/catalog/v1/catalog/namespaces/ns/tables/tbl/credentials";
  private static final String TABLES = "/api/catalog/v1/catalog/namespaces/ns/tables";
  private static final String STAGING_TOKEN_HEADER = "X-Polaris-Staging-Token";
  private static final String CREATE =
      """
      {
        "name": "tbl",
        "stage-create": true,
        "schema": {"type": "struct", "schema-id": 0, "fields": [
          {"id": 1, "name": "id", "required": true, "type": "long"}
        ]}
      }
      """;

  @InjectMock IcebergCatalogHandlerFactory handlers;

  @Test
  void testCredentialsGetRequiresCatalogAuthentication() {
    given().header(STAGING_TOKEN_HEADER, "staged-token").get(PATH).then().statusCode(401);
  }

  @Test
  void testCredentialsGetForMissingTableReturns404WithOrWithoutToken() {
    var handler = mock(IcebergCatalogHandler.class);
    when(handlers.createHandler(eq("catalog"), any())).thenReturn(handler);
    when(handler.loadCredentials(eq(TableIdentifier.of("ns", "tbl")), any()))
        .thenThrow(new NoSuchTableException("Table does not exist: ns.tbl"));
    String authorization = obtainBearerToken();

    given().auth().oauth2(authorization).get(PATH).then().statusCode(404);
    given()
        .auth()
        .oauth2(authorization)
        .header(STAGING_TOKEN_HEADER, "staged-token")
        .get(PATH)
        .then()
        .statusCode(404)
        .body("error.type", is("NoSuchTableException"));
  }

  @Test
  void testCredentialsGetUsesRegularTablePathWithToken() {
    String endpoint = "v1/catalog/namespaces/parent%1Fchild/tables/tbl/credentials";
    String location = "s3://bucket/parent/child/tbl";
    var handler = mock(IcebergCatalogHandler.class);
    when(handlers.createHandler(eq("catalog"), any())).thenReturn(handler);
    when(handler.loadCredentials(
            eq(TableIdentifier.of(Namespace.of("parent", "child"), "tbl")),
            eq(Optional.of(endpoint))))
        .thenReturn(
            ImmutableLoadCredentialsResponse.builder()
                .addCredentials(
                    ImmutableCredential.builder()
                        .prefix(location)
                        .config(Map.of("test-credential", "value"))
                        .build())
                .build());

    given()
        .auth()
        .oauth2(obtainBearerToken())
        .urlEncodingEnabled(false)
        .header(STAGING_TOKEN_HEADER, "staged-token")
        .get("/api/catalog/" + endpoint + "?planId=plan")
        .then()
        .statusCode(200)
        .body("storage-credentials[0].prefix", is(location));
  }

  @Test
  void testStagedCreateWithVendedCredentialsUsesExistingPath() {
    var handler = mock(IcebergCatalogHandler.class);
    when(handlers.createHandler(eq("catalog"), any())).thenReturn(handler);
    when(handler.createTableStaged(
            eq(Namespace.of("ns")),
            any(),
            eq(EnumSet.of(AccessDelegationMode.VENDED_CREDENTIALS)),
            any()))
        .thenReturn(
            LoadTableResponse.builder()
                .withTableMetadata(
                    TableMetadata.newTableMetadata(
                        SCHEMA, PartitionSpec.unpartitioned(), "s3://bucket/ns/tbl", Map.of()))
                .build());
    given()
        .auth()
        .oauth2(obtainBearerToken())
        .header("X-Iceberg-Access-Delegation", "vended-credentials")
        .contentType(ContentType.JSON)
        .body(CREATE)
        .post(TABLES)
        .then()
        .statusCode(200)
        .body("metadata.location", is("s3://bucket/ns/tbl"));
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
