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
package org.apache.polaris.service.it;

import static io.restassured.RestAssured.given;
import static org.assertj.core.api.Assertions.assertThat;

import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.restassured.http.ContentType;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * The server ships the JDBC metrics reports extension, so the metrics reports query API must also
 * work when the metastore is not relational-jdbc.
 */
@QuarkusTest
@TestProfile(MetricsReportsQueryNonJdbcPersistenceTest.Profile.class)
public class MetricsReportsQueryNonJdbcPersistenceTest {

  public static class Profile implements QuarkusTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      return Map.of(
          "polaris.persistence.type",
          "in-memory",
          "polaris.features.\"ALLOW_INSECURE_STORAGE_TYPES\"",
          "true",
          "polaris.features.\"SUPPORTED_CATALOG_STORAGE_TYPES\"",
          "[\"FILE\"]",
          "polaris.readiness.ignore-severe-issues",
          "true");
    }
  }

  @Test
  void queryMetricsReturnsEmptyResult() throws Exception {
    String token =
        given()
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

    String location = Files.createTempDirectory("metrics-query").toUri().toString();
    given()
        .auth()
        .oauth2(token)
        .contentType(ContentType.JSON)
        .body(
            """
            {"catalog": {"type": "INTERNAL", "name": "metrics_catalog",
              "properties": {"default-base-location": "%s"},
              "storageConfigInfo": {"storageType": "FILE", "allowedLocations": ["%s"]}}}
            """
                .formatted(location, location))
        .post("/api/management/v1/catalogs")
        .then()
        .statusCode(201);
    given()
        .auth()
        .oauth2(token)
        .contentType(ContentType.JSON)
        .body("{\"grant\": {\"type\": \"catalog\", \"privilege\": \"CATALOG_MANAGE_CONTENT\"}}")
        .put("/api/management/v1/catalogs/metrics_catalog/catalog-roles/catalog_admin/grants")
        .then()
        .statusCode(201);
    given()
        .auth()
        .oauth2(token)
        .contentType(ContentType.JSON)
        .body("{\"namespace\": [\"ns\"]}")
        .post("/api/catalog/v1/metrics_catalog/namespaces")
        .then()
        .statusCode(200);
    given()
        .auth()
        .oauth2(token)
        .contentType(ContentType.JSON)
        .body(
            """
            {"name": "tbl", "schema": {"type": "struct", "schema-id": 0,
              "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]}}
            """)
        .post("/api/catalog/v1/metrics_catalog/namespaces/ns/tables")
        .then()
        .statusCode(200);

    List<?> reports =
        given()
            .auth()
            .oauth2(token)
            .contentType(ContentType.JSON)
            .body(
                """
                {"metric-types": ["iceberg-scan", "iceberg-commit"],
                 "objects": [{"type": "iceberg-table", "identifier": ["ns", "tbl"]}]}
                """)
            .post("/api/catalog/polaris/v1/metrics_catalog/metrics")
            .then()
            .statusCode(200)
            .extract()
            .path("reports");
    assertThat(reports).isEmpty();
  }
}
