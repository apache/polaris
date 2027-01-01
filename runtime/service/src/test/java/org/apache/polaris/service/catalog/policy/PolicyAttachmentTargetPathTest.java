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
package org.apache.polaris.service.catalog.policy;

import static io.restassured.RestAssured.given;
import static org.assertj.core.api.Assertions.assertThat;

import io.quarkus.test.junit.QuarkusTest;
import io.restassured.http.ContentType;
import io.restassured.response.Response;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * Checks over the wire that a policy attachment target whose {@code path} has a {@code null}
 * element is answered with {@code 400 Bad Request}.
 *
 * <p>The catalog does not exist, and it does not need to: the path is read before anything is
 * resolved. {@link #testUsablePathReachesResolution} shows what the same request answers when its
 * path is usable.
 */
@QuarkusTest
public class PolicyAttachmentTargetPathTest {

  private static final String MAPPINGS =
      "/api/catalog/polaris/v1/nonexistent_catalog/namespaces/ns/policies/p/mappings";

  private static String token;

  private static Response send(String method, String target) {
    if (token == null) {
      token =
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
    }
    return given()
        .header("Authorization", "Bearer " + token)
        .contentType(ContentType.JSON)
        .body("{\"target\":" + target + "}")
        .request(method, MAPPINGS);
  }

  // PUT attaches a policy, POST detaches it
  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      quoteCharacter = '`',
      value = {
        "PUT  | {\"type\":\"namespace\",\"path\":[\"ns\",null]}",
        "POST | {\"type\":\"namespace\",\"path\":[\"ns\",null]}",
        "PUT  | {\"type\":\"table-like\",\"path\":[null,\"t\"]}",
        "POST | {\"type\":\"table-like\",\"path\":[null,\"t\"]}",
        "PUT  | {\"type\":\"table-like\",\"path\":[\"ns\",null]}",
        "POST | {\"type\":\"table-like\",\"path\":[\"ns\",null]}",
      })
  public void testNullPathElementIsBadRequest(String method, String target) {
    Response response = send(method, target);
    assertThat(response.statusCode()).as(response.asString()).isEqualTo(400);
    assertThat(response.jsonPath().getString("error.message"))
        .isEqualTo("Policy target path must not contain null elements");
  }

  @ParameterizedTest
  @CsvSource({"PUT", "POST"})
  public void testUsablePathReachesResolution(String method) {
    Response response = send(method, "{\"type\":\"namespace\",\"path\":[\"ns\"]}");
    assertThat(response.statusCode()).as(response.asString()).isEqualTo(404);
  }
}
