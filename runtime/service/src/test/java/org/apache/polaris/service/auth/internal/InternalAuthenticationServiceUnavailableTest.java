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
package org.apache.polaris.service.auth.internal;

import static io.restassured.RestAssured.given;
import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.CoreMatchers.is;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

import io.quarkus.test.InjectMock;
import io.quarkus.test.junit.QuarkusTest;
import io.restassured.http.ContentType;
import jakarta.ws.rs.core.HttpHeaders;
import org.apache.polaris.core.exceptions.PolarisServiceUnavailableException;
import org.apache.polaris.core.exceptions.RealmNotAvailableException;
import org.apache.polaris.service.auth.internal.broker.TokenBroker;
import org.junit.jupiter.api.Test;

/**
 * HTTP-level coverage for {@link InternalAuthenticationMechanism}: a transient failure from {@link
 * TokenBroker#verify(String)} must surface as the shared auth-time 503 contract (ErrorResponse +
 * Retry-After), not as an authentication failure.
 */
@QuarkusTest
public class InternalAuthenticationServiceUnavailableTest {

  @InjectMock TokenBroker tokenBroker;

  @Test
  void bearerAuthDoesNotExposeUnavailableRealm() {
    when(tokenBroker.verify(anyString()))
        .thenThrow(new RealmNotAvailableException("realm unavailable"));

    var response =
        given()
            .header("Authorization", "Bearer unused-token")
            .header("Polaris-Realm", "POLARIS")
            .when()
            .get("/api/management/v1/principal-roles");
    assertThat(response.statusCode()).isEqualTo(401);
    assertThat(response.body().asString()).isEmpty();
    assertThat(response.header(HttpHeaders.WWW_AUTHENTICATE)).isEqualTo("Bearer");
  }

  @Test
  void tokenEndpointHidesUnavailableRealmFromBrokerInitialization() {
    when(tokenBroker.supportsGrantType("client_credentials"))
        .thenThrow(new RealmNotAvailableException("realm unavailable"));

    given()
        .header("Polaris-Realm", "POLARIS")
        .contentType(ContentType.URLENC)
        .formParam("grant_type", "client_credentials")
        .formParam("scope", "PRINCIPAL_ROLE:ALL")
        .formParam("client_id", "client")
        .formParam("client_secret", "secret")
        .when()
        .post("/api/catalog/v1/oauth/tokens")
        .then()
        .statusCode(401)
        .body("error", is("unauthorized_client"))
        .body("error_description", is("The client is not authorized"));
  }

  @Test
  void tokenEndpointReturns503ForStorageFailure() {
    when(tokenBroker.supportsGrantType("client_credentials")).thenReturn(true);
    when(tokenBroker.supportsRequestedTokenType(null)).thenReturn(true);
    when(tokenBroker.generateFromClientSecrets(
            "client", "secret", "client_credentials", "PRINCIPAL_ROLE:ALL", null))
        .thenThrow(new PolarisServiceUnavailableException(0, "Service unavailable"));

    given()
        .header("Polaris-Realm", "POLARIS")
        .contentType(ContentType.URLENC)
        .formParam("grant_type", "client_credentials")
        .formParam("scope", "PRINCIPAL_ROLE:ALL")
        .formParam("client_id", "client")
        .formParam("client_secret", "secret")
        .when()
        .post("/api/catalog/v1/oauth/tokens")
        .then()
        .statusCode(503)
        .body("error.message", is("Service unavailable"))
        .body("error.type", is("PolarisServiceUnavailableException"));
  }

  @Test
  void bearerAuthReturns503WhenTokenVerifyIsUnavailable() {
    when(tokenBroker.verify(anyString()))
        .thenThrow(new PolarisServiceUnavailableException(0, "Service unavailable"));

    given()
        .header("Authorization", "Bearer unused-token")
        .header("Polaris-Realm", "POLARIS")
        .when()
        .get("/api/management/v1/principal-roles")
        .then()
        .statusCode(503)
        .header(HttpHeaders.RETRY_AFTER, "0")
        .body("error.message", is("Service unavailable"))
        .body("error.type", is("PolarisServiceUnavailableException"))
        .body("error.code", is(503));
  }
}
