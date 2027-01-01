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

import com.auth0.jwt.JWT;
import com.auth0.jwt.algorithms.Algorithm;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.restassured.http.ContentType;
import io.restassured.response.Response;
import jakarta.inject.Inject;
import java.util.List;
import java.util.Map;
import org.apache.polaris.core.persistence.MetaStoreManagerFactory;
import org.apache.polaris.core.persistence.bootstrap.RootCredentialsSet;
import org.junit.jupiter.api.Test;

@QuarkusTest
@TestProfile(RealmAuthenticationAvailabilityTest.Profile.class)
class RealmAuthenticationAvailabilityTest {
  private static final String ROLES = "/api/management/v1/principal-roles";
  private static final String REALM = "Polaris-Realm";

  public static class Profile implements QuarkusTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      return Map.of(
          "polaris.persistence.type", "nosql",
          "polaris.persistence.nosql.backend", "InMemory",
          "polaris.realm-context.realms", "realm1,realm2,realm3",
          "polaris.authentication.token-broker.type", "symmetric-key",
          "polaris.authentication.token-broker.symmetric-key.secret", "secret");
    }
  }

  @Inject MetaStoreManagerFactory metaStoreManagerFactory;

  @Test
  void invalidCredentialsDoNotRevealRealmAvailability() {
    metaStoreManagerFactory.bootstrapRealms(
        List.of("realm1", "realm3"),
        RootCredentialsSet.fromString("realm1,client1,secret1;realm3,client3,secret3"));

    assertSameResponse(roles("realm1", null), roles("realm2", null));
    assertSameResponse(roles("realm1", "abc"), roles("realm2", "abc"));

    String foreignToken =
        token("realm3", "client3", "secret3").jsonPath().getString("access_token");
    assertThat(foreignToken).isNotBlank();
    assertSameResponse(roles("realm1", foreignToken), roles("realm2", foreignToken));

    assertSameResponse(token("realm1", "client1", "wrong"), token("realm2", "client1", "wrong"));
    assertSameResponse(token("realm1", "nobody", "wrong"), token("realm2", "nobody", "wrong"));

    Response validTokenResponse = token("realm1", "client1", "secret1");
    assertThat(validTokenResponse.statusCode()).isEqualTo(200);
    String validToken = validTokenResponse.jsonPath().getString("access_token");
    assertThat(roles("realm1", validToken).statusCode()).isEqualTo(200);
    assertThat(roles("realm2", validToken).statusCode()).isEqualTo(401);
  }

  @Test
  void legacyTokenDoesNotExposeUnavailableRealm() {
    metaStoreManagerFactory.bootstrapRealms(
        List.of("realm1", "realm3"),
        RootCredentialsSet.fromString("realm1,client1,secret1;realm3,client3,secret3"));
    String token = token("realm1", "client1", "secret1").jsonPath().getString("access_token");
    var decoded = JWT.decode(token);
    String legacyToken =
        JWT.create()
            .withIssuer(decoded.getIssuer())
            .withSubject(decoded.getSubject())
            .withIssuedAt(decoded.getIssuedAt())
            .withExpiresAt(decoded.getExpiresAt())
            .withClaim("active", true)
            .withClaim("client_id", decoded.getClaim("client_id").asString())
            .withClaim("principalId", decoded.getClaim("principalId").asLong())
            .withClaim("scope", decoded.getClaim("scope").asString())
            .sign(Algorithm.HMAC256("secret"));

    assertThat(roles("realm1", legacyToken).statusCode()).isEqualTo(200);
    assertSameResponse(roles("realm3", legacyToken), roles("realm2", legacyToken));
  }

  private static Response roles(String realm, String token) {
    var request = given().header(REALM, realm);
    if (token != null) {
      request.header("Authorization", "Bearer " + token);
    }
    return request.when().get(ROLES);
  }

  private static Response token(String realm, String clientId, String secret) {
    return given()
        .header(REALM, realm)
        .contentType(ContentType.URLENC)
        .formParam("grant_type", "client_credentials")
        .formParam("scope", "PRINCIPAL_ROLE:ALL")
        .formParam("client_id", clientId)
        .formParam("client_secret", secret)
        .when()
        .post("/api/catalog/v1/oauth/tokens");
  }

  private static void assertSameResponse(Response available, Response unavailable) {
    assertThat(available.statusCode()).isEqualTo(401);
    assertThat(unavailable.statusCode()).isEqualTo(available.statusCode());
    assertThat(unavailable.body().asString()).isEqualTo(available.body().asString());
    assertThat(unavailable.header("WWW-Authenticate"))
        .isEqualTo(available.header("WWW-Authenticate"));
    assertThat(unavailable.header("Content-Type")).isEqualTo(available.header("Content-Type"));
  }
}
