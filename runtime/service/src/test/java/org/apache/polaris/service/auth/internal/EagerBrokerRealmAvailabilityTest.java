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

import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.restassured.http.ContentType;
import io.restassured.response.Response;
import io.smallrye.common.annotation.Identifier;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.polaris.core.persistence.MetaStoreManagerFactory;
import org.apache.polaris.core.persistence.bootstrap.RootCredentialsSet;
import org.apache.polaris.service.auth.internal.broker.SymmetricKeyJWTBrokerFactory;
import org.apache.polaris.service.auth.internal.broker.TokenBrokerFactory;
import org.junit.jupiter.api.Test;

@QuarkusTest
@TestProfile(EagerBrokerRealmAvailabilityTest.Profile.class)
class EagerBrokerRealmAvailabilityTest {
  private static final AtomicInteger FACTORY_CALLS = new AtomicInteger();

  public static class Profile implements QuarkusTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      return Map.of(
          "polaris.persistence.type", "nosql",
          "polaris.persistence.nosql.backend", "InMemory",
          "polaris.realm-context.realms", "realm1,realm2",
          "polaris.authentication.token-broker.type", "eager-test",
          "polaris.authentication.token-broker.symmetric-key.secret", "secret");
    }

    @ApplicationScoped
    @Identifier("eager-test")
    public TokenBrokerFactory eagerBrokerFactory(
        @Identifier("symmetric-key") SymmetricKeyJWTBrokerFactory delegate) {
      return (manager, context) -> {
        FACTORY_CALLS.incrementAndGet();
        context.getMetaStore();
        return delegate.create(manager, context);
      };
    }
  }

  @Inject MetaStoreManagerFactory metaStoreManagerFactory;

  @Test
  void brokerInitializationDoesNotRevealRealmAvailability() {
    metaStoreManagerFactory.bootstrapRealms(
        List.of("realm1"), RootCredentialsSet.fromString("realm1,client1,secret1"));
    FACTORY_CALLS.set(0);

    assertSameResponse(token("realm1", true), token("realm2", true), 401);
    assertSameResponse(token("realm1", false), token("realm2", false), 400);
    assertSameResponse(roles("realm1"), roles("realm2"), 401);
    assertThat(FACTORY_CALLS.get()).isEqualTo(6);
  }

  private static Response roles(String realm) {
    return given()
        .header("Polaris-Realm", realm)
        .header("Authorization", "Bearer invalid")
        .when()
        .get("/api/management/v1/principal-roles");
  }

  private static Response token(String realm, boolean withCredentials) {
    var request =
        given()
            .header("Polaris-Realm", realm)
            .contentType(ContentType.URLENC)
            .formParam("grant_type", "client_credentials")
            .formParam("scope", "PRINCIPAL_ROLE:ALL");
    if (withCredentials) {
      request.formParam("client_id", "client1").formParam("client_secret", "wrong");
    }
    return request.when().post("/api/catalog/v1/oauth/tokens");
  }

  private static void assertSameResponse(Response available, Response unavailable, int status) {
    assertThat(available.statusCode()).isEqualTo(status);
    assertThat(unavailable.statusCode()).isEqualTo(status);
    assertThat(unavailable.body().asString()).isEqualTo(available.body().asString());
    assertThat(unavailable.header("WWW-Authenticate"))
        .isEqualTo(available.header("WWW-Authenticate"));
    assertThat(unavailable.header("Content-Type")).isEqualTo(available.header("Content-Type"));
  }
}
