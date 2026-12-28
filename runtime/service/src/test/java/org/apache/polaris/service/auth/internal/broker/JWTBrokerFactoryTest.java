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
package org.apache.polaris.service.auth.internal.broker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.auth0.jwt.JWT;
import com.auth0.jwt.algorithms.Algorithm;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.interfaces.RSAPrivateKey;
import java.security.interfaces.RSAPublicKey;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.context.RealmContext;
import org.apache.polaris.core.persistence.PolarisMetaStoreManager;
import org.apache.polaris.service.auth.AuthenticationConfiguration;
import org.apache.polaris.service.auth.AuthenticationRealmConfiguration;
import org.apache.polaris.service.auth.AuthenticationRealmConfiguration.TokenBrokerConfiguration;
import org.apache.polaris.service.auth.AuthenticationRealmConfiguration.TokenBrokerConfiguration.RSAKeyPairConfiguration;
import org.apache.polaris.service.auth.AuthenticationRealmConfiguration.TokenBrokerConfiguration.SymmetricKeyConfiguration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The token broker factories verify tokens with the issued-at leeway configured for the realm. */
public class JWTBrokerFactoryTest {

  private static final RealmContext LENIENT_REALM = () -> "lenient";
  private static final RealmContext STRICT_REALM = () -> "strict";

  private final AuthenticationConfiguration configuration = mock(AuthenticationConfiguration.class);
  private final TokenBrokerConfiguration lenient = mock(TokenBrokerConfiguration.class);
  private final TokenBrokerConfiguration strict = mock(TokenBrokerConfiguration.class);

  @BeforeEach
  void setUp() {
    configureRealm(LENIENT_REALM, lenient, Duration.ofHours(1));
    configureRealm(STRICT_REALM, strict, Duration.ZERO);
  }

  @Test
  public void testSymmetricKeyFactoryUsesConfiguredIssuedAtLeeway() {
    SymmetricKeyConfiguration keyConfiguration = mock(SymmetricKeyConfiguration.class);
    when(keyConfiguration.secret()).thenReturn(Optional.of("secret"));
    when(keyConfiguration.file()).thenReturn(Optional.empty());
    when(lenient.symmetricKey()).thenReturn(Optional.of(keyConfiguration));
    when(strict.symmetricKey()).thenReturn(Optional.of(keyConfiguration));

    assertIssuedAtLeeway(
        new SymmetricKeyJWTBrokerFactory(configuration), Algorithm.HMAC256("secret"));
  }

  @Test
  public void testRSAKeyPairFactoryUsesConfiguredIssuedAtLeeway(@TempDir Path tempDir)
      throws Exception {
    KeyPair keyPair = PemUtils.generateKeyPair();
    Path privateKeyFile = tempDir.resolve("private.pem");
    Path publicKeyFile = tempDir.resolve("public.pem");
    PemUtils.writeKeyPairFiles(keyPair, privateKeyFile, publicKeyFile);
    RSAKeyPairConfiguration keyConfiguration = mock(RSAKeyPairConfiguration.class);
    when(keyConfiguration.privateKeyFile()).thenReturn(privateKeyFile);
    when(keyConfiguration.publicKeyFile()).thenReturn(publicKeyFile);
    when(lenient.rsaKeyPair()).thenReturn(Optional.of(keyConfiguration));
    when(strict.rsaKeyPair()).thenReturn(Optional.of(keyConfiguration));

    assertIssuedAtLeeway(
        new RSAKeyPairJWTBrokerFactory(configuration),
        Algorithm.RSA256((RSAPublicKey) keyPair.getPublic(), (RSAPrivateKey) keyPair.getPrivate()));
  }

  private void configureRealm(
      RealmContext realmContext, TokenBrokerConfiguration tokenBroker, Duration issuedAtLeeway) {
    AuthenticationRealmConfiguration realmConfiguration =
        mock(AuthenticationRealmConfiguration.class);
    when(configuration.forRealm(realmContext)).thenReturn(realmConfiguration);
    when(realmConfiguration.tokenBroker()).thenReturn(tokenBroker);
    when(tokenBroker.maxTokenGeneration()).thenReturn(Duration.ofHours(1));
    when(tokenBroker.issuedAtLeeway()).thenReturn(issuedAtLeeway);
  }

  private static void assertIssuedAtLeeway(TokenBrokerFactory factory, Algorithm algorithm) {
    // Far enough from both leeways that the outcome does not depend on the wall clock.
    Instant issuedAt = Instant.now().plus(Duration.ofMinutes(30));
    String token =
        JWT.create()
            .withIssuer("polaris")
            .withSubject("principal")
            .withIssuedAt(issuedAt)
            .withExpiresAt(issuedAt.plus(Duration.ofHours(1)))
            .withClaim("active", true)
            .withClaim("client_id", "test_client_id")
            .withClaim("principalId", 123L)
            .withClaim("scope", "PRINCIPAL_ROLE:TEST")
            .sign(algorithm);

    assertThat(verify(factory, LENIENT_REALM, token))
        .isInstanceOf(TokenVerificationResult.Recognized.class);
    assertThat(verify(factory, STRICT_REALM, token))
        .isInstanceOf(TokenVerificationResult.Invalid.class);
  }

  private static TokenVerificationResult verify(
      TokenBrokerFactory factory, RealmContext realmContext, String token) {
    PolarisCallContext callContext = mock(PolarisCallContext.class);
    when(callContext.getRealmContext()).thenReturn(realmContext);
    return factory.create(mock(PolarisMetaStoreManager.class), callContext).verify(token);
  }
}
