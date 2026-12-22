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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.auth0.jwt.JWT;
import com.auth0.jwt.algorithms.Algorithm;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.security.interfaces.RSAPrivateKey;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.polaris.service.auth.internal.broker.PemUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class StagedCredentialTokensTest {
  @TempDir Path tempDir;

  @Test
  void testSigningKeyPairValidatedOnStartup() throws Exception {
    var first = signingConfiguration("a", Map.of());
    var second = signingConfiguration("b", Map.of());
    var mismatched =
        configuration("a", second.privateKeyFile().orElseThrow(), first.publicKeyFiles());
    assertThatThrownBy(() -> new StagedCredentialTokens(Clock.systemUTC(), mismatched))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("signing key pair does not match");
  }

  @Test
  void testRequiresSupportedTokenVersion() throws Exception {
    var config = signingConfiguration("a", Map.of());
    var tokens = new StagedCredentialTokens(Clock.systemUTC(), config);
    var target =
        new StagedCredentialTokens.Target("realm", 1, 2, "table", List.of("principal", "3"));
    String location = "s3://bucket/namespace/table";
    UUID attemptId = UUID.randomUUID();
    Instant deadline = tokens.deadline();
    var issued = JWT.decode(tokens.issue(target, location, attemptId, deadline));
    assertThat(issued.getClaim("version").asString()).isEqualTo("1");

    var signingKey =
        (RSAPrivateKey)
            PemUtils.readPrivateKeyFromFile(config.privateKeyFile().orElseThrow(), "RSA");
    var signer = Algorithm.RSA256(null, signingKey);
    var token =
        JWT.create()
            .withHeader(Map.of("typ", issued.getType()))
            .withKeyId(issued.getKeyId())
            .withClaim("realm", target.realm())
            .withClaim("catalog", target.catalog())
            .withClaim("namespace", target.namespace())
            .withClaim("table", target.table())
            .withArrayClaim("actor", target.actor().toArray(String[]::new))
            .withJWTId(attemptId.toString())
            .withClaim("location", location)
            .withIssuedAt(issued.getIssuedAtAsInstant())
            .withExpiresAt(deadline);

    assertThatThrownBy(() -> tokens.verify(token.sign(signer), target))
        .isInstanceOf(ForbiddenException.class);
    assertThatThrownBy(() -> tokens.verify(token.withClaim("version", "2").sign(signer), target))
        .isInstanceOf(ForbiddenException.class);
    assertThat(tokens.verify(token.withClaim("version", "1").sign(signer), target))
        .isEqualTo(new StagedCredentialTokens.Grant(location, attemptId, deadline));
  }

  @Test
  void testAllowsUpToFiveSecondsOfIssuedAtClockSkew() throws Exception {
    var config = signingConfiguration("a", Map.of());
    var clock = Clock.fixed(Instant.parse("2026-01-01T00:00:00Z"), ZoneOffset.UTC);
    var issuer = new StagedCredentialTokens(clock, config);
    var target =
        new StagedCredentialTokens.Target("realm", 1, 2, "table", List.of("principal", "3"));
    String location = "s3://bucket/namespace/table";
    String token = issuer.issue(target, location, UUID.randomUUID(), issuer.deadline());

    var fiveSecondsBehind =
        new StagedCredentialTokens(Clock.offset(clock, Duration.ofSeconds(-5)), config);
    var sixSecondsBehind =
        new StagedCredentialTokens(Clock.offset(clock, Duration.ofSeconds(-6)), config);
    assertThat(fiveSecondsBehind.verify(token, target).location()).isEqualTo(location);
    assertThatThrownBy(() -> sixSecondsBehind.verify(token, target))
        .isInstanceOf(ForbiddenException.class);
  }

  @Test
  void testRotationPreservesOutstandingTokensAndRejectsExpiry() throws Exception {
    var first = signingConfiguration("a", Map.of());
    var second = signingConfiguration("b", first.publicKeyFiles());
    var old =
        new StagedCredentialTokens(
            Clock.systemUTC(),
            configuration("a", first.privateKeyFile().orElseThrow(), second.publicKeyFiles()));
    var current = new StagedCredentialTokens(Clock.systemUTC(), second);
    var target =
        new StagedCredentialTokens.Target("realm", 1, 2, "table", List.of("principal", "3"));
    UUID attemptId = UUID.randomUUID();
    Instant deadline = old.deadline();
    String location = "s3://bucket/namespace/table";
    String oldToken = old.issue(target, location, attemptId, deadline);
    assertThat(current.verify(oldToken, target))
        .isEqualTo(new StagedCredentialTokens.Grant(location, attemptId, deadline));
    assertThat(old.verify(current.issue(target, location, attemptId, deadline), target).location())
        .isEqualTo(location);
    var differentRealm =
        new StagedCredentialTokens.Target(
            "other-realm", target.catalog(), target.namespace(), target.table(), target.actor());
    var differentActor =
        new StagedCredentialTokens.Target(
            target.realm(),
            target.catalog(),
            target.namespace(),
            target.table(),
            List.of("principal", "4"));
    assertThatThrownBy(() -> current.verify(oldToken, differentRealm))
        .isInstanceOf(ForbiddenException.class);
    assertThatThrownBy(() -> current.verify(oldToken, differentActor))
        .isInstanceOf(ForbiddenException.class);
    assertThatThrownBy(() -> old.issue(target, location.repeat(1000), attemptId, deadline))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("maximum length");
    assertThatThrownBy(
            () -> old.issue(target, location, attemptId, deadline.plus(Duration.ofHours(1))))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("exceeds the maximum lifetime");

    var retired =
        new StagedCredentialTokens(
            Clock.systemUTC(),
            configuration(
                "b",
                second.privateKeyFile().orElseThrow(),
                Map.of("b", second.publicKeyFiles().get("b"))));
    assertThatThrownBy(() -> retired.verify(oldToken, target))
        .isInstanceOf(ForbiddenException.class);

    var sameIdDifferentKey =
        new StagedCredentialTokens(
            Clock.systemUTC(),
            configuration(
                "a",
                second.privateKeyFile().orElseThrow(),
                Map.of("a", second.publicKeyFiles().get("b"))));
    assertThatThrownBy(() -> sameIdDifferentKey.verify(oldToken, target))
        .isInstanceOf(ForbiddenException.class);

    var expired =
        new StagedCredentialTokens(Clock.offset(Clock.systemUTC(), Duration.ofHours(25)), second);
    assertThatThrownBy(() -> expired.verify(oldToken, target))
        .isInstanceOf(ForbiddenException.class);
  }

  private StagedCredentialConfiguration signingConfiguration(String id, Map<String, Path> otherKeys)
      throws Exception {
    var generator = KeyPairGenerator.getInstance("RSA");
    generator.initialize(2048);
    var pair = generator.generateKeyPair();
    Path privateKey = tempDir.resolve(id + ".pk8");
    Path publicKey = tempDir.resolve(id + ".pub");
    writePem(privateKey, "PRIVATE KEY", pair.getPrivate().getEncoded());
    writePem(publicKey, "PUBLIC KEY", pair.getPublic().getEncoded());
    var keys = new HashMap<>(otherKeys);
    keys.put(id, publicKey);
    return configuration(id, privateKey, Map.copyOf(keys));
  }

  private static StagedCredentialConfiguration configuration(
      String id, Path privateKey, Map<String, Path> publicKeys) {
    StagedCredentialConfiguration config = mock(StagedCredentialConfiguration.class);
    when(config.activeKeyId()).thenReturn(Optional.of(id));
    when(config.privateKeyFile()).thenReturn(Optional.of(privateKey));
    when(config.publicKeyFiles()).thenReturn(publicKeys);
    when(config.maxTokenLifetime()).thenReturn(Duration.ofHours(24));
    return config;
  }

  private static void writePem(Path file, String type, byte[] key) throws Exception {
    Files.writeString(
        file,
        "-----BEGIN "
            + type
            + "-----\n"
            + Base64.getMimeEncoder(64, new byte[] {'\n'}).encodeToString(key)
            + "\n-----END "
            + type
            + "-----\n");
  }
}
