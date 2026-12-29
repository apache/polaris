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
package org.apache.polaris.service.token.signing;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mockStatic;

import com.auth0.jwt.JWT;
import com.auth0.jwt.algorithms.Algorithm;
import io.smallrye.config.PropertiesConfigSource;
import io.smallrye.config.SmallRyeConfigBuilder;
import java.nio.file.Path;
import java.security.ProviderException;
import java.security.Signature;
import java.util.Base64;
import java.util.Map;
import org.apache.polaris.token.signing.SigningKeySets;
import org.apache.polaris.token.signing.SigningKeyUnavailableException;
import org.apache.polaris.token.signing.pem.PemTestKeys;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ConfiguredSigningKeySetsTest {
  private static final String PREFIX = "polaris.token-signing.key-sets.";

  @Test
  void loadsIndependentSetsWithTheSameOpaqueId(@TempDir Path directory) throws Exception {
    var first = PemTestKeys.generate(directory, 3072);
    var second = PemTestKeys.generate(directory, 3072);
    String id = "keys/one.v1";
    String publicKey = ".pem.public-key-files.\"" + id + "\"";
    var sets =
        configured(
            Map.of(
                PREFIX + "one.type",
                "pem",
                PREFIX + "one.pem.active-key-id",
                id,
                PREFIX + "one.pem.private-key-file",
                first.privateKeyFile().toString(),
                PREFIX + "one" + publicKey,
                first.publicKeyFile().toString(),
                PREFIX + "two.type",
                "pem",
                PREFIX + "two" + publicKey,
                second.publicKeyFile().toString()));

    var signing = sets.get("one").activeKey().orElseThrow();
    assertThat(sets.get("two").activeKey()).isEmpty();
    var encoder = Base64.getUrlEncoder().withoutPadding();
    String header = "{\"alg\":\"" + signing.algorithm() + "\",\"kid\":\"" + signing.keyId() + "\"}";
    String input =
        encoder.encodeToString(header.getBytes(US_ASCII))
            + "."
            + encoder.encodeToString("{\"sub\":\"test\"}".getBytes(US_ASCII));
    byte[] bytes = input.getBytes(US_ASCII);
    byte[] signature = signing.sign(bytes);
    var token =
        JWT.require(Algorithm.RSA256(first.publicKey(), null))
            .build()
            .verify(input + "." + encoder.encodeToString(signature));
    assertThat(token.getKeyId()).isEqualTo(id);
    assertThat(token.getSubject()).isEqualTo("test");
    assertThat(sets.get("one").verificationKey(id).orElseThrow().verify(bytes, signature)).isTrue();
    assertThat(sets.get("two").verificationKey(id).orElseThrow().verify(bytes, signature))
        .isFalse();
  }

  @Test
  void identifiesTheSetAndFailedVerificationKeyAtStartup(@TempDir Path directory) throws Exception {
    var valid = PemTestKeys.generate(directory, 3072);
    var properties =
        Map.of(
            PREFIX + "staging.type", "pem",
            PREFIX + "staging.pem.public-key-files.v1", valid.publicKeyFile().toString(),
            PREFIX + "staging.pem.public-key-files.v2",
                directory.resolve("missing.pem").toString());

    assertThatThrownBy(() -> configured(properties))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(PREFIX + "staging")
        .hasMessageContaining("verification key with ID 'v2'");
  }

  @Test
  void identifiesTheSetWhenTheStartupProbeFails(@TempDir Path directory) throws Exception {
    var keys = PemTestKeys.generate(directory, 3072);
    var properties =
        Map.of(
            PREFIX + "one.type", "pem",
            PREFIX + "one.pem.active-key-id", "v1",
            PREFIX + "one.pem.private-key-file", keys.privateKeyFile().toString());
    var failure = new ProviderException("Signing unavailable");

    try (var signatures = mockStatic(Signature.class)) {
      signatures.when(() -> Signature.getInstance("SHA256withRSA")).thenThrow(failure);
      assertThatThrownBy(() -> configured(properties))
          .isInstanceOf(SigningKeyUnavailableException.class)
          .hasMessageContaining(PREFIX + "one")
          .hasMessageContaining("Cannot sign with key v1")
          .hasRootCause(failure);
    }
  }

  @Test
  void rejectsUnsupportedProviderAtStartup() {
    assertThatThrownBy(() -> configured(Map.of(PREFIX + "one.type", "unknown")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("unknown")
        .hasMessageContaining("one");
  }

  @Test
  void rejectsIncompleteSetAtStartup() {
    assertThatThrownBy(() ->
            configured(Map.of(PREFIX + "one.type", "pem", PREFIX + "one.pem.active-key-id", "id")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(PREFIX + "one")
        .hasMessageContaining("private-key-file");
  }

  private static SigningKeySets configured(Map<String, String> properties) {
    var config =
        new SmallRyeConfigBuilder()
            .withMapping(TokenSigningConfiguration.class)
            .withSources(new PropertiesConfigSource(properties, "test", 100))
            .build()
            .getConfigMapping(TokenSigningConfiguration.class);
    return new ConfiguredSigningKeySets(config);
  }
}
