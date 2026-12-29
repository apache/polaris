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
package org.apache.polaris.token.signing.pem;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.Signature;
import java.security.SignatureException;
import java.security.spec.InvalidKeySpecException;
import java.util.Map;
import java.util.Optional;
import java.util.stream.IntStream;
import org.apache.polaris.token.signing.SigningKeyUnavailableException;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class PemSigningKeySetTest {
  private static final byte[] MESSAGE = "header.payload".getBytes(UTF_8);
  private static PemTestKeys first;
  private static PemTestKeys second;

  @BeforeAll
  static void generateKeys(@TempDir Path directory) throws Exception {
    first = PemTestKeys.generate(directory, 3072);
    second = PemTestKeys.generate(directory, 3072);
  }

  @Test
  void replicasVerifyEachOthersSignaturesDuringRotation() {
    var both = Map.of("v1", first.publicKeyFile(), "v2", second.publicKeyFile());
    var old = new PemSigningKeySet(Optional.of("v1"), Optional.of(first.privateKeyFile()), both);
    var current =
        new PemSigningKeySet(Optional.of("v2"), Optional.of(second.privateKeyFile()), both);
    var previous = old.activeKey().orElseThrow();
    var next = current.activeKey().orElseThrow();
    assertThat(previous.keyId()).isEqualTo("v1");
    assertThat(next.keyId()).isEqualTo("v2");
    assertThat(next.algorithm()).isEqualTo("RS256");

    var verifier = current.verificationKey(previous.keyId()).orElseThrow();
    assertThat(verifier.keyId()).isEqualTo(previous.keyId());
    assertThat(verifier.algorithm()).isEqualTo(previous.algorithm());
    assertThat(verifier.verify(MESSAGE, previous.sign(MESSAGE))).isTrue();
    assertThat(old.verificationKey(next.keyId()).orElseThrow().verify(MESSAGE, next.sign(MESSAGE)))
        .isTrue();

    var retired =
        new PemSigningKeySet(
            Optional.of("v2"),
            Optional.of(second.privateKeyFile()),
            Map.of("v2", second.publicKeyFile()));
    assertThat(retired.verificationKey("v1")).isEmpty();
  }

  @Test
  void missingKeyIdDoesNotFallBackToTheActiveKey() {
    var set =
        new PemSigningKeySet(
            Optional.of("v1"),
            Optional.of(first.privateKeyFile()),
            Map.of("v1", first.publicKeyFile()));

    assertThat(set.verificationKey(null)).isEmpty();
  }

  @Test
  void separatesSigningAndVerificationAndTreatsIdsAsOpaque() {
    String id = "keys/one.v1";
    var issuing =
        new PemSigningKeySet(Optional.of(id), Optional.of(first.privateKeyFile()), Map.of());
    var verifying = verificationOnly(id, first.publicKeyFile());
    assertThat(issuing.verificationKey(id)).isEmpty();
    assertThat(verifying.activeKey()).isEmpty();
    assertThat(verifying.verificationKey("one.v1")).isEmpty();
    assertThat(verifying.verificationKey("keys/ONE.v1")).isEmpty();

    byte[] signature = issuing.activeKey().orElseThrow().sign(MESSAGE);
    var verifier = verifying.verificationKey(id).orElseThrow();
    assertThat(verifier.verify(MESSAGE, signature)).isTrue();
    assertThat(verifier.verify(new byte[] {1}, signature)).isFalse();
    assertThat(verifier.verify(MESSAGE, new byte[1])).isFalse();
    var other = verificationOnly(id, second.publicKeyFile());
    assertThat(other.verificationKey(id).orElseThrow().verify(MESSAGE, signature)).isFalse();
    signature[0] ^= 1;
    assertThat(verifier.verify(MESSAGE, signature)).isFalse();
  }

  @Test
  void reportsProviderFailureDuringVerification() throws Exception {
    var issuing =
        new PemSigningKeySet(Optional.of("v1"), Optional.of(first.privateKeyFile()), Map.of());
    byte[] signature = issuing.activeKey().orElseThrow().sign(MESSAGE);
    var verifier =
        verificationOnly("v1", first.publicKeyFile()).verificationKey("v1").orElseThrow();
    var failure = new SignatureException("Verification unavailable");
    var engine = mock(Signature.class);
    when(engine.verify(signature)).thenThrow(failure);

    try (var signatures = mockStatic(Signature.class)) {
      signatures.when(() -> Signature.getInstance("SHA256withRSA")).thenReturn(engine);
      assertThatThrownBy(() -> verifier.verify(MESSAGE, signature))
          .isInstanceOf(SigningKeyUnavailableException.class)
          .hasCause(failure);
    }
  }

  @Test
  void checksSigningAtStartupEvenWithoutAPublicKey() throws Exception {
    var failure = new SignatureException("Signing unavailable");
    var engine = mock(Signature.class);
    when(engine.sign()).thenThrow(failure);

    try (var signatures = mockStatic(Signature.class)) {
      signatures.when(() -> Signature.getInstance("SHA256withRSA")).thenReturn(engine);
      assertThatThrownBy(() ->
              new PemSigningKeySet(
                  Optional.of("v1"), Optional.of(first.privateKeyFile()), Map.of()))
          .isInstanceOf(SigningKeyUnavailableException.class)
          .hasCause(failure);
    }
  }

  @Test
  void concurrentOperationsUseTheStartupSnapshot(@TempDir Path directory) throws Exception {
    var privateFile = Files.copy(first.privateKeyFile(), directory.resolve("private.pem"));
    var publicFile = Files.copy(first.publicKeyFile(), directory.resolve("public.pem"));
    var set =
        new PemSigningKeySet(Optional.of("id"), Optional.of(privateFile), Map.of("id", publicFile));
    Files.delete(privateFile);
    Files.delete(publicFile);

    IntStream.range(0, 32)
        .parallel()
        .forEach(i -> {
          byte[] message = Integer.toString(i).getBytes(UTF_8);
          byte[] signature = set.activeKey().orElseThrow().sign(message);
          assertThat(set.verificationKey("id").orElseThrow().verify(message, signature)).isTrue();
        });
  }

  @Test
  void rejectsIncompleteSigningSettingsAndEmptySets() {
    var verification = Map.of("id", first.publicKeyFile());
    assertThatThrownBy(
            () -> new PemSigningKeySet(Optional.of("id"), Optional.empty(), verification))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("private-key-file");
    assertThatThrownBy(() ->
            new PemSigningKeySet(
                Optional.empty(), Optional.of(first.privateKeyFile()), verification))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("active-key-id");
    assertThatThrownBy(() -> new PemSigningKeySet(Optional.empty(), Optional.empty(), Map.of()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("at least one key");
  }

  @Test
  void signsWithTheActiveKeyWhileVerifyingOnlyOlderKeys() {
    var set =
        new PemSigningKeySet(
            Optional.of("v2"),
            Optional.of(second.privateKeyFile()),
            Map.of("v1", first.publicKeyFile()));

    var signer = set.activeKey().orElseThrow();
    assertThat(signer.keyId()).isEqualTo("v2");
    assertThat(set.verificationKey("v2")).isEmpty();
    assertThat(set.verificationKey("v1")).isPresent();
    var external = verificationOnly("v2", second.publicKeyFile());
    byte[] signature = signer.sign(MESSAGE);
    assertThat(external.verificationKey("v2").orElseThrow().verify(MESSAGE, signature)).isTrue();
  }

  @Test
  void rejectsMismatchedActivePublicKey() {
    assertThatThrownBy(() ->
            new PemSigningKeySet(
                Optional.of("v2"),
                Optional.of(second.privateKeyFile()),
                Map.of("v2", first.publicKeyFile())))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("does not match");
  }

  @Test
  void rejectsShortKeysInEitherRole(@TempDir Path directory) throws Exception {
    var small = PemTestKeys.generate(directory, 2048);
    assertThatThrownBy(() -> verificationOnly("v1", small.publicKeyFile()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("3072");
    assertThatThrownBy(() ->
            new PemSigningKeySet(Optional.of("v1"), Optional.of(small.privateKeyFile()), Map.of()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("3072");
  }

  @ParameterizedTest
  @ValueSource(strings = {"", " "})
  void rejectsBlankIds(String id) {
    assertThatThrownBy(() -> verificationOnly(id, first.publicKeyFile()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Key ID");
  }

  @Test
  void rejectsMissingAndInvalidPemFiles(@TempDir Path directory) throws Exception {
    Path file = directory.resolve("public.pem");
    assertThatThrownBy(() -> verificationOnly("v1", file))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("verification key with ID 'v1'")
        .hasCauseInstanceOf(IOException.class);
    assertThatThrownBy(() -> verificationOnly("v1", first.privateKeyFile()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("PUBLIC KEY");
    Files.writeString(file, "-----BEGIN PUBLIC KEY-----\ninvalid!\n-----END PUBLIC KEY-----");
    assertThatThrownBy(() -> verificationOnly("v1", file))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("verification key with ID 'v1'")
        .hasMessageNotContaining("invalid!");
  }

  @Test
  void identifiesInvalidSigningKeyWithoutPrintingItsContents(@TempDir Path directory)
      throws IOException {
    Path file = directory.resolve("private.pem");
    Files.writeString(file, "-----BEGIN PRIVATE KEY-----\nAQIDBA==\n-----END PRIVATE KEY-----");
    assertThatThrownBy(() -> new PemSigningKeySet(Optional.of("v2"), Optional.of(file), Map.of()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("signing key with ID 'v2'")
        .hasMessageNotContaining("AQIDBA==")
        .hasCauseInstanceOf(InvalidKeySpecException.class);
  }

  private static PemSigningKeySet verificationOnly(String id, Path publicKeyFile) {
    return new PemSigningKeySet(Optional.empty(), Optional.empty(), Map.of(id, publicKeyFile));
  }
}
