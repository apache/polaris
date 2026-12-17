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

import static org.jose4j.jwe.ContentEncryptionAlgorithmIdentifiers.AES_256_GCM;
import static org.jose4j.jwe.KeyManagementAlgorithmIdentifiers.A256KW;

import com.auth0.jwt.JWT;
import com.auth0.jwt.algorithms.Algorithm;
import com.auth0.jwt.exceptions.JWTVerificationException;
import com.auth0.jwt.interfaces.DecodedJWT;
import io.quarkus.runtime.Startup;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.io.IOException;
import java.nio.file.Files;
import java.security.interfaces.RSAPrivateKey;
import java.security.interfaces.RSAPublicKey;
import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import javax.crypto.SecretKey;
import javax.crypto.spec.SecretKeySpec;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.polaris.core.auth.PolarisPrincipal;
import org.apache.polaris.core.auth.PolarisPrincipalAttributes;
import org.apache.polaris.core.entity.PrincipalEntity;
import org.apache.polaris.core.storage.StagedCredentialDeadlineException;
import org.apache.polaris.service.auth.internal.broker.PemUtils;
import org.jose4j.jwa.AlgorithmConstraints;
import org.jose4j.jwe.JsonWebEncryption;
import org.jose4j.lang.JoseException;
import org.jspecify.annotations.Nullable;

/**
 * Issues and verifies signed, encrypted path assignments independently of catalog authentication.
 */
@Startup
@ApplicationScoped
public class StagedCredentialTokens {
  static final String HEADER_NAME = "X-Polaris-Staging-Token";
  static final String HEADER_CONFIG = "header." + HEADER_NAME;

  private static final String TOKEN_TYPE = "polaris-staged-location+jwt";
  private static final String TOKEN_VERSION = "1";
  private static final String ENCRYPTED_CONTENT_TYPE = "JWT";
  private static final int MAX_TOKEN_LENGTH = 8192;
  // STS requires 15 minutes, plus the vending margin and a second for deadline truncation.
  private static final long MIN_SIGNING_LIFETIME_SECONDS = 906;

  private final Clock clock;
  private final StagedCredentialConfiguration config;
  private final Map<String, Algorithm> verifiers;
  private final @Nullable Algorithm signer;
  private final Map<String, SecretKey> encryptionKeys;

  @Inject
  public StagedCredentialTokens(Clock clock, StagedCredentialConfiguration config) {
    this.clock = clock;
    this.config = config;
    Map<String, Algorithm> verificationKeys = new HashMap<>();
    Map<String, RSAPublicKey> publicKeys = new HashMap<>();
    try {
      for (var entry : config.publicKeyFiles().entrySet()) {
        RSAPublicKey key = (RSAPublicKey) PemUtils.readPublicKeyFromFile(entry.getValue(), "RSA");
        if (entry.getKey().isBlank() || key.getModulus().bitLength() < 2048) {
          throw new IllegalArgumentException(
              "Staged token keys require a key ID and at least 2048 RSA bits");
        }
        publicKeys.put(entry.getKey(), key);
        verificationKeys.put(entry.getKey(), Algorithm.RSA256(key, null));
      }
      verifiers = Map.copyOf(verificationKeys);
      if (config.activeKeyId().isEmpty() && config.privateKeyFile().isEmpty()) {
        signer = null;
      } else {
        RSAPublicKey active =
            config
                .activeKeyId()
                .map(publicKeys::get)
                .orElseThrow(() ->
                    new IllegalArgumentException("The active staged token public key is missing"));
        RSAPrivateKey privateKey =
            (RSAPrivateKey)
                PemUtils.readPrivateKeyFromFile(
                    config
                        .privateKeyFile()
                        .orElseThrow(() ->
                            new IllegalArgumentException(
                                "The staged token private key is missing")),
                    "RSA");
        signer = Algorithm.RSA256(active, privateKey);
        try {
          signer.verify(JWT.decode(JWT.create().sign(signer)));
        } catch (JWTVerificationException e) {
          throw new IllegalArgumentException("The staged token signing key pair does not match", e);
        }
      }
    } catch (IOException e) {
      throw new IllegalArgumentException("Unable to load the staged token keys", e);
    }
    encryptionKeys = loadEncryptionKeys(config);
    if (signer != null || config.activeEncryptionKeyId().isPresent()) {
      if (signer == null
          || config.activeEncryptionKeyId().filter(encryptionKeys::containsKey).isEmpty()) {
        throw new IllegalArgumentException(
            "Staged token issuance requires both an active signing key and an active encryption key");
      }
    }
    if (config.maxTokenLifetime().toSeconds() < 1) {
      throw new IllegalArgumentException("The staged token lifetime must be at least one second");
    }
    if (signer != null && config.maxTokenLifetime().toSeconds() < MIN_SIGNING_LIFETIME_SECONDS) {
      throw new IllegalArgumentException(
          "polaris.staged-credential-refresh.max-token-lifetime must be at least "
              + MIN_SIGNING_LIFETIME_SECONDS
              + " seconds when signing staged S3 tokens");
    }
    if (config.allowedClockSkewSeconds() < 0) {
      throw new IllegalArgumentException("The staged token clock skew must be nonnegative");
    }
  }

  private static Map<String, SecretKey> loadEncryptionKeys(StagedCredentialConfiguration config) {
    Map<String, SecretKey> keys = new HashMap<>();
    try {
      for (var entry : config.encryptionKeyFiles().entrySet()) {
        byte[] key = Files.readAllBytes(entry.getValue());
        if (entry.getKey().isBlank() || key.length != 32) {
          throw new IllegalArgumentException(
              "Staged token encryption keys require a key ID and exactly 32 raw bytes");
        }
        keys.put(entry.getKey(), new SecretKeySpec(key, "AES"));
      }
    } catch (IOException e) {
      throw new IllegalArgumentException("Unable to load the staged token encryption keys", e);
    }
    return Map.copyOf(keys);
  }

  Instant deadline() {
    requireSigner();
    return clock.instant().plus(config.maxTokenLifetime()).truncatedTo(ChronoUnit.SECONDS);
  }

  String issue(Target target, String location, UUID attemptId, Instant deadline) {
    Algorithm signingAlgorithm = requireSigner();
    Instant now = clock.instant();
    if (!now.isBefore(deadline)) {
      throw new StagedCredentialDeadlineException("The staged credential deadline has elapsed");
    }
    if (deadline.isAfter(now.plus(config.maxTokenLifetime()))) {
      throw new IllegalArgumentException(
          "The staged credential deadline exceeds the maximum lifetime");
    }
    String signed =
        JWT.create()
            .withHeader(Map.of("typ", TOKEN_TYPE))
            .withKeyId(config.activeKeyId().orElseThrow())
            .withClaim("version", TOKEN_VERSION)
            .withClaim("realm", target.realm())
            .withClaim("catalog", target.catalog())
            .withClaim("namespace", target.namespace())
            .withClaim("table", target.table())
            .withArrayClaim("actor", target.actor().toArray(String[]::new))
            .withJWTId(attemptId.toString())
            .withClaim("location", location)
            .withIssuedAt(now.truncatedTo(ChronoUnit.SECONDS))
            .withExpiresAt(deadline)
            .sign(signingAlgorithm);
    String encoded = encrypt(signed);
    if (encoded.length() > MAX_TOKEN_LENGTH) {
      throw new UnsupportedOperationException("Staged location token exceeds the maximum length");
    }
    return encoded;
  }

  Grant verify(String encoded, Target target) {
    if (encoded == null || encoded.isBlank() || encoded.length() > MAX_TOKEN_LENGTH) {
      throw invalidToken();
    }
    try {
      DecodedJWT token = JWT.decode(decrypt(encoded));
      Algorithm verifier = token.getKeyId() == null ? null : verifiers.get(token.getKeyId());
      if (verifier == null || !verifier.getName().equals(token.getAlgorithm())) {
        throw invalidToken();
      }
      verifier.verify(token);
      Instant now = clock.instant();
      Instant issued = token.getIssuedAtAsInstant();
      Instant expires = token.getExpiresAtAsInstant();
      String location = token.getClaim("location").asString();
      if (!TOKEN_TYPE.equals(token.getType())
          || !TOKEN_VERSION.equals(token.getClaim("version").asString())
          || issued == null
          || expires == null
          || !expires.isAfter(now)
          || issued.isAfter(now.plusSeconds(config.allowedClockSkewSeconds()))
          || !expires.isAfter(issued)
          || !target.realm().equals(token.getClaim("realm").asString())
          || !Objects.equals(target.catalog(), token.getClaim("catalog").asLong())
          || !Objects.equals(target.namespace(), token.getClaim("namespace").asLong())
          || !target.table().equals(token.getClaim("table").asString())
          || !target.actor().equals(token.getClaim("actor").asList(String.class))
          || token.getId() == null
          || location == null
          || location.isBlank()) {
        throw invalidToken();
      }
      return new Grant(location, UUID.fromString(token.getId()), expires);
    } catch (JoseException
        | JWTVerificationException
        | IllegalArgumentException
        | ClassCastException e) {
      throw invalidToken();
    }
  }

  private String encrypt(String signed) {
    String keyId = config.activeEncryptionKeyId().orElseThrow();
    var jwe = new JsonWebEncryption();
    jwe.setAlgorithmHeaderValue(A256KW);
    jwe.setEncryptionMethodHeaderParameter(AES_256_GCM);
    jwe.setContentTypeHeaderValue(ENCRYPTED_CONTENT_TYPE);
    jwe.setKeyIdHeaderValue(keyId);
    jwe.setKey(encryptionKeys.get(keyId));
    jwe.setPayload(signed);
    try {
      return jwe.getCompactSerialization();
    } catch (JoseException e) {
      throw new IllegalStateException("Unable to encrypt the staged location token", e);
    }
  }

  private String decrypt(String encoded) throws JoseException {
    var jwe = new JsonWebEncryption();
    jwe.setCompactSerialization(encoded);
    String keyId = jwe.getKeyIdHeaderValue();
    SecretKey key = keyId == null ? null : encryptionKeys.get(keyId);
    if (key == null
        || !ENCRYPTED_CONTENT_TYPE.equals(jwe.getContentTypeHeaderValue())
        || jwe.getObjectHeader("zip") != null) {
      throw invalidToken();
    }
    jwe.setAlgorithmConstraints(
        new AlgorithmConstraints(AlgorithmConstraints.ConstraintType.PERMIT, A256KW));
    jwe.setContentEncryptionAlgorithmConstraints(
        new AlgorithmConstraints(AlgorithmConstraints.ConstraintType.PERMIT, AES_256_GCM));
    jwe.setKey(key);
    return jwe.getPayload();
  }

  private Algorithm requireSigner() {
    if (signer == null) {
      throw new UnsupportedOperationException("Staged credential token issuance is not configured");
    }
    return signer;
  }

  static Optional<List<String>> actor(PolarisPrincipal principal) {
    PrincipalEntity entity =
        principal.getAttributes().get(PolarisPrincipalAttributes.PRINCIPAL_ENTITY_ATTRIBUTE_KEY);
    if (entity != null) {
      return Optional.of(List.of("principal", Long.toString(entity.getId())));
    }
    String rawToken = principal.getAttributes().get(PolarisPrincipalAttributes.JWT_ATTRIBUTE_KEY);
    if (rawToken != null
        && Boolean.TRUE.equals(
            principal
                .getAttributes()
                .get(PolarisPrincipalAttributes.EXTERNAL_PRINCIPAL_ATTRIBUTE_KEY))) {
      // Authentication has already verified the JWT in the current request context.
      DecodedJWT jwt = JWT.decode(rawToken);
      if (jwt.getIssuer() != null
          && !jwt.getIssuer().isBlank()
          && jwt.getSubject() != null
          && !jwt.getSubject().isBlank()) {
        return Optional.of(List.of("oidc", jwt.getIssuer(), jwt.getSubject()));
      }
    }
    return Optional.empty();
  }

  private static ForbiddenException invalidToken() {
    return new ForbiddenException("Invalid or expired staged location token");
  }

  record Target(String realm, long catalog, long namespace, String table, List<String> actor) {}

  record Grant(String location, UUID attemptId, Instant deadline) {}
}
