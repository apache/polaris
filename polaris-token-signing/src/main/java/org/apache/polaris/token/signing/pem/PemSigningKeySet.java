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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.ProviderException;
import java.security.Signature;
import java.security.interfaces.RSAKey;
import java.security.interfaces.RSAPrivateCrtKey;
import java.security.interfaces.RSAPrivateKey;
import java.security.interfaces.RSAPublicKey;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.RSAPublicKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import org.apache.polaris.token.signing.SigningKey;
import org.apache.polaris.token.signing.SigningKeySet;
import org.apache.polaris.token.signing.SigningKeyUnavailableException;
import org.apache.polaris.token.signing.VerificationKey;

/**
 * An immutable snapshot of an RS256 key set. Files are read once at construction. Each operation
 * uses its own JCA signature instance so the handles can be shared across requests.
 */
public final class PemSigningKeySet implements SigningKeySet {
  private static final String JWS_ALGORITHM = "RS256";
  private static final String JCA_ALGORITHM = "SHA256withRSA";

  private final Optional<SigningKey> signer;
  private final Map<String, VerificationKey> verifiers;

  /**
   * Loads an unencrypted PKCS#8 private key and X.509 SubjectPublicKeyInfo public keys. Omit both
   * signing settings for verification only. The active public key is derived from the private key
   * unless supplied explicitly, in which case the two keys must match.
   */
  public PemSigningKeySet(
      Optional<String> activeKeyId,
      Optional<Path> privateKeyFile,
      Map<String, Path> publicKeyFiles) {
    if (activeKeyId.isPresent() != privateKeyFile.isPresent()) {
      throw new IllegalArgumentException("Configure active-key-id and private-key-file together");
    }
    if (activeKeyId.isEmpty() && publicKeyFiles.isEmpty()) {
      throw new IllegalArgumentException("A PEM key set requires at least one key");
    }

    Map<String, VerificationKey> keys = new HashMap<>();
    publicKeyFiles.forEach((id, path) -> keys.put(id, RsaVerifier.load(id, path)));
    if (activeKeyId.isEmpty()) {
      signer = Optional.empty();
    } else {
      String id = activeKeyId.orElseThrow();
      var active = RsaSigner.load(id, privateKeyFile.orElseThrow());
      VerificationKey verifier = keys.computeIfAbsent(id, ignored -> active.deriveVerifier());
      byte[] probe = new byte[0];
      if (!verifier.verify(probe, active.sign(probe))) {
        throw new IllegalArgumentException("Signing key pair does not match for key ID " + id);
      }
      signer = Optional.of(active);
    }
    verifiers = Map.copyOf(keys);
  }

  @Override
  public Optional<SigningKey> activeKey() {
    return signer;
  }

  @Override
  public Optional<VerificationKey> verificationKey(String keyId) {
    return keyId == null ? Optional.empty() : Optional.ofNullable(verifiers.get(keyId));
  }

  private static RuntimeException keyLoadError(String role, String id, Exception cause) {
    String message = "Cannot load RSA " + role + " key with ID '" + id + "'";
    if (cause instanceof ProviderException) {
      return new SigningKeyUnavailableException(message, cause);
    }
    if (cause instanceof IllegalArgumentException) {
      message += ": " + cause.getMessage();
    }
    return new IllegalArgumentException(message, cause);
  }

  private static void validate(String id, RSAKey key) {
    if (id.isBlank()) {
      throw new IllegalArgumentException("Key ID must not be blank");
    }
    if (key.getModulus().bitLength() < 3072) {
      throw new IllegalArgumentException("RSA keys must have at least 3072 bits");
    }
  }

  private static byte[] readPem(Path path, String label) throws IOException {
    String pem = Files.readString(path).strip();
    String begin = "-----BEGIN " + label + "-----";
    String end = "-----END " + label + "-----";
    if (!pem.startsWith(begin) || !pem.endsWith(end)) {
      throw new IllegalArgumentException("Expected PEM " + label + " in " + path);
    }
    String body = pem.substring(begin.length(), pem.length() - end.length());
    return Base64.getDecoder().decode(body.replaceAll("\\s", ""));
  }

  private record RsaSigner(String keyId, RSAPrivateKey key) implements SigningKey {
    private static RsaSigner load(String id, Path path) {
      try {
        byte[] der = readPem(path, "PRIVATE KEY");
        var factory = KeyFactory.getInstance("RSA");
        var key = (RSAPrivateKey) factory.generatePrivate(new PKCS8EncodedKeySpec(der));
        validate(id, key);
        return new RsaSigner(id, key);
      } catch (IOException
          | GeneralSecurityException
          | IllegalArgumentException
          | ProviderException e) {
        throw keyLoadError("signing", id, e);
      }
    }

    private RsaVerifier deriveVerifier() {
      if (!(key instanceof RSAPrivateCrtKey crt)) {
        throw new IllegalArgumentException(
            "Cannot derive the public key for key ID '"
                + keyId
                + "'. Configure public-key-files for this ID.");
      }
      try {
        var spec = new RSAPublicKeySpec(crt.getModulus(), crt.getPublicExponent());
        var factory = KeyFactory.getInstance("RSA");
        return new RsaVerifier(keyId, (RSAPublicKey) factory.generatePublic(spec));
      } catch (GeneralSecurityException | ProviderException e) {
        throw keyLoadError("verification", keyId, e);
      }
    }

    @Override
    public String algorithm() {
      return JWS_ALGORITHM;
    }

    @Override
    public byte[] sign(byte[] message) {
      try {
        Signature signer = Signature.getInstance(JCA_ALGORITHM);
        signer.initSign(key);
        signer.update(message);
        return signer.sign();
      } catch (GeneralSecurityException | ProviderException e) {
        throw new SigningKeyUnavailableException("Cannot sign with key " + keyId, e);
      }
    }

    @Override
    public String toString() {
      return "RsaSigner[keyId=" + keyId + "]";
    }
  }

  private record RsaVerifier(String keyId, RSAPublicKey key) implements VerificationKey {
    private static RsaVerifier load(String id, Path path) {
      try {
        byte[] der = readPem(path, "PUBLIC KEY");
        var factory = KeyFactory.getInstance("RSA");
        var key = (RSAPublicKey) factory.generatePublic(new X509EncodedKeySpec(der));
        validate(id, key);
        return new RsaVerifier(id, key);
      } catch (IOException
          | GeneralSecurityException
          | IllegalArgumentException
          | ProviderException e) {
        throw keyLoadError("verification", id, e);
      }
    }

    @Override
    public String algorithm() {
      return JWS_ALGORITHM;
    }

    @Override
    public boolean verify(byte[] message, byte[] signature) {
      // Some providers throw SignatureException for a malformed RSA signature length.
      if (signature.length != (key.getModulus().bitLength() + 7) / 8) {
        return false;
      }
      try {
        Signature verifier = Signature.getInstance(JCA_ALGORITHM);
        verifier.initVerify(key);
        verifier.update(message);
        return verifier.verify(signature);
      } catch (GeneralSecurityException | ProviderException e) {
        throw new SigningKeyUnavailableException("Cannot verify with key " + keyId, e);
      }
    }
  }
}
