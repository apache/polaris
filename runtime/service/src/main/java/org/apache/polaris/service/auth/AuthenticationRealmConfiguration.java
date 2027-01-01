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
package org.apache.polaris.service.auth;

import io.smallrye.config.WithDefault;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Optional;
import org.apache.polaris.service.auth.internal.broker.TokenBrokerFactory;
import org.apache.polaris.service.catalog.api.IcebergRestOAuth2ApiService;

public interface AuthenticationRealmConfiguration {

  /** The type of authentication to use. */
  @WithDefault("internal")
  AuthenticationType type();

  /**
   * The credential mode to use. Valid values are {@code INTERNAL} and {@code EXTERNAL}.
   *
   * <p>Internal mode is the default. When internal mode is used, callers must have a corresponding
   * principal in the Polaris metastore, which serves as the authoritative source of truth for
   * principals, roles, and grants.
   *
   * <p>When external mode is used, callers are authenticated entirely from the presented
   * credentials and are not required to have a corresponding entity in the Polaris metastore. Note
   * that when the presented credentials were issued by Polaris itself, a backing principal entity
   * is always required, regardless of the credential mode.
   *
   * <p>External credential mode is only meaningful when an external IDP is used, that is, when the
   * {@linkplain #type() authentication type} is {@link AuthenticationType#EXTERNAL} or {@link
   * AuthenticationType#MIXED}. Also, this mode is not compatible with the default, built-in Polaris
   * authorizer; an external authorizer (e.g., OPA or Ranger) must be configured.
   */
  @WithDefault("internal")
  CredentialMode credentialMode();

  /**
   * The configuration for the authenticator. The authenticator is responsible for validating token
   * credentials and mapping those credentials to an existing principal and validated principal
   * roles.
   */
  AuthenticatorConfiguration authenticator();

  interface AuthenticatorConfiguration {

    /** The type of the identity provider. Must be a registered {@link Authenticator} identifier. */
    @WithDefault("default")
    String type();
  }

  /**
   * The configuration for the OAuth2 service that delivers OAuth2 tokens. Only relevant when using
   * internal authentication (using Polaris as the authorization server).
   */
  TokenServiceConfiguration tokenService();

  interface TokenServiceConfiguration {
    /**
     * The type of the OAuth2 service. Must be a registered {@link IcebergRestOAuth2ApiService}
     * identifier.
     */
    @WithDefault("default")
    String type();
  }

  /**
   * The configuration for the token broker factory. Token brokers are used by both the
   * authenticator and the token service. Only relevant when using internal authentication (using
   * Polaris as the authorization server).
   */
  TokenBrokerConfiguration tokenBroker();

  interface TokenBrokerConfiguration {

    /** The maximum token duration. */
    @WithDefault("PT1H")
    Duration maxTokenGeneration();

    /**
     * How far the {@code iat} (issued at) claim of a token may be ahead of the clock of the node
     * that verifies it. A token minted by one Polaris node and immediately presented to another
     * node whose clock is slightly behind would otherwise be rejected. Fractions of a second are
     * ignored, because {@code iat} has second granularity. Set to {@code PT0S} to disable the
     * leeway. Token expiry is always enforced without leeway.
     */
    @WithDefault("PT5S")
    Duration issuedAtLeeway();

    /**
     * The type of the token broker factory. Must be a registered {@link TokenBrokerFactory}
     * identifier.
     */
    @WithDefault("rsa-key-pair")
    String type();

    /** Configuration for the rsa-key-pair token broker factory. */
    Optional<RSAKeyPairConfiguration> rsaKeyPair();

    /** Configuration for the symmetric-key token broker factory. */
    Optional<SymmetricKeyConfiguration> symmetricKey();

    interface RSAKeyPairConfiguration {

      /** The path to the public key file. */
      Path publicKeyFile();

      /** The path to the private key file. */
      Path privateKeyFile();
    }

    interface SymmetricKeyConfiguration {

      /**
       * The secret to use for both signing and verifying signatures. Either this option of {@link
       * #file()} must be provided.
       */
      Optional<String> secret();

      /**
       * The file to read the secret from. Either this option of {@link #secret()} must be provided.
       */
      Optional<Path> file();
    }
  }
}
