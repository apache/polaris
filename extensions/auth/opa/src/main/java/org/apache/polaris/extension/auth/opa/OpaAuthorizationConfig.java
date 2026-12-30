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
package org.apache.polaris.extension.auth.opa;

import static com.google.common.base.Preconditions.checkArgument;

import com.google.common.base.Strings;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;
import io.smallrye.config.WithDefaults;
import io.smallrye.config.WithParentName;
import io.smallrye.config.WithUnnamedKey;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.polaris.docs.ConfigDocs;
import org.apache.polaris.immutables.PolarisImmutable;

/**
 * Configuration for OPA (Open Policy Agent) authorization.
 *
 * <p>Multiple OPA connections ("tenants") can be configured. The unnamed tenant is configured
 * directly under {@code polaris.authorization.opa.*} and is used by default. Named tenants are
 * configured under {@code polaris.authorization.opa.<tenant-key>.*} and are selected per realm via
 * {@code polaris.authorization.authorizer.<realm>.tenant-key}.
 */
@PolarisImmutable
@ConfigMapping(prefix = "polaris.authorization.opa")
public interface OpaAuthorizationConfig {

  /** Authentication types supported by OPA authorization */
  enum AuthenticationType {
    NONE("none"),
    BEARER("bearer");

    private final String value;

    AuthenticationType(String value) {
      this.value = value;
    }

    public String getValue() {
      return value;
    }
  }

  String DEFAULT_TENANT_KEY = "<default>";

  /**
   * Names that cannot be used as tenant keys, as they collide with the properties of the default
   * tenant.
   */
  Set<String> RESERVED_TENANT_KEYS = Set.of("policy-uri", "context-properties", "auth", "http");

  /** Returns the configuration property prefix of the given tenant. */
  static String propertyPrefix(String tenantKey) {
    return DEFAULT_TENANT_KEY.equals(tenantKey)
        ? "polaris.authorization.opa"
        : "polaris.authorization.opa." + tenantKey;
  }

  @WithParentName
  @WithUnnamedKey(DEFAULT_TENANT_KEY)
  @WithDefaults
  @ConfigDocs.ConfigPropertyName("tenant-key")
  Map<String, OpaAuthorizationTenantConfig> tenants();

  /** Per-tenant OPA connection configuration. */
  @PolarisImmutable
  interface OpaAuthorizationTenantConfig {

    Optional<URI> policyUri();

    /**
     * Operator-defined static properties emitted verbatim in the OPA input under {@code
     * context.properties}. Intended for values that identify the deployment, such as an environment
     * or tier name. These values are visible to OPA and appear in its decision logs; do not use
     * them for credentials.
     */
    Map<String, String> contextProperties();

    AuthenticationConfig auth();

    HttpConfig http();

    /** Validates this tenant's configuration. */
    default void validate(String tenantKey) {
      String prefix = propertyPrefix(tenantKey);
      checkArgument(policyUri().isPresent(), prefix + ".policy-uri must be configured");

      URI uri = policyUri().get();
      String scheme = uri.getScheme();
      checkArgument(
          "http".equalsIgnoreCase(scheme) || "https".equalsIgnoreCase(scheme),
          prefix + ".policy-uri must use http or https scheme, but got: " + scheme);

      auth().validate();
    }
  }

  /** HTTP client configuration for OPA communication. */
  @PolarisImmutable
  interface HttpConfig {
    /**
     * Timeout applied to each HTTP phase (connect, pool lease, response) that does not set its own
     * timeout. Each phase is bounded independently, not the request as a whole.
     */
    @WithDefault("PT2S")
    Duration timeout();

    /**
     * Timeout for establishing the connection to the OPA server. Falls back to {@code timeout} when
     * not set.
     */
    Optional<Duration> connectTimeout();

    /**
     * Timeout for leasing a connection from the pool. Falls back to {@code timeout} when not set.
     */
    Optional<Duration> connectionRequestTimeout();

    /**
     * Timeout for reading the response from the OPA server. Falls back to {@code timeout} when not
     * set.
     */
    Optional<Duration> responseTimeout();

    @WithDefault("true")
    boolean verifySsl();

    Optional<Path> trustStorePath();

    Optional<String> trustStorePassword();
  }

  /** Authentication configuration for OPA communication. */
  @PolarisImmutable
  interface AuthenticationConfig {
    /** Type of authentication */
    @WithDefault("none")
    AuthenticationType type();

    /** Bearer token authentication configuration */
    Optional<BearerTokenConfig> bearer();

    default void validate() {
      switch (type()) {
        case BEARER:
          checkArgument(
              bearer().isPresent(), "Bearer configuration is required when type is 'bearer'");
          bearer().get().validate();
          break;
        case NONE:
          // No authentication - nothing to validate
          break;
        default:
          throw new IllegalArgumentException(
              "Invalid authentication type: " + type() + ". Supported types: 'bearer', 'none'");
      }
    }
  }

  @PolarisImmutable
  interface BearerTokenConfig {
    /** Static bearer token configuration */
    Optional<StaticTokenConfig> staticToken();

    /** File-based bearer token configuration */
    Optional<FileBasedConfig> fileBased();

    default void validate() {
      // Ensure exactly one bearer token configuration is present (mutually exclusive)
      checkArgument(
          staticToken().isPresent() ^ fileBased().isPresent(),
          "Exactly one of 'static-token' or 'file-based' bearer token configuration must be specified");

      // Validate the present configuration
      if (staticToken().isPresent()) {
        staticToken().get().validate();
      } else {
        fileBased().get().validate();
      }
    }

    /** Configuration for static bearer tokens */
    @PolarisImmutable
    interface StaticTokenConfig {
      /** Static bearer token value */
      String value();

      default void validate() {
        checkArgument(
            !Strings.isNullOrEmpty(value()), "Static bearer token value cannot be null or empty");
      }
    }

    /** Configuration for file-based bearer tokens */
    @PolarisImmutable
    interface FileBasedConfig {
      /** Path to file containing bearer token */
      Path path();

      /** How often to refresh file-based bearer tokens (defaults to 5 minutes if not specified) */
      Optional<Duration> refreshInterval();

      /**
       * Whether to automatically detect JWT tokens and use their 'exp' field for refresh timing. If
       * true and the token is a valid JWT with an 'exp' claim, the token will be refreshed based on
       * the expiration time minus the buffer, rather than the fixed refresh interval. Defaults to
       * true if not specified.
       */
      Optional<Boolean> jwtExpirationRefresh();

      /**
       * Buffer time before JWT expiration to refresh the token. Only used when jwtExpirationRefresh
       * is true and the token is a valid JWT. Defaults to 1 minute if not specified.
       */
      Optional<Duration> jwtExpirationBuffer();

      /**
       * How long to wait for the first token load before failing a request. Defaults to 5 seconds.
       */
      Optional<Duration> initialTokenWait();

      /** How long to wait before retrying after a failed token refresh. Defaults to 1 second. */
      Optional<Duration> refreshRetryInterval();

      default void validate() {
        checkArgument(
            refreshInterval().isEmpty() || refreshInterval().get().isPositive(),
            "refreshInterval must be positive");
        checkArgument(
            jwtExpirationBuffer().isEmpty() || jwtExpirationBuffer().get().isPositive(),
            "jwtExpirationBuffer must be positive");
        checkArgument(
            initialTokenWait().isEmpty() || initialTokenWait().get().isPositive(),
            "initialTokenWait must be positive");
        checkArgument(
            refreshRetryInterval().isEmpty() || refreshRetryInterval().get().isPositive(),
            "refreshRetryInterval must be positive");
      }
    }
  }
}
