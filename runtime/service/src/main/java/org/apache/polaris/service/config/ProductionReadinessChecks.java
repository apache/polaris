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
package org.apache.polaris.service.config;

import static java.lang.String.format;

import com.fasterxml.jackson.databind.json.JsonMapper;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.event.Startup;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.Produces;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import org.apache.polaris.core.config.FeatureConfiguration;
import org.apache.polaris.core.config.ProductionReadinessCheck;
import org.apache.polaris.core.config.ProductionReadinessCheck.Error;
import org.apache.polaris.core.credentials.connection.ConnectionCredentialVendor;
import org.apache.polaris.core.persistence.MetaStoreManagerFactory;
import org.apache.polaris.core.storage.aws.S3CredentialVendingMechanism;
import org.apache.polaris.service.auth.AuthenticationConfiguration;
import org.apache.polaris.service.auth.AuthenticationRealmConfiguration.TokenBrokerConfiguration.RSAKeyPairConfiguration;
import org.apache.polaris.service.auth.AuthenticationRealmConfiguration.TokenBrokerConfiguration.SymmetricKeyConfiguration;
import org.apache.polaris.service.auth.AuthenticationType;
import org.apache.polaris.service.auth.CredentialMode;
import org.apache.polaris.service.auth.external.OidcConfiguration;
import org.apache.polaris.service.authz.AuthorizationConfiguration;
import org.apache.polaris.service.catalog.validation.IcebergPropertiesValidation;
import org.apache.polaris.service.context.DefaultRealmContextResolver;
import org.apache.polaris.service.context.RealmContextResolver;
import org.apache.polaris.service.context.TestRealmContextResolver;
import org.apache.polaris.service.credentials.connection.AuthType;
import org.apache.polaris.service.metrics.MetricsConfiguration;
import org.apache.polaris.service.persistence.InMemoryPolarisMetaStoreManagerFactory;
import org.apache.polaris.service.storage.S3CredentialVendingMechanisms;
import org.eclipse.microprofile.config.Config;
import org.eclipse.microprofile.config.ConfigValue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.event.Level;

@ApplicationScoped
public class ProductionReadinessChecks {

  private static final Logger LOGGER = LoggerFactory.getLogger(ProductionReadinessChecks.class);

  private static final String REFLECTION_FREE_SERIALIZERS_PROPERTY =
      "quarkus.rest.jackson.optimization.enable-reflection-free-serializers";

  /**
   * Key of the deprecated {@code ADD_TRAILING_SLASH_TO_LOCATION} feature flag, kept only to warn
   * operators whose configuration still sets it.
   */
  private static final String ADD_TRAILING_SLASH_TO_LOCATION_KEY = "ADD_TRAILING_SLASH_TO_LOCATION";

  /**
   * A warning sign ⚠ {@code 26A0} with variant selector {@code FE0F}. The sign is preceded by a
   * null character {@code 0000} to ensure that the warning sign is displayed correctly regardless
   * of the log pattern (some log patterns seem to interfere with non-ASCII characters).
   */
  private static final String WARNING_SIGN_UTF_8 = "\u0000\u26A0\uFE0F";

  private static final String SEVERE_SIGN_UTF_8 = "\u0000\uD83D\uDED1";

  /** A simple warning sign displayed when the character set is not UTF-8. */
  private static final String WARNING_SIGN_PLAIN = "!!!";

  private static final String SEVERE_SIGN_PLAIN = "***STOP***";

  public void warnOnFailedChecks(
      @Observes Startup event,
      Instance<ProductionReadinessCheck> checks,
      ReadinessConfiguration config) {
    List<Error> errors = checks.stream().flatMap(check -> check.getErrors().stream()).toList();
    if (!errors.isEmpty()) {
      var utf8 = Charset.defaultCharset().equals(StandardCharsets.UTF_8);
      var warning = utf8 ? WARNING_SIGN_UTF_8 : WARNING_SIGN_PLAIN;
      var severe = utf8 ? SEVERE_SIGN_UTF_8 : SEVERE_SIGN_PLAIN;
      var hasSevere = errors.stream().anyMatch(Error::severe);
      LOGGER
          .makeLoggingEventBuilder(hasSevere ? Level.ERROR : Level.WARN)
          .log(
              "{} Production readiness checks failed! Check the warnings below.",
              hasSevere ? severe : warning);
      errors.forEach(error ->
          LOGGER
              .makeLoggingEventBuilder(error.severe() ? Level.ERROR : Level.WARN)
              .log(
                  "- {} {} Offending configuration option: '{}'.",
                  error.severe() ? severe : warning,
                  error.message(),
                  error.offendingProperty()));
      LOGGER
          .makeLoggingEventBuilder(hasSevere ? Level.ERROR : Level.WARN)
          .log(
              "Refer to https://polaris.apache.org/in-dev/unreleased/configuration/configuring-polaris-for-production/ for more information.");

      if (hasSevere) {
        if (!config.ignoreSevereIssues()) {
          throw new IllegalStateException(
              "Severe production readiness issues detected, startup aborted!");
        }
        LOGGER.warn(
            "{} severe production readiness issues detected, but user explicitly requested startup by setting "
                + "polaris.readiness.ignore-severe-issues=true and accepts the risk of denial-of-service, "
                + "data-loss, corruption and others !",
            severe);
      }
    }
  }

  @Produces
  public ProductionReadinessCheck checkUserPrincipalMetricTag(MetricsConfiguration config) {
    if (config.userPrincipalTag().enableInApiMetrics()) {
      return ProductionReadinessCheck.of(
          Error.of(
              "Metrics configuration includes user principal name and this could have security implications.",
              "polaris.metrics.user-principal-tag.enable-in-api-metrics"));
    }
    return ProductionReadinessCheck.OK;
  }

  @Produces
  public ProductionReadinessCheck checkUserPrincipalAndRealmIdMetricTags(
      MetricsConfiguration config) {
    if (config.userPrincipalTag().enableInApiMetrics()
        && config.realmIdTag().enableInApiMetrics()) {
      return ProductionReadinessCheck.of(
          Error.of(
              "Metrics configuration includes both user principal name and realm id in tags and this could have performance implications.",
              "polaris.metrics.user-principal-tag.enable-in-api-metrics"));
    }
    return ProductionReadinessCheck.OK;
  }

  @Produces
  public ProductionReadinessCheck checkTokenBrokers(AuthenticationConfiguration configuration) {
    List<ProductionReadinessCheck.Error> errors = new ArrayList<>();
    configuration
        .realms()
        .forEach((realm, config) -> {
          if (config.type() != AuthenticationType.EXTERNAL) {
            if (config.tokenBroker().type().equals("rsa-key-pair")) {
              if (config
                  .tokenBroker()
                  .rsaKeyPair()
                  .map(RSAKeyPairConfiguration::publicKeyFile)
                  .isEmpty()) {
                errors.add(
                    Error.of(
                        "A public key file wasn't provided and will be generated.",
                        "polaris.authentication.%stoken-broker.rsa-key-pair.public-key-file"
                            .formatted(authRealmSegment(realm))));
              }
              if (config
                  .tokenBroker()
                  .rsaKeyPair()
                  .map(RSAKeyPairConfiguration::privateKeyFile)
                  .isEmpty()) {
                errors.add(
                    Error.of(
                        "A private key file wasn't provided and will be generated.",
                        "polaris.authentication.%stoken-broker.rsa-key-pair.private-key-file"
                            .formatted(authRealmSegment(realm))));
              }
            }
            if (config.tokenBroker().type().equals("symmetric-key")) {
              if (config
                  .tokenBroker()
                  .symmetricKey()
                  .flatMap(SymmetricKeyConfiguration::secret)
                  .isPresent()) {
                errors.add(
                    Error.of(
                        "A symmetric key secret was provided through configuration rather than through a secret file.",
                        "polaris.authentication.%stoken-broker.symmetric-key.secret"
                            .formatted(authRealmSegment(realm))));
              }
            }
          }
        });
    return ProductionReadinessCheck.of(errors);
  }

  @Produces
  public ProductionReadinessCheck checkExternalPrincipals(
      AuthenticationConfiguration configuration) {
    List<ProductionReadinessCheck.Error> errors = new ArrayList<>();
    configuration
        .realms()
        .forEach((realm, config) -> {
          if (config.credentialMode() == CredentialMode.EXTERNAL
              && config.type() == AuthenticationType.INTERNAL) {
            errors.add(
                Error.ofSevere(
                    "Setting principal mode to EXTERNAL when the authentication type is INTERNAL is not allowed.",
                    "polaris.authentication.%scredential-mode".formatted(authRealmSegment(realm))));
          }
        });
    return ProductionReadinessCheck.of(errors);
  }

  @Produces
  public ProductionReadinessCheck checkExternalPrincipalsAuthorizer(
      AuthenticationConfiguration authenticationConfiguration,
      AuthorizationConfiguration authorizationConfiguration) {
    List<ProductionReadinessCheck.Error> errors = new ArrayList<>();
    AuthorizationConfiguration.AuthorizerConfiguration authorizerConfiguration =
        authorizationConfiguration.authorizer();
    Set<String> realms = new TreeSet<>(authenticationConfiguration.realms().keySet());
    realms.addAll(authorizerConfiguration.realms().keySet());
    for (String realm : realms) {
      if (authenticationConfiguration.forRealm(realm).credentialMode() == CredentialMode.EXTERNAL
          && authorizerConfiguration.forRealm(realm).effectiveType().equals("internal")) {
        errors.add(
            Error.ofSevere(
                "Setting principal mode to EXTERNAL when the authorizer is the default (internal) is not allowed.",
                "polaris.authentication.%scredential-mode".formatted(authRealmSegment(realm))));
      }
    }
    return ProductionReadinessCheck.of(errors);
  }

  @Produces
  public ProductionReadinessCheck checkOidcPrincipalMapping(
      AuthenticationConfiguration authConfig, OidcConfiguration oidcConfig) {
    // Only validate OIDC claim mapping when at least one realm actually uses OIDC (i.e. auth type
    // is EXTERNAL or MIXED). A purely INTERNAL realm never activates the OIDC augmentor.
    boolean anyOidc =
        authConfig.realms().values().stream()
            .anyMatch(r ->
                r.type() == AuthenticationType.EXTERNAL || r.type() == AuthenticationType.MIXED);
    if (!anyOidc) {
      return ProductionReadinessCheck.OK;
    }
    boolean anyExternal =
        authConfig.realms().values().stream()
            .anyMatch(r ->
                (r.type() == AuthenticationType.EXTERNAL || r.type() == AuthenticationType.MIXED)
                    && r.credentialMode() == CredentialMode.EXTERNAL);
    boolean anyInternal =
        authConfig.realms().values().stream()
            .anyMatch(r ->
                (r.type() == AuthenticationType.EXTERNAL || r.type() == AuthenticationType.MIXED)
                    && r.credentialMode() != CredentialMode.EXTERNAL);
    List<ProductionReadinessCheck.Error> errors = new ArrayList<>();
    oidcConfig
        .tenants()
        .forEach((tenantId, tenant) -> {
          if (!"default".equals(tenant.principalMapper().type())) {
            return;
          }
          var pm = tenant.principalMapper();
          String propPrefix = oidcTenantPropPrefix(tenantId);
          // Named tenants are only activated at runtime by the tenant resolver; a named tenant
          // that is never resolved is harmless. Downgrade its findings to warnings so that a
          // partially-configured named tenant does not block startup.
          boolean isDefault = OidcConfiguration.DEFAULT_TENANT_KEY.equals(tenantId);
          if (anyExternal) {
            if (pm.nameClaimPath().isEmpty()) {
              errors.add(
                  isDefault
                      ? Error.ofSevere(
                          "name-claim-path must be configured when credential-mode is EXTERNAL,"
                              + " since external principals are identified exclusively by name.",
                          propPrefix + ".name-claim-path")
                      : Error.of(
                          "name-claim-path should be configured when credential-mode is EXTERNAL,"
                              + " since external principals are identified exclusively by name."
                              + " Requests resolved to this tenant will be rejected.",
                          propPrefix + ".name-claim-path"));
            }
            if (pm.idClaimPath().isPresent()) {
              errors.add(
                  Error.of(
                      "id-claim-path is ignored when credential-mode is EXTERNAL and should be"
                          + " removed to avoid confusion.",
                      propPrefix + ".id-claim-path"));
            }
          }
          if (anyInternal) {
            if (pm.nameClaimPath().isEmpty() && pm.idClaimPath().isEmpty()) {
              errors.add(
                  isDefault
                      ? Error.ofSevere(
                          "Either name-claim-path or id-claim-path must be configured so that"
                              + " internal principals can be resolved.",
                          propPrefix + ".name-claim-path")
                      : Error.of(
                          "Either name-claim-path or id-claim-path should be configured so that"
                              + " internal principals can be resolved."
                              + " Requests resolved to this tenant will be rejected.",
                          propPrefix + ".name-claim-path"));
            }
          }
        });
    return ProductionReadinessCheck.of(errors);
  }

  private static String oidcTenantPropPrefix(String tenantId) {
    return OidcConfiguration.DEFAULT_TENANT_KEY.equals(tenantId)
        ? "polaris.oidc.principal-mapper"
        : "polaris.oidc." + tenantId + ".principal-mapper";
  }

  @Produces
  public ProductionReadinessCheck checkMetastore(MetaStoreManagerFactory factory) {
    if (factory instanceof InMemoryPolarisMetaStoreManagerFactory) {
      return ProductionReadinessCheck.of(
          Error.of(
              "The current metastore is intended for tests only.", "polaris.persistence.type"));
    }
    return ProductionReadinessCheck.OK;
  }

  @Produces
  public ProductionReadinessCheck checkRealmResolver(Config config, RealmContextResolver resolver) {
    if (resolver instanceof TestRealmContextResolver) {
      return ProductionReadinessCheck.of(
          Error.of(
              "The current realm context resolver is intended for tests only.",
              "polaris.realm-context.type"));
    }
    if (resolver instanceof DefaultRealmContextResolver) {
      ConfigValue configValue = config.getConfigValue("polaris.realm-context.require-header");
      boolean userProvided =
          configValue.getSourceOrdinal() > 250; // ordinal for application.properties in classpath
      if ("false".equals(configValue.getValue()) && !userProvided) {
        return ProductionReadinessCheck.of(
            Error.of(
                "The realm context resolver is configured to map requests without a realm header to the default realm.",
                "polaris.realm-context.require-header"));
      }
    }
    return ProductionReadinessCheck.OK;
  }

  @Produces
  public ProductionReadinessCheck checkReflectionFreeSerializers(Config config) {
    ConfigValue configValue = config.getConfigValue(REFLECTION_FREE_SERIALIZERS_PROPERTY);
    if (Boolean.parseBoolean(configValue.getValue())) {
      return ProductionReadinessCheck.of(
          Error.ofSevere(
              "Quarkus REST Jackson reflection-free serializers must be disabled because Polaris REST JSON handling relies on registered ObjectMapper customizations for Iceberg request and response models.",
              REFLECTION_FREE_SERIALIZERS_PROPERTY));
    }
    return ProductionReadinessCheck.OK;
  }

  private static String authRealmSegment(String realm) {
    return realm.equals(AuthenticationConfiguration.DEFAULT_REALM_KEY) ? "" : realm + ".";
  }

  @Produces
  public ProductionReadinessCheck checkInsecureStorageSettings(
      FeaturesConfiguration featureConfiguration) {
    var insecure = FeatureConfiguration.ALLOW_INSECURE_STORAGE_TYPES;

    var errors = new ArrayList<Error>();
    if (Boolean.parseBoolean(featureConfiguration.defaults().get(insecure.key()))) {
      errors.add(
          Error.ofSevere(
              "Must not enable a configuration that exposes known and severe security risks: "
                  + insecure.description(),
              format("polaris.features.\"%s\"", insecure.key())));
    }

    featureConfiguration
        .realmOverrides()
        .forEach((realmId, overrides) -> {
          if (Boolean.parseBoolean(overrides.overrides().get(insecure.key()))) {
            errors.add(
                Error.ofSevere(
                    "Must not enable a configuration that exposes known and severe security risks: "
                        + insecure.description(),
                    format(
                        "polaris.features.realm-overrides.\"%s\".overrides.\"%s\"",
                        realmId, insecure.key())));
          }
        });

    var storageTypes = FeatureConfiguration.SUPPORTED_CATALOG_STORAGE_TYPES;
    var mapper = JsonMapper.builder().build();
    var defaults = featureConfiguration.parseDefaults(mapper);
    var realmOverrides = featureConfiguration.parseRealmOverrides(mapper);
    @SuppressWarnings("unchecked")
    var supported = (List<String>) defaults.getOrDefault(storageTypes.key(), List.of());
    supported.stream()
        .filter(n -> !IcebergPropertiesValidation.safeStorageType(n))
        .forEach(t ->
            errors.add(
                Error.ofSevere(
                    format(
                        "The storage type '%s' is considered insecure and exposes the service to severe security risks!",
                        t),
                    format("polaris.features.\"%s\"", storageTypes.key()))));
    realmOverrides.forEach((realmId, overrides) -> {
      @SuppressWarnings("unchecked")
      var s = (List<String>) overrides.getOrDefault(storageTypes.key(), List.of());
      s.stream()
          .filter(n -> !IcebergPropertiesValidation.safeStorageType(n))
          .forEach(t ->
              errors.add(
                  Error.ofSevere(
                      format(
                          "The storage type '%s' is considered insecure and exposes the service to severe security risks!",
                          t),
                      format(
                          "polaris.features.realm-overrides.\"%s\".overrides.\"%s\"",
                          realmId, storageTypes.key()))));
    });
    return errors.isEmpty()
        ? ProductionReadinessCheck.OK
        : ProductionReadinessCheck.of(errors.toArray(new Error[0]));
  }

  /**
   * Every explicit name in {@code SUPPORTED_S3_CREDENTIAL_VENDING_MECHANISMS}, in the defaults (or
   * the flag's code default when the defaults do not set it) and in each realm override, must be
   * installed in this server. A server without an {@code STS} mechanism is a severe issue, because
   * every catalog that leaves {@code credentialVendingMechanism} empty selects it. A
   * listed-but-uninstalled mechanism is not severe: the mechanism is refused at catalog create and
   * update, and whenever a credential is vended for a catalog that selects it. Apart from a missing
   * {@code STS}, only the registry's own constructor (a bean with no {@code @Identifier}, or two
   * beans sharing one) aborts startup.
   */
  @Produces
  public ProductionReadinessCheck checkS3CredentialVendingMechanisms(
      FeaturesConfiguration featureConfiguration, S3CredentialVendingMechanisms mechanisms) {
    var flag = FeatureConfiguration.SUPPORTED_S3_CREDENTIAL_VENDING_MECHANISMS;
    var mapper = JsonMapper.builder().build();
    var errors = new ArrayList<Error>();
    if (!mechanisms.isAvailable(S3CredentialVendingMechanism.STS)) {
      errors.add(
          Error.ofSevere(
              format(
                  "No S3 credential vending mechanism carries the STS identifier; catalogs "
                      + "that leave credentialVendingMechanism empty cannot vend credentials. "
                      + "Available: %s",
                  mechanisms.availableIds()),
              "S3CredentialVendingMechanism @Identifier(\"STS\")"));
    }
    @SuppressWarnings("unchecked")
    var defaults =
        (List<String>)
            featureConfiguration
                .parseDefaults(mapper)
                .getOrDefault(flag.key(), flag.defaultValue());
    defaults.forEach(name ->
        checkMechanismAvailable(
            name, format("polaris.features.\"%s\"", flag.key()), mechanisms, errors));
    featureConfiguration
        .parseRealmOverrides(mapper)
        .forEach((realmId, overrides) -> {
          @SuppressWarnings("unchecked")
          var names = (List<String>) overrides.getOrDefault(flag.key(), List.of());
          names.forEach(name ->
              checkMechanismAvailable(
                  name,
                  format(
                      "polaris.features.realm-overrides.\"%s\".overrides.\"%s\"",
                      realmId, flag.key()),
                  mechanisms,
                  errors));
        });
    return errors.isEmpty()
        ? ProductionReadinessCheck.OK
        : ProductionReadinessCheck.of(errors.toArray(new Error[0]));
  }

  private static void checkMechanismAvailable(
      String name,
      String offendingProperty,
      S3CredentialVendingMechanisms mechanisms,
      List<Error> errors) {
    if (!mechanisms.isAvailable(name)) {
      List<String> available = new ArrayList<>(mechanisms.availableIds());
      errors.add(
          Error.of(
              format(
                  "S3 credential vending mechanism '%s' listed in %s is not available in this "
                      + "server; catalogs that select it are refused at use. Available: %s",
                  name, offendingProperty, available),
              offendingProperty));
    }
  }

  @Produces
  public ProductionReadinessCheck checkCatalogConfigAuthorization(
      FeaturesConfiguration featureConfiguration,
      AuthorizationConfiguration authorizationConfiguration) {
    AuthorizationConfiguration.AuthorizerConfiguration authorizerConfiguration =
        authorizationConfiguration.authorizer();
    if (authorizerConfiguration.realms().values().stream()
        .noneMatch(realmConfig -> realmConfig.effectiveType().equals("internal"))) {
      return ProductionReadinessCheck.OK;
    }
    var flag = FeatureConfiguration.ENFORCE_CATALOG_CONFIG_AUTHORIZATION;
    var message =
        "ENFORCE_CATALOG_CONFIG_AUTHORIZATION is disabled. Iceberg REST GET /v1/config is not "
            + "authorization-gated. Consider granting CATALOG_READ_CONFIG to the roles that "
            + "need access to catalogs and then enabling this flag. CATALOG_READ_CONFIG is "
            + "subsumed by many stronger permissions at the catalog level, but not at entity levels.";
    var errors = new ArrayList<Error>();
    // Absent or false → warn (default is false). Explicit true → no warning for defaults.
    if (!Boolean.parseBoolean(featureConfiguration.defaults().get(flag.key()))) {
      errors.add(Error.of(message, format("polaris.features.\"%s\"", flag.key())));
    }
    featureConfiguration
        .realmOverrides()
        .forEach((realmId, overrides) -> {
          String value = overrides.overrides().get(flag.key());
          if (value != null
              && !Boolean.parseBoolean(value)
              && authorizerConfiguration.forRealm(realmId).effectiveType().equals("internal")) {
            errors.add(
                Error.of(
                    message,
                    format(
                        "polaris.features.realm-overrides.\"%s\".overrides.\"%s\"",
                        realmId, flag.key())));
          }
        });
    return errors.isEmpty()
        ? ProductionReadinessCheck.OK
        : ProductionReadinessCheck.of(errors.toArray(new Error[0]));
  }

  @Produces
  public ProductionReadinessCheck checkSkipCredentialSubscopingIndirection(
      FeaturesConfiguration featureConfiguration) {
    var flag = FeatureConfiguration.SKIP_CREDENTIAL_SUBSCOPING_INDIRECTION;
    var message =
        "SKIP_CREDENTIAL_SUBSCOPING_INDIRECTION is enabled. This flag is test/dev-only and returns "
            + "the Polaris server's ambient credentials to every client, breaking defense-in-depth. "
            + "For S3-compatible storage without STS, set stsUnavailable: true on the storage "
            + "config instead.";
    var errors = new ArrayList<Error>();
    if (Boolean.parseBoolean(featureConfiguration.defaults().get(flag.key()))) {
      errors.add(Error.of(message, format("polaris.features.\"%s\"", flag.key())));
    }
    featureConfiguration
        .realmOverrides()
        .forEach((realmId, overrides) -> {
          if (Boolean.parseBoolean(overrides.overrides().get(flag.key()))) {
            errors.add(
                Error.of(
                    message,
                    format(
                        "polaris.features.realm-overrides.\"%s\".overrides.\"%s\"",
                        realmId, flag.key())));
          }
        });
    return errors.isEmpty()
        ? ProductionReadinessCheck.OK
        : ProductionReadinessCheck.of(errors.toArray(new Error[0]));
  }

  /**
   * {@link org.apache.polaris.core.storage.cache.StorageCredentialCache} treats an out-of-range
   * {@code STORAGE_CREDENTIAL_REFRESH_BUFFER_SECONDS} as a non-fatal misconfiguration: it logs a
   * warning and falls back to the default half-lifetime behavior rather than failing a live
   * credential request over an operator's typo. This check instead surfaces the same problem at
   * startup, loudly, before any request is affected.
   */
  @Produces
  public ProductionReadinessCheck checkStorageCredentialRefreshBuffer(
      FeaturesConfiguration featureConfiguration) {
    var bufferFlag = FeatureConfiguration.STORAGE_CREDENTIAL_REFRESH_BUFFER_SECONDS;
    var durationFlag = FeatureConfiguration.STORAGE_CREDENTIAL_DURATION_SECONDS;
    var message =
        format(
            "%s must be >= 0 and less than %s. The invalid value is ignored at runtime and the "
                + "default half-lifetime behavior is used instead.",
            bufferFlag.key(), durationFlag.key());
    var errors = new ArrayList<Error>();

    int defaultDuration =
        parseIntOrDefault(
            featureConfiguration.defaults().get(durationFlag.key()), durationFlag.defaultValue());
    int defaultBuffer =
        parseIntOrDefault(
            featureConfiguration.defaults().get(bufferFlag.key()), bufferFlag.defaultValue());
    if (defaultBuffer < 0 || defaultBuffer >= defaultDuration) {
      errors.add(Error.of(message, format("polaris.features.\"%s\"", bufferFlag.key())));
    }

    featureConfiguration
        .realmOverrides()
        .forEach((realmId, overrides) -> {
          String bufferOverride = overrides.overrides().get(bufferFlag.key());
          if (bufferOverride == null) {
            return;
          }
          int buffer = Integer.parseInt(bufferOverride);
          int duration =
              parseIntOrDefault(overrides.overrides().get(durationFlag.key()), defaultDuration);
          if (buffer < 0 || buffer >= duration) {
            errors.add(
                Error.of(
                    message,
                    format(
                        "polaris.features.realm-overrides.\"%s\".overrides.\"%s\"",
                        realmId, bufferFlag.key())));
          }
        });

    return errors.isEmpty()
        ? ProductionReadinessCheck.OK
        : ProductionReadinessCheck.of(errors.toArray(new Error[0]));
  }

  private static int parseIntOrDefault(String value, int defaultValue) {
    return value == null ? defaultValue : Integer.parseInt(value);
  }

  @Produces
  public ProductionReadinessCheck checkOverlappingSiblingCheckSettings(
      FeaturesConfiguration featureConfiguration) {
    var optimizedSiblingCheck = FeatureConfiguration.OPTIMIZED_SIBLING_CHECK;
    var allowOverlap = FeatureConfiguration.ALLOW_OPTIMIZED_SIBLING_CHECK;
    var defaults = featureConfiguration.defaults();
    var errors = new ArrayList<Error>();
    if (Boolean.parseBoolean(defaults.get(optimizedSiblingCheck.key()))
        && !Boolean.parseBoolean(defaults.get(allowOverlap.key()))) {
      errors.add(
          Error.ofSevere(
              "This setting should be used with care and only enabled in new realms. Enabling it in previously used realms and may lead to incorrect behavior, due to missing data for location_without_scheme column. Set the ALLOW_OPTIMIZED_SIBLING_CHECK flag to acknowledge this warning and enable Polaris to start.",
              format("polaris.features.\"%s\"", optimizedSiblingCheck.key())));
    }

    // A realm runs with the override when it has one and with the default otherwise, so judge
    // each realm by its effective values rather than by the override map alone. A realm that
    // overrides neither flag runs with the defaults, which are already checked above.
    featureConfiguration
        .realmOverrides()
        .forEach((realmId, realmOverrides) -> {
          var overrides = realmOverrides.overrides();
          if (!overrides.containsKey(optimizedSiblingCheck.key())
              && !overrides.containsKey(allowOverlap.key())) {
            return;
          }
          boolean realmOptimized =
              Boolean.parseBoolean(
                  overrides.getOrDefault(
                      optimizedSiblingCheck.key(), defaults.get(optimizedSiblingCheck.key())));
          boolean realmAllowed =
              Boolean.parseBoolean(
                  overrides.getOrDefault(allowOverlap.key(), defaults.get(allowOverlap.key())));
          if (realmOptimized && !realmAllowed) {
            errors.add(
                Error.ofSevere(
                    "This setting should be used with care and only enabled in new realms. Enabling it in previously used realms and may lead to incorrect behavior, due to missing data for location_without_scheme column. Set the ALLOW_OPTIMIZED_SIBLING_CHECK flag to acknowledge this warning and enable Polaris to start.",
                    format(
                        "polaris.features.realm-overrides.\"%s\".overrides.\"%s\"",
                        realmId, optimizedSiblingCheck.key())));
          }
        });
    return errors.isEmpty()
        ? ProductionReadinessCheck.OK
        : ProductionReadinessCheck.of(errors.toArray(new Error[0]));
  }

  @Produces
  public ProductionReadinessCheck checkAddTrailingSlashToLocation(
      FeaturesConfiguration featureConfiguration) {
    var message =
        "ADD_TRAILING_SLASH_TO_LOCATION is deprecated and ignored. Polaris always adds a "
            + "trailing slash to table and namespace base locations. Remove this setting.";
    var errors = new ArrayList<Error>();
    if ("false"
        .equalsIgnoreCase(
            featureConfiguration.defaults().get(ADD_TRAILING_SLASH_TO_LOCATION_KEY))) {
      errors.add(
          Error.of(message, format("polaris.features.\"%s\"", ADD_TRAILING_SLASH_TO_LOCATION_KEY)));
    }
    featureConfiguration
        .realmOverrides()
        .forEach((realmId, overrides) -> {
          if ("false"
              .equalsIgnoreCase(overrides.overrides().get(ADD_TRAILING_SLASH_TO_LOCATION_KEY))) {
            errors.add(
                Error.of(
                    message,
                    format(
                        "polaris.features.realm-overrides.\"%s\".overrides.\"%s\"",
                        realmId, ADD_TRAILING_SLASH_TO_LOCATION_KEY)));
          }
        });
    return errors.isEmpty()
        ? ProductionReadinessCheck.OK
        : ProductionReadinessCheck.of(errors.toArray(new Error[0]));
  }

  @Produces
  public ProductionReadinessCheck checkGcsPrincipalAttribution(
      FeaturesConfiguration featureConfiguration) {
    var enabled = FeatureConfiguration.GCS_PRINCIPAL_ATTRIBUTION_ENABLED;
    var audience = FeatureConfiguration.GCS_PRINCIPAL_ATTRIBUTION_WIF_AUDIENCE;
    var issuer = FeatureConfiguration.GCS_PRINCIPAL_ATTRIBUTION_TOKEN_ISSUER;
    var keyFile = FeatureConfiguration.GCS_PRINCIPAL_ATTRIBUTION_SIGNING_KEY_FILE;

    var defaults = featureConfiguration.defaults();
    var errors = new ArrayList<Error>();

    boolean defaultEnabled = Boolean.parseBoolean(defaults.get(enabled.key()));
    String defaultAudience = defaults.getOrDefault(audience.key(), "");
    String defaultIssuer = defaults.getOrDefault(issuer.key(), "");
    String defaultKeyFile = defaults.getOrDefault(keyFile.key(), "");

    if (defaultEnabled) {
      if (defaultAudience.isEmpty()) {
        errors.add(
            Error.of(
                "GCS_PRINCIPAL_ATTRIBUTION_ENABLED is true but GCS_PRINCIPAL_ATTRIBUTION_WIF_AUDIENCE is not set.",
                format("polaris.features.\"%s\"", audience.key())));
      }
      if (defaultIssuer.isEmpty()) {
        errors.add(
            Error.of(
                "GCS_PRINCIPAL_ATTRIBUTION_ENABLED is true but GCS_PRINCIPAL_ATTRIBUTION_TOKEN_ISSUER is not set.",
                format("polaris.features.\"%s\"", issuer.key())));
      }
      if (defaultKeyFile.isEmpty()) {
        errors.add(
            Error.of(
                "GCS_PRINCIPAL_ATTRIBUTION_ENABLED is true but GCS_PRINCIPAL_ATTRIBUTION_SIGNING_KEY_FILE is not set.",
                format("polaris.features.\"%s\"", keyFile.key())));
      }
    }

    featureConfiguration
        .realmOverrides()
        .forEach((realmId, realmOverrides) -> {
          var overrides = realmOverrides.overrides();
          boolean realmEnabled =
              Boolean.parseBoolean(
                  overrides.containsKey(enabled.key())
                      ? overrides.get(enabled.key())
                      : defaults.get(enabled.key()));
          if (!realmEnabled) {
            return;
          }
          String effectiveAudience =
              overrides.containsKey(audience.key())
                  ? overrides.get(audience.key())
                  : defaultAudience;
          String effectiveIssuer =
              overrides.containsKey(issuer.key()) ? overrides.get(issuer.key()) : defaultIssuer;
          String effectiveKeyFile =
              overrides.containsKey(keyFile.key()) ? overrides.get(keyFile.key()) : defaultKeyFile;
          if (effectiveAudience.isEmpty()) {
            errors.add(
                Error.of(
                    "GCS_PRINCIPAL_ATTRIBUTION_ENABLED is true but GCS_PRINCIPAL_ATTRIBUTION_WIF_AUDIENCE is not set.",
                    format(
                        "polaris.features.realm-overrides.\"%s\".overrides.\"%s\"",
                        realmId, audience.key())));
          }
          if (effectiveIssuer.isEmpty()) {
            errors.add(
                Error.of(
                    "GCS_PRINCIPAL_ATTRIBUTION_ENABLED is true but GCS_PRINCIPAL_ATTRIBUTION_TOKEN_ISSUER is not set.",
                    format(
                        "polaris.features.realm-overrides.\"%s\".overrides.\"%s\"",
                        realmId, issuer.key())));
          }
          if (effectiveKeyFile.isEmpty()) {
            errors.add(
                Error.of(
                    "GCS_PRINCIPAL_ATTRIBUTION_ENABLED is true but GCS_PRINCIPAL_ATTRIBUTION_SIGNING_KEY_FILE is not set.",
                    format(
                        "polaris.features.realm-overrides.\"%s\".overrides.\"%s\"",
                        realmId, keyFile.key())));
          }
        });

    return errors.isEmpty()
        ? ProductionReadinessCheck.OK
        : ProductionReadinessCheck.of(errors.toArray(new Error[0]));
  }

  @Produces
  @SuppressWarnings("unchecked")
  public ProductionReadinessCheck checkConnectionCredentialVendors(
      @Any Instance<ConnectionCredentialVendor> credentialVendors,
      FeaturesConfiguration featureConfiguration) {
    var mapper = JsonMapper.builder().build();
    var defaults = featureConfiguration.parseDefaults(mapper);
    var realmOverrides = featureConfiguration.parseRealmOverrides(mapper);

    var federationKey = FeatureConfiguration.ENABLE_CATALOG_FEDERATION.key();
    var authTypesKey = FeatureConfiguration.SUPPORTED_EXTERNAL_CATALOG_AUTHENTICATION_TYPES.key();
    var federationEnabled =
        Boolean.parseBoolean(defaults.getOrDefault(federationKey, false).toString());
    var defaultAuthTypes = (List<String>) defaults.getOrDefault(authTypesKey, List.of());

    var allAuthTypes = new java.util.HashSet<String>();
    if (federationEnabled) allAuthTypes.addAll(defaultAuthTypes);

    realmOverrides.forEach((id, overrides) -> {
      if (Boolean.parseBoolean(
          overrides.getOrDefault(federationKey, federationEnabled).toString())) {
        allAuthTypes.addAll(
            (List<String>)
                (overrides.containsKey(authTypesKey)
                    ? overrides.get(authTypesKey)
                    : defaultAuthTypes));
      }
    });

    var errors = new ArrayList<Error>();
    for (var name : allAuthTypes) {
      try {
        var type = org.apache.polaris.core.connection.AuthenticationType.valueOf(name);
        if (credentialVendors.select(AuthType.Literal.of(type)).isUnsatisfied()) {
          errors.add(
              Error.ofSevere(
                  format(
                      "Catalog federation is enabled but no ConnectionCredentialVendor found for "
                          + "authentication type '%s'. External catalog connections using this "
                          + "authentication type will fail.",
                      type),
                  format("polaris.features.\"%s\"", authTypesKey)));
        }
      } catch (IllegalArgumentException e) {
        errors.add(
            Error.ofSevere(
                format(
                    "Invalid authentication type '%s' in SUPPORTED_EXTERNAL_CATALOG_AUTHENTICATION_TYPES "
                        + "configuration.",
                    name),
                format("polaris.features.\"%s\"", authTypesKey)));
      }
    }

    return errors.isEmpty()
        ? ProductionReadinessCheck.OK
        : ProductionReadinessCheck.of(errors.toArray(new Error[0]));
  }
}
