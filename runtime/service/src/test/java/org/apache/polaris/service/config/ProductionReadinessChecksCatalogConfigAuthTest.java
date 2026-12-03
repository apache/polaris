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

import static org.apache.polaris.service.authz.AuthorizationConfiguration.AuthorizerConfiguration.DEFAULT_REALM_KEY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.polaris.core.config.FeatureConfiguration;
import org.apache.polaris.core.config.ProductionReadinessCheck;
import org.apache.polaris.core.config.RealmConfigurationSource;
import org.apache.polaris.service.authz.AuthorizationConfiguration;
import org.apache.polaris.service.authz.AuthorizationRealmConfiguration;
import org.apache.polaris.service.context.RealmContextConfiguration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class ProductionReadinessChecksCatalogConfigAuthTest {

  private static final String FLAG_KEY =
      FeatureConfiguration.ENFORCE_CATALOG_CONFIG_AUTHORIZATION.key();

  private ProductionReadinessChecks checks;

  @BeforeEach
  void setUp() {
    checks = new ProductionReadinessChecks();
  }

  @Test
  void flagUnsetReturnsWarning() {
    FeaturesConfiguration config = mockConfig(Map.of(), Map.of());

    ProductionReadinessCheck result =
        checks.checkCatalogConfigAuthorization(
            configurationSource(config), configuredRealms(config), authorizationConfig("internal"));

    assertThat(result.ready()).isFalse();
    assertThat(result.getErrors())
        .singleElement()
        .satisfies(error -> {
          assertThat(error.offendingProperty()).contains(FLAG_KEY);
          assertThat(error.severe()).isFalse();
        });
  }

  @Test
  void flagExplicitlyTrueReturnsOk() {
    FeaturesConfiguration config = mockConfig(Map.of(FLAG_KEY, "true"), Map.of());

    ProductionReadinessCheck result =
        checks.checkCatalogConfigAuthorization(
            configurationSource(config), configuredRealms(config), authorizationConfig("internal"));

    assertThat(result.ready()).isTrue();
  }

  @Test
  void flagEnabledInConfigurationSourceReturnsOk() {
    // The check asks the configuration source the runtime uses, not the raw feature configuration.
    RealmConfigurationSource source = (realmContext, name) -> FLAG_KEY.equals(name) ? true : null;

    ProductionReadinessCheck result =
        checks.checkCatalogConfigAuthorization(
            source, realms("realm1"), authorizationConfig("internal"));

    assertThat(result.ready()).isTrue();
  }

  @Test
  void flagExplicitlyFalseReturnsWarning() {
    FeaturesConfiguration config = mockConfig(Map.of(FLAG_KEY, "false"), Map.of());

    ProductionReadinessCheck result =
        checks.checkCatalogConfigAuthorization(
            configurationSource(config), configuredRealms(config), authorizationConfig("internal"));

    assertThat(result.ready()).isFalse();
    assertThat(result.getErrors()).hasSize(1);
  }

  @Test
  void realmOverrideFalseReturnsWarning() {
    FeaturesConfiguration config =
        mockConfig(
            Map.of(FLAG_KEY, "true"),
            Map.of("test-realm", mockRealmOverrides(Map.of(FLAG_KEY, "false"))));

    ProductionReadinessCheck result =
        checks.checkCatalogConfigAuthorization(
            configurationSource(config), configuredRealms(config), authorizationConfig("internal"));

    assertThat(result.ready()).isFalse();
    assertThat(result.getErrors())
        .singleElement()
        .satisfies(error -> {
          assertThat(error.message()).startsWith("Realm 'test-realm': ");
          assertThat(error.offendingProperty()).isEqualTo("polaris.features.\"" + FLAG_KEY + "\"");
        });
  }

  @ParameterizedTest
  @ValueSource(strings = {"opa", "ranger", "custom"})
  void nonInternalAuthorizerReturnsOk(String type) {
    RealmConfigurationSource source = mock(RealmConfigurationSource.class);
    RealmContextConfiguration realms = realms("realm1");

    ProductionReadinessCheck result =
        checks.checkCatalogConfigAuthorization(source, realms, authorizationConfig(type));

    assertThat(result.ready()).isTrue();
    verifyNoInteractions(source, realms);
  }

  @Test
  void realmOverrideFalseWithNonInternalRealmAuthorizerReturnsOk() {
    FeaturesConfiguration config =
        mockConfig(
            Map.of(FLAG_KEY, "true"),
            Map.of("opa-realm", mockRealmOverrides(Map.of(FLAG_KEY, "false"))));

    ProductionReadinessCheck result =
        checks.checkCatalogConfigAuthorization(
            configurationSource(config),
            configuredRealms(config),
            authorizationConfig(Map.of(DEFAULT_REALM_KEY, "internal", "opa-realm", "opa")));

    assertThat(result.ready()).isTrue();
  }

  @Test
  void flagUnsetWithInternalAuthorizerInOneRealmReturnsWarning() {
    FeaturesConfiguration config = mockConfig(Map.of(), Map.of());

    ProductionReadinessCheck result =
        checks.checkCatalogConfigAuthorization(
            configurationSource(config),
            realms("realm0", "realm1"),
            authorizationConfig(Map.of(DEFAULT_REALM_KEY, "opa", "realm1", "internal")));

    // Only realm1 uses the internal authorizer, so only realm1 is reported.
    assertThat(result.getErrors())
        .singleElement()
        .satisfies(error -> assertThat(error.message()).startsWith("Realm 'realm1': "));
  }

  private static AuthorizationConfiguration authorizationConfig(String type) {
    return authorizationConfig(Map.of(DEFAULT_REALM_KEY, type));
  }

  private static AuthorizationConfiguration authorizationConfig(Map<String, String> typesByRealm) {
    Map<String, AuthorizationRealmConfiguration> realms = new HashMap<>();
    typesByRealm.forEach((realm, type) -> {
      AuthorizationRealmConfiguration realmConfig = mock(AuthorizationRealmConfiguration.class);
      lenient().when(realmConfig.effectiveType()).thenReturn(type);
      realms.put(realm, realmConfig);
    });
    // CALLS_REAL_METHODS keeps the interface's default forRealm working.
    AuthorizationConfiguration.AuthorizerConfiguration authorizerConfig =
        mock(
            AuthorizationConfiguration.AuthorizerConfiguration.class,
            withSettings().defaultAnswer(CALLS_REAL_METHODS));
    lenient().when(authorizerConfig.realms()).thenReturn(realms);
    AuthorizationConfiguration config = mock(AuthorizationConfiguration.class);
    when(config.authorizer()).thenReturn(authorizerConfig);
    return config;
  }

  /** The realms the realm context resolver accepts. */
  private static RealmContextConfiguration realms(String... realmIds) {
    RealmContextConfiguration realms = mock(RealmContextConfiguration.class);
    lenient().when(realms.realms()).thenReturn(List.of(realmIds));
    return realms;
  }

  /** A default realm and each realm that has overrides. */
  private static RealmContextConfiguration configuredRealms(FeaturesConfiguration config) {
    var realmIds = new ArrayList<String>();
    realmIds.add("default-realm");
    realmIds.addAll(config.realmOverrides().keySet());
    return realms(realmIds.toArray(new String[0]));
  }

  /** The configuration source the server builds from the same feature configuration. */
  private static RealmConfigurationSource configurationSource(FeaturesConfiguration config) {
    return new DefaultConfigurationStore(new ObjectMapper(), config);
  }

  private static FeaturesConfiguration mockConfig(
      Map<String, String> defaults,
      Map<String, FeaturesConfiguration.RealmOverrides> realmOverrides) {
    // CALLS_REAL_METHODS keeps the interface's default parseDefaults/parseRealmOverrides working.
    FeaturesConfiguration config =
        mock(FeaturesConfiguration.class, withSettings().defaultAnswer(CALLS_REAL_METHODS));
    when(config.defaults()).thenReturn(defaults);
    when(config.realmOverrides()).thenReturn(realmOverrides);
    return config;
  }

  private static FeaturesConfiguration.RealmOverrides mockRealmOverrides(
      Map<String, String> overrides) {
    FeaturesConfiguration.RealmOverrides realmOverrides =
        mock(FeaturesConfiguration.RealmOverrides.class);
    when(realmOverrides.overrides()).thenReturn(overrides);
    return realmOverrides;
  }
}
