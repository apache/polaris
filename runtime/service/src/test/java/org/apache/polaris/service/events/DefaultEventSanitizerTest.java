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

package org.apache.polaris.service.events;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;
import org.apache.iceberg.catalog.Namespace;
import org.apache.polaris.core.admin.model.Catalog;
import org.apache.polaris.core.collection.ImmutableAttributeMap;
import org.apache.polaris.core.collection.MutableAttributeMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class DefaultEventSanitizerTest {

  private final DefaultEventSanitizer sanitizer =
      new DefaultEventSanitizer(DefaultEventSanitizer.DEFAULT_DENYLIST);

  @Test
  void shouldDropDenylistedAttributes() {
    Catalog catalog = mock(Catalog.class);
    when(catalog.getName()).thenReturn("my-catalog");

    PolarisEvent input =
        new PolarisEvent(
            PolarisEventType.AFTER_CREATE_NAMESPACE,
            null,
            ImmutableAttributeMap.builder()
                .put(EventAttributes.NAMESPACE, Namespace.of("ns1"))
                .put(EventAttributes.CATALOG, catalog)
                .build());

    PolarisEvent sanitized = sanitizer.sanitize(input);

    assertThat(sanitized.attributes().containsKey(EventAttributes.CATALOG)).isFalse();
    assertThat(sanitized.attributes().containsKey(EventAttributes.NAMESPACE)).isTrue();
  }

  @Test
  void shouldDeriveCatalogNameFromDeniedCatalogObject() {
    Catalog catalog = mock(Catalog.class);
    when(catalog.getName()).thenReturn("derived");

    PolarisEvent input =
        new PolarisEvent(
            PolarisEventType.AFTER_CREATE_CATALOG,
            null,
            ImmutableAttributeMap.builder().put(EventAttributes.CATALOG, catalog).build());

    PolarisEvent sanitized = sanitizer.sanitize(input);

    assertThat(sanitized.attributes().containsKey(EventAttributes.CATALOG)).isFalse();
    assertThat(sanitized.attributes().getOptional(EventAttributes.CATALOG_NAME))
        .hasValue("derived");
  }

  @Test
  void shouldNotOverrideExistingCatalogName() {
    Catalog catalog = mock(Catalog.class);
    when(catalog.getName()).thenReturn("from-object");

    PolarisEvent input =
        new PolarisEvent(
            PolarisEventType.AFTER_CREATE_CATALOG,
            null,
            ImmutableAttributeMap.builder()
                .put(EventAttributes.CATALOG_NAME, "explicit")
                .put(EventAttributes.CATALOG, catalog)
                .build());

    PolarisEvent sanitized = sanitizer.sanitize(input);

    assertThat(sanitized.attributes().getOptional(EventAttributes.CATALOG_NAME))
        .hasValue("explicit");
  }

  @Test
  void shouldReturnNewEventInstanceWithoutMutatingInput() {
    MutableAttributeMap originalAttributes = new MutableAttributeMap();
    originalAttributes.put(EventAttributes.NAMESPACE, Namespace.of("ns1"));
    PolarisEvent input =
        new PolarisEvent(PolarisEventType.AFTER_CREATE_NAMESPACE, null, originalAttributes);

    PolarisEvent sanitized = sanitizer.sanitize(input);

    assertThat(sanitized).isNotSameAs(input);
    assertThat(input.attributes().containsKey(EventAttributes.NAMESPACE)).isTrue();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void shouldNotDeriveDenylistedCatalogName(boolean withExplicitName) {
    Catalog catalog = mock(Catalog.class);
    when(catalog.getName()).thenReturn("from-object");
    MutableAttributeMap attributes = new MutableAttributeMap();
    attributes.put(EventAttributes.CATALOG, catalog);
    if (withExplicitName) {
      attributes.put(EventAttributes.CATALOG_NAME, "explicit");
    }

    PolarisEvent sanitized =
        configuredSanitizer(Optional.of(Set.of("catalog_name")))
            .sanitize(new PolarisEvent(PolarisEventType.AFTER_CREATE_CATALOG, null, attributes));

    assertThat(sanitized.attributes().isEmpty()).isTrue();
  }

  @Test
  void shouldAddConfiguredNamesToDefaultDenylist() {
    PolarisEvent sanitized =
        configuredSanitizer(Optional.of(Set.of(" table_name ", " catalog_name")))
            .sanitize(eventWithCatalogAndTable());

    assertThat(sanitized.attributes().containsKey(EventAttributes.NAMESPACE)).isTrue();
    assertThat(sanitized.attributes().size()).isEqualTo(1);
  }

  static Stream<Optional<Set<String>>> configurationsWithoutNames() {
    return Stream.of(Optional.empty(), Optional.of(Set.of()), Optional.of(Set.of(" ")));
  }

  @ParameterizedTest
  @MethodSource("configurationsWithoutNames")
  void shouldKeepDefaultDenylistWithoutConfiguredNames(Optional<Set<String>> configuredNames) {
    PolarisEvent sanitized =
        configuredSanitizer(configuredNames).sanitize(eventWithCatalogAndTable());

    assertThat(sanitized.attributes().containsKey(EventAttributes.CATALOG)).isFalse();
    assertThat(sanitized.attributes().getOptional(EventAttributes.CATALOG_NAME))
        .hasValue("my-catalog");
    assertThat(sanitized.attributes().getOptional(EventAttributes.TABLE_NAME)).hasValue("t1");
    assertThat(sanitized.attributes().containsKey(EventAttributes.NAMESPACE)).isTrue();
  }

  @ParameterizedTest
  @ValueSource(strings = {"table_name", " table_name", "table_name ", "\ttable_name\n"})
  void shouldIgnoreWhitespaceAroundConfiguredNames(String name) {
    assertThat(DefaultEventSanitizer.resolveAdditionalDenylist(Set.of(name)))
        .containsAll(DefaultEventSanitizer.DEFAULT_DENYLIST)
        .contains(EventAttributes.TABLE_NAME)
        .hasSize(DefaultEventSanitizer.DEFAULT_DENYLIST.size() + 1);
  }

  @ParameterizedTest
  @ValueSource(strings = {"", " ", "\t\n"})
  void shouldIgnoreBlankConfiguredNames(String name) {
    assertThat(DefaultEventSanitizer.resolveAdditionalDenylist(Set.of("table_name", name)))
        .isEqualTo(DefaultEventSanitizer.resolveAdditionalDenylist(Set.of("table_name")));
  }

  @ParameterizedTest
  @ValueSource(strings = {"no_such_name", "TABLE_NAME", "table-name"})
  void shouldRejectUnknownNames(String name) {
    assertThatThrownBy(
            () -> DefaultEventSanitizer.resolveAdditionalDenylist(Set.of("namespace", name)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Unknown event attributes in denylist configuration: [" + name + "]");
  }

  @Test
  void shouldListUnknownNamesTrimmedAndSorted() {
    assertThatThrownBy(() ->
            DefaultEventSanitizer.resolveAdditionalDenylist(
                Set.of(" z_unknown ", "m_unknown", "a_unknown", " a_unknown", "namespace", " ")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(
            "Unknown event attributes in denylist configuration:"
                + " [a_unknown, m_unknown, z_unknown]");
  }

  /** Creates a sanitizer and initializes it from the configuration, as CDI does. */
  private static DefaultEventSanitizer configuredSanitizer(Optional<Set<String>> configuredNames) {
    PolarisEventListenerConfiguration configuration = mock(PolarisEventListenerConfiguration.class);
    when(configuration.denylistedAttributes()).thenReturn(configuredNames);
    DefaultEventSanitizer configuredSanitizer = new DefaultEventSanitizer();
    configuredSanitizer.configuration = configuration;
    configuredSanitizer.initializeFromConfiguration();
    return configuredSanitizer;
  }

  private static PolarisEvent eventWithCatalogAndTable() {
    Catalog catalog = mock(Catalog.class);
    when(catalog.getName()).thenReturn("my-catalog");
    return new PolarisEvent(
        PolarisEventType.AFTER_CREATE_TABLE,
        null,
        ImmutableAttributeMap.builder()
            .put(EventAttributes.CATALOG, catalog)
            .put(EventAttributes.NAMESPACE, Namespace.of("ns1"))
            .put(EventAttributes.TABLE_NAME, "t1")
            .build());
  }
}
