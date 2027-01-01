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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.reflect.ClassPath;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.RESTMessage;
import org.apache.polaris.core.metrics.api.model.CatalogObject;
import org.apache.polaris.core.metrics.api.model.MetricsReport;
import org.apache.polaris.service.http.IcebergJsonProvider;
import org.apache.polaris.service.types.ListGenericTablesResponse;
import org.apache.polaris.service.types.ListPoliciesResponse;
import org.apache.polaris.service.types.PolicyIdentifier;
import org.apache.polaris.service.types.TableUpdateNotification;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class PolarisObjectMapperCustomizerTest {

  private static final List<String> API_TYPE_PACKAGES =
      List.of(
          "org.apache.polaris.core.admin.model",
          "org.apache.polaris.core.metrics.api.model",
          "org.apache.polaris.service.types");
  private static final Pattern ICEBERG_TYPE = Pattern.compile("org\\.apache\\.iceberg\\.[\\w.$]+");

  private final ObjectMapper mapper = new ObjectMapper();

  @BeforeEach
  void customize() {
    new PolarisObjectMapperCustomizer("1M").customize(mapper);
  }

  /** The model's private field for {@code object} is named {@code _object}. */
  @Test
  void testMetricsReportHasOnlyThePropertiesOfTheApi() {
    JsonNode json =
        mapper.valueToTree(
            MetricsReport.builder(
                    "scan",
                    CatalogObject.builder(List.of("ns", "t")).build(),
                    1L,
                    Map.of("type", "iceberg.metrics.scan"))
                .build());
    assertThat(json.fieldNames())
        .toIterable()
        .containsExactlyInAnyOrder("metric-type", "object", "timestamp-ms", "payload");
  }

  /** Feature flag values are also read with this mapper. */
  @ParameterizedTest
  @ValueSource(strings = {"10 MB", "true false", "[\"S3\"], \"GCS\"", "{} }"})
  void testRejectsContentAfterTheValue(String json) {
    assertThatThrownBy(() -> mapper.readTree(json)).isInstanceOf(JsonProcessingException.class);
  }

  @Test
  void testTableIdentifiersRoundTrip() throws JsonProcessingException {
    ListGenericTablesResponse response =
        ListGenericTablesResponse.builder()
            .setIdentifiers(Set.of(TableIdentifier.of("a", "b", "t")))
            .build();
    String json = mapper.writeValueAsString(response);
    assertThat(json).contains("\"identifiers\":[{\"namespace\":[\"a\",\"b\"],\"name\":\"t\"}]");
    assertThat(mapper.readValue(json, ListGenericTablesResponse.class).getIdentifiers())
        .isEqualTo(response.getIdentifiers());
  }

  @Test
  void testNamespacesRoundTrip() throws JsonProcessingException {
    ListPoliciesResponse response =
        ListPoliciesResponse.builder()
            .setIdentifiers(Set.of(new PolicyIdentifier(Namespace.of("a", "b"), "p")))
            .build();
    String json = mapper.writeValueAsString(response);
    assertThat(json).contains("\"identifiers\":[{\"namespace\":[\"a\",\"b\"],\"name\":\"p\"}]");
    assertThat(mapper.readValue(json, ListPoliciesResponse.class).getIdentifiers())
        .isEqualTo(response.getIdentifiers());
  }

  /**
   * The mapper only supports the Iceberg types that {@link PolarisObjectMapperCustomizer}
   * registers. Requests and responses that contain other ones should be a {@link RESTMessage},
   * which {@link IcebergJsonProvider} handles, instead of adding more types to the mapper.
   */
  @Test
  void testApiTypesContainOnlyRegisteredIcebergTypes() throws IOException {
    ClassPath classPath = ClassPath.from(getClass().getClassLoader());
    Map<String, Set<String>> usagesByIcebergType = new TreeMap<>();
    for (String apiTypePackage : API_TYPE_PACKAGES) {
      for (ClassPath.ClassInfo classInfo : classPath.getTopLevelClasses(apiTypePackage)) {
        Class<?> apiType = classInfo.load();
        // TableUpdateNotification is only used in NotificationRequest, which is a RESTMessage. Add
        // other types here that are only used in a RESTMessage.
        if (RESTMessage.class.isAssignableFrom(apiType)
            || apiType == TableUpdateNotification.class) {
          continue;
        }
        JavaType type = mapper.constructType(apiType);
        Stream.of(
                mapper.getSerializationConfig().introspect(type),
                mapper.getDeserializationConfig().introspect(type))
            .flatMap(description -> description.findProperties().stream())
            .forEach(property ->
                ICEBERG_TYPE
                    .matcher(property.getPrimaryType().toCanonical())
                    .results()
                    .forEach(icebergType ->
                        usagesByIcebergType
                            .computeIfAbsent(icebergType.group(), x -> new TreeSet<>())
                            .add(apiType.getSimpleName() + "." + property.getName())));
      }
    }
    assertThat(usagesByIcebergType)
        .containsOnlyKeys(Namespace.class.getName(), TableIdentifier.class.getName());
  }
}
