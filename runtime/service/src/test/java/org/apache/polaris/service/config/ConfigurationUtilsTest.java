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
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ConfigurationUtilsTest {

  private final ObjectMapper objectMapper = new ObjectMapper();

  @Test
  void convertsSupportedJsonValues() {
    Map<String, Object> result =
        ConfigurationUtils.convertMap(
            objectMapper,
            Map.of(
                "bool", "true",
                "string", "\"FILE\"",
                "long", "42",
                "double", "1.5",
                "list", "[\"S3\", \"GCS\"]"));

    assertThat(result)
        .containsExactlyInAnyOrderEntriesOf(
            Map.of(
                "bool",
                true,
                "string",
                "FILE",
                "long",
                42L,
                "double",
                1.5d,
                "list",
                List.of("S3", "GCS")));
  }

  @ParameterizedTest
  @ValueSource(strings = {"[\"S3\"", "{", "tru", "FILE"})
  void rejectsMalformedJson(String value) {
    assertThatThrownBy(
            () -> ConfigurationUtils.convertMap(objectMapper, Map.of("SUPPORTED_STORAGE", value)))
        .isInstanceOf(RuntimeException.class)
        .hasMessage("Invalid JSON value for feature configuration: SUPPORTED_STORAGE")
        .hasCauseInstanceOf(JsonProcessingException.class);
  }

  @ParameterizedTest
  @ValueSource(strings = {"{\"a\": 1}", "null", "[{\"a\": 1}]"})
  void rejectsUnsupportedJsonTypes(String value) {
    assertThatThrownBy(
            () -> ConfigurationUtils.convertMap(objectMapper, Map.of("SOME_FEATURE", value)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageStartingWith("Unsupported feature configuration JSON type: ");
  }
}
