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
package org.apache.polaris.core.admin.model;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.exc.InvalidFormatException;
import tools.jackson.databind.exc.MismatchedInputException;
import tools.jackson.databind.json.JsonMapper;

public class StorageMappingSerializationTest {

  private ObjectMapper mapper;

  @BeforeEach
  public void setUp() {
    mapper = JsonMapper.shared();
  }

  @Test
  public void testStorageMappingJsonFormat() {
    StorageMapping mapping =
        new StorageMapping(
            new StorageMappingTarget(
                StorageMappingTarget.TypeEnum.TABLE_LIKE, List.of("finance", "ledger")),
            "finance");

    String json = mapper.writeValueAsString(mapping);

    assertThat(json)
        .isEqualTo(
            "{\"target\":{\"type\":\"table-like\",\"path\":[\"finance\",\"ledger\"]},"
                + "\"storageConfigurationName\":\"finance\"}");
    assertThat(mapper.readValue(json, StorageMapping.class))
        .usingRecursiveComparison()
        .isEqualTo(mapping);
  }

  @Test
  public void testAssignRequestJsonFormat() {
    StorageMappingTarget target =
        new StorageMappingTarget(StorageMappingTarget.TypeEnum.NAMESPACE, List.of("eu", "gdpr"));
    AssignStorageConfigurationRequest assign =
        new AssignStorageConfigurationRequest(target, "gdpr-vault");

    String assignJson = mapper.writeValueAsString(assign);

    assertThat(assignJson)
        .isEqualTo(
            "{\"target\":{\"type\":\"namespace\",\"path\":[\"eu\",\"gdpr\"]},"
                + "\"storageConfigurationName\":\"gdpr-vault\"}");
    assertThat(mapper.readValue(assignJson, AssignStorageConfigurationRequest.class))
        .usingRecursiveComparison()
        .isEqualTo(assign);
  }

  @Test
  public void testListJsonFormat() {
    StorageMapping mapping =
        new StorageMapping(
            new StorageMappingTarget(
                StorageMappingTarget.TypeEnum.TABLE_LIKE, List.of("finance", "ledger")),
            "finance");

    assertThat(mapper.writeValueAsString(new StorageMappings(List.of())))
        .isEqualTo("{\"storageMappings\":[]}");

    StorageMappings page = new StorageMappings(List.of(mapping), "token-1");
    String json = mapper.writeValueAsString(page);

    assertThat(json)
        .isEqualTo(
            "{\"storageMappings\":[{"
                + "\"target\":{\"type\":\"table-like\",\"path\":[\"finance\",\"ledger\"]},"
                + "\"storageConfigurationName\":\"finance\"}],"
                + "\"nextPageToken\":\"token-1\"}");
    assertThat(mapper.readValue(json, StorageMappings.class))
        .usingRecursiveComparison()
        .isEqualTo(page);
  }

  @Test
  public void testListWithoutNextPageToken() {
    StorageMappings mappings = mapper.readValue("{\"storageMappings\":[]}", StorageMappings.class);

    assertThat(mappings.getStorageMappings()).isEmpty();
    assertThat(mappings.getNextPageToken()).isNull();
  }

  @Test
  public void testUnknownTargetTypeIsRejected() {
    assertThatThrownBy(() ->
            mapper.readValue(
                "{\"type\":\"view\",\"path\":[\"finance\",\"v\"]}", StorageMappingTarget.class))
        .isInstanceOf(InvalidFormatException.class)
        .hasMessageContaining("view");
  }

  @ParameterizedTest(name = "without {0}")
  @MethodSource("missingRequiredFieldTestCases")
  public void testMissingRequiredFieldIsRejected(String missingField, String json) {
    assertThatThrownBy(() -> mapper.readValue(json, AssignStorageConfigurationRequest.class))
        .isInstanceOf(MismatchedInputException.class)
        .hasMessageContaining(missingField);
  }

  private static Stream<Arguments> missingRequiredFieldTestCases() {
    return Stream.of(
        Arguments.of(
            "storageConfigurationName",
            "{\"target\":{\"type\":\"table-like\",\"path\":[\"a\",\"b\"]}}"),
        Arguments.of("target", "{\"storageConfigurationName\":\"finance\"}"),
        Arguments.of(
            "type", "{\"target\":{\"path\":[\"a\"]},\"storageConfigurationName\":\"finance\"}"),
        Arguments.of(
            "path",
            "{\"target\":{\"type\":\"namespace\"},\"storageConfigurationName\":\"finance\"}"));
  }
}
