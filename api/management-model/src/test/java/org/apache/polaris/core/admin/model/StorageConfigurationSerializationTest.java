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
import tools.jackson.databind.exc.MismatchedInputException;
import tools.jackson.databind.json.JsonMapper;

public class StorageConfigurationSerializationTest {

  private static final String TEST_ROLE_ARN = "arn:aws:iam::123456789012:role/finance";

  private ObjectMapper mapper;

  @BeforeEach
  public void setUp() {
    mapper = JsonMapper.shared();
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("storageConfigurationTestCases")
  public void testStorageConfigurationSerialization(
      String description, StorageConfiguration storageConfiguration) {
    String json = mapper.writeValueAsString(storageConfiguration);
    StorageConfiguration deserialized = mapper.readValue(json, StorageConfiguration.class);
    assertThat(deserialized).usingRecursiveComparison().isEqualTo(storageConfiguration);
  }

  @Test
  public void testJsonFormat() {
    StorageConfiguration storageConfiguration =
        StorageConfiguration.builder(
                "finance",
                FileStorageConfigInfo.builder(StorageConfigInfo.StorageTypeEnum.FILE)
                    .setAllowedLocations(List.of("file:///tmp/finance/"))
                    .build())
            .setBaseLocation("file:///tmp/finance/lake/")
            .setCreateTimestamp(1761868800000L)
            .setLastUpdateTimestamp(1761955200000L)
            .setEntityVersion(2)
            .build();

    assertThat(mapper.writeValueAsString(storageConfiguration))
        .isEqualTo(
            "{\"name\":\"finance\","
                + "\"storageConfigInfo\":{"
                + "\"storageType\":\"FILE\","
                + "\"allowedLocations\":[\"file:///tmp/finance/\"]"
                + "},"
                + "\"baseLocation\":\"file:///tmp/finance/lake/\","
                + "\"createTimestamp\":1761868800000,"
                + "\"lastUpdateTimestamp\":1761955200000,"
                + "\"entityVersion\":2}");
  }

  @Test
  public void testCreateRequestJsonFormat() {
    CreateStorageConfigurationRequest create =
        CreateStorageConfigurationRequest.builder(
                "finance",
                FileStorageConfigInfo.builder(StorageConfigInfo.StorageTypeEnum.FILE)
                    .setAllowedLocations(List.of("file:///tmp/finance/"))
                    .build())
            .setBaseLocation("file:///tmp/finance/lake/")
            .build();

    String json = mapper.writeValueAsString(create);

    assertThat(json)
        .isEqualTo(
            "{\"name\":\"finance\","
                + "\"storageConfigInfo\":{"
                + "\"storageType\":\"FILE\","
                + "\"allowedLocations\":[\"file:///tmp/finance/\"]"
                + "},"
                + "\"baseLocation\":\"file:///tmp/finance/lake/\"}");
    assertThat(mapper.readValue(json, CreateStorageConfigurationRequest.class))
        .usingRecursiveComparison()
        .isEqualTo(create);
  }

  @Test
  public void testUpdateRequestJsonFormat() {
    UpdateStorageConfigurationRequest update =
        new UpdateStorageConfigurationRequest(
            3,
            FileStorageConfigInfo.builder(StorageConfigInfo.StorageTypeEnum.FILE)
                .setAllowedLocations(List.of("file:///tmp/finance/"))
                .build());

    String json = mapper.writeValueAsString(update);

    assertThat(json)
        .isEqualTo(
            "{\"currentEntityVersion\":3,"
                + "\"storageConfigInfo\":{"
                + "\"storageType\":\"FILE\","
                + "\"allowedLocations\":[\"file:///tmp/finance/\"]"
                + "}}");
    assertThat(mapper.readValue(json, UpdateStorageConfigurationRequest.class))
        .usingRecursiveComparison()
        .isEqualTo(update);
  }

  @Test
  public void testListJsonFormat() {
    StorageConfiguration storageConfiguration =
        new StorageConfiguration(
            "finance",
            FileStorageConfigInfo.builder(StorageConfigInfo.StorageTypeEnum.FILE)
                .setAllowedLocations(List.of("file:///tmp/finance/"))
                .build());

    assertThat(mapper.writeValueAsString(new StorageConfigurations(List.of())))
        .isEqualTo("{\"storageConfigurations\":[]}");
    assertThat(
            mapper.writeValueAsString(
                new StorageConfigurations(List.of(storageConfiguration), "token-1")))
        .isEqualTo(
            "{\"storageConfigurations\":[{"
                + "\"name\":\"finance\","
                + "\"storageConfigInfo\":{"
                + "\"storageType\":\"FILE\","
                + "\"allowedLocations\":[\"file:///tmp/finance/\"]"
                + "}}],"
                + "\"nextPageToken\":\"token-1\"}");
  }

  @Test
  public void testListWithoutNextPageToken() {
    StorageConfigurations configurations =
        mapper.readValue("{\"storageConfigurations\":[]}", StorageConfigurations.class);

    assertThat(configurations.getStorageConfigurations()).isEmpty();
    assertThat(configurations.getNextPageToken()).isNull();
  }

  @ParameterizedTest(name = "{0} without {1}")
  @MethodSource("missingRequiredFieldTestCases")
  public void testMissingRequiredFieldIsRejected(
      Class<?> requestType, String missingField, String json) {
    assertThatThrownBy(() -> mapper.readValue(json, requestType))
        .isInstanceOf(MismatchedInputException.class)
        .hasMessageContaining(missingField);
  }

  private static Stream<Arguments> missingRequiredFieldTestCases() {
    String storageConfigInfo =
        "{\"storageType\":\"FILE\",\"allowedLocations\":[\"file:///tmp/finance/\"]}";
    return Stream.of(
        Arguments.of(
            CreateStorageConfigurationRequest.class,
            "name",
            "{\"storageConfigInfo\":" + storageConfigInfo + "}"),
        Arguments.of(
            CreateStorageConfigurationRequest.class, "storageConfigInfo", "{\"name\":\"finance\"}"),
        Arguments.of(
            UpdateStorageConfigurationRequest.class,
            "currentEntityVersion",
            "{\"storageConfigInfo\":" + storageConfigInfo + "}"),
        Arguments.of(
            UpdateStorageConfigurationRequest.class,
            "storageConfigInfo",
            "{\"currentEntityVersion\":3}"));
  }

  private static Stream<Arguments> storageConfigurationTestCases() {
    return Stream.of(
        Arguments.of(
            "S3 with base location, timestamps and entity version",
            StorageConfiguration.builder(
                    "finance",
                    AwsStorageConfigInfo.builder(StorageConfigInfo.StorageTypeEnum.S3)
                        .setRoleArn(TEST_ROLE_ARN)
                        .setAllowedLocations(List.of("s3://finance/"))
                        .setStorageName("shared-aws")
                        .build())
                .setBaseLocation("s3://finance/lake/")
                .setCreateTimestamp(1761868800000L)
                .setLastUpdateTimestamp(1761955200000L)
                .setEntityVersion(2)
                .build()),
        Arguments.of(
            "Azure without base location",
            new StorageConfiguration(
                "archive",
                AzureStorageConfigInfo.builder("tenant-id", StorageConfigInfo.StorageTypeEnum.AZURE)
                    .setAllowedLocations(List.of("abfss://archive@account.dfs.core.windows.net/"))
                    .setStorageName("shared-azure")
                    .build())),
        Arguments.of(
            "GCS",
            new StorageConfiguration(
                "ml",
                GcpStorageConfigInfo.builder(StorageConfigInfo.StorageTypeEnum.GCS)
                    .setAllowedLocations(List.of("gs://ml/"))
                    .setStorageName("shared-gcp")
                    .build())));
  }
}
