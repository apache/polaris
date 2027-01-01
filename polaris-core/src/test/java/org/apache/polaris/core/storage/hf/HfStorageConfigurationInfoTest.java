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
package org.apache.polaris.core.storage.hf;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.apache.polaris.core.storage.PolarisStorageConfigurationInfo;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class HfStorageConfigurationInfoTest {

  private static HfStorageConfigurationInfo config(String... locations) {
    return HfStorageConfigurationInfo.builder().addAllowedLocations(locations).build();
  }

  @Test
  void storageTypeAndFileIo() {
    HfStorageConfigurationInfo config = config("hf://buckets/my-org/my-bucket/");

    assertThat(config.getStorageType()).isEqualTo(PolarisStorageConfigurationInfo.StorageType.HF);
    assertThat(config.getFileIoImplClassName())
        .isEqualTo(HfStorageConfigurationInfo.FILE_IO_IMPL_CLASS_NAME);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "hf://buckets/my-org/my-bucket",
        "hf://buckets/my-org/my-bucket/",
        "hf://buckets/my-org/my-bucket/db/table",
        "HF://buckets/my-org/my-bucket/db",
      })
  void acceptedLocations(String location) {
    assertThat(config(location).getAllowedLocations()).containsExactly(location);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "s3://my-bucket/prefix",
        "gs://my-bucket/prefix",
        "file:///tmp/warehouse",
        // A namespace, not a bucket: no bucket name follows.
        "hf://buckets/my-org",
        "hf://buckets/my-org/",
        // Authorities the Hub uses for repositories, not buckets.
        "hf://datasets/my-org/my-dataset",
        "hf://models/my-org/my-model",
        "hf://spaces/my-org/my-space",
        "hf://my-org/my-bucket",
      })
  void refusedLocations(String location) {
    assertThatThrownBy(() -> config(location))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(location);
  }

  @Test
  void aSingleBadLocationRefusesTheWholeConfig() {
    assertThatThrownBy(() -> config("hf://buckets/my-org/my-bucket/", "s3://other-bucket/prefix"))
        .isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void serializationRoundTripsThroughJackson3() {
    HfStorageConfigurationInfo config =
        HfStorageConfigurationInfo.builder()
            .addAllowedLocations("hf://buckets/my-org/my-bucket/")
            .storageName("my-storage")
            .build();

    String json = config.serialize();

    assertThat(json).contains("\"@type\":\"HfStorageConfigurationInfo\"");
    assertThat(json).contains("\"storageType\":\"HF\"");
    assertThat(PolarisStorageConfigurationInfo.deserialize(json)).isEqualTo(config);
  }

  @Test
  void serializationRoundTripsThroughJackson2() throws Exception {
    com.fasterxml.jackson.databind.ObjectMapper mapper =
        new com.fasterxml.jackson.databind.ObjectMapper();
    HfStorageConfigurationInfo config = this.config("hf://buckets/my-org/my-bucket/db/");

    String json = mapper.writeValueAsString(config);
    PolarisStorageConfigurationInfo deserialized =
        mapper.readValue(json, PolarisStorageConfigurationInfo.class);

    assertThat(deserialized).isInstanceOf(HfStorageConfigurationInfo.class);
    assertThat(deserialized.getAllowedLocations()).isEqualTo(config.getAllowedLocations());
  }

  @Test
  void theConfigCarriesNoSecret() {
    HfStorageConfigurationInfo config = config("hf://buckets/my-org/my-bucket/");

    // The only two persistent fields are the locations and the optional storage name: the token
    // lives in the server configuration and never in a catalog.
    assertThat(config.serialize()).doesNotContain("hf_");
  }
}
