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
package org.apache.polaris.persistence.nosql.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.smallrye.config.PropertiesConfigSource;
import io.smallrye.config.SmallRyeConfigBuilder;
import java.time.Duration;
import java.util.Map;
import org.apache.polaris.persistence.nosql.api.commit.RetryConfig.BuildableRetryConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

public class TestPersistenceParams {
  @Test
  public void preferredIndexWriteVersionDefault() {
    assertThat(
            PersistenceParams.BuildablePersistenceParams.builder()
                .build()
                .preferredIndexWriteVersion())
        .isEqualTo(1);
    assertThat(mapping(Map.of()).preferredIndexWriteVersion()).isEqualTo(1);
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2})
  public void preferredIndexWriteVersion(int version) {
    assertThat(
            PersistenceParams.BuildablePersistenceParams.builder()
                .preferredIndexWriteVersion(version)
                .build()
                .preferredIndexWriteVersion())
        .isEqualTo(version);
    assertThat(
            mapping(Map.of("polaris.persistence.preferred-index-write-version", "" + version))
                .preferredIndexWriteVersion())
        .isEqualTo(version);
  }

  @ParameterizedTest
  @ValueSource(ints = {-1, 0, 3})
  public void invalidPreferredIndexWriteVersion(int version) {
    assertThatThrownBy(() ->
            PersistenceParams.BuildablePersistenceParams.builder()
                .preferredIndexWriteVersion(version)
                .build())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("preferredIndexWriteVersion");
    assertThatThrownBy(() ->
            PersistenceParams.BuildablePersistenceParams.builder()
                .from(
                    mapping(
                        Map.of("polaris.persistence.preferred-index-write-version", "" + version)))
                .build())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("preferredIndexWriteVersion");
  }

  @Test
  public void retryConfig() {
    var params = mapping(Map.of("polaris.persistence.retry.timeout", "PT45S"));
    assertThat(BuildableRetryConfig.builder().from(params.retryConfig()).build())
        .isEqualTo(BuildableRetryConfig.builder().timeout(Duration.ofSeconds(45)).build());
  }

  @ParameterizedTest
  @CsvSource({
    "PT0.030S, PT0.020S, PT1S, initialSleepLower must not be greater than initialSleepUpper",
    "PT0.100S, PT0.200S, PT0.050S, initialSleepLower must not be greater than maxSleep",
    "PT0.100S, PT0.100S, PT0.050S, initialSleepLower must not be greater than maxSleep"
  })
  public void retrySleepBoundsMustBeConsistent(
      Duration lower, Duration upper, Duration maxSleep, String message) {
    assertThatIllegalStateException()
        .isThrownBy(() ->
            BuildableRetryConfig.builder()
                .initialSleepLower(lower)
                .initialSleepUpper(upper)
                .maxSleep(maxSleep)
                .build())
        .withMessage(message);
  }

  @Test
  public void retrySleepBoundsMayBeEqual() {
    var sleep = Duration.ofMillis(50);
    assertThatCode(() ->
            BuildableRetryConfig.builder()
                .initialSleepLower(sleep)
                .initialSleepUpper(sleep)
                .maxSleep(sleep)
                .build())
        .doesNotThrowAnyException();
  }

  private static PersistenceParams mapping(Map<String, String> properties) {
    return new SmallRyeConfigBuilder()
        .withMapping(PersistenceParams.class)
        .addDiscoveredConverters()
        .withSources(new PropertiesConfigSource(properties, "test"))
        .build()
        .getConfigMapping(PersistenceParams.class);
  }
}
