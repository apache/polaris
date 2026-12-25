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

import static java.util.Map.entry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.smallrye.config.PropertiesConfigSource;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import java.time.Duration;
import java.util.Map;
import org.apache.polaris.misc.types.memorysize.MemorySize;
import org.apache.polaris.persistence.nosql.api.cache.CacheConfig;
import org.apache.polaris.persistence.nosql.api.commit.FairRetriesType;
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
            mapping(Map.of("polaris.persistence.nosql.preferred-index-write-version", "" + version))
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
                        Map.of(
                            "polaris.persistence.nosql.preferred-index-write-version",
                            "" + version)))
                .build())
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("preferredIndexWriteVersion");
  }

  /** Current names, and the legacy names handled by {@link LegacyPersistenceParamsInterceptor}. */
  @ParameterizedTest
  @ValueSource(strings = {"polaris.persistence.nosql.", "polaris.persistence."})
  public void retryConfig(String prefix) {
    var params = mapping(Map.of(prefix + "retry.timeout", "PT45S"));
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

  /**
   * Sets every property to a non-default value, under its current name and under its legacy name
   * handled by {@link LegacyPersistenceParamsInterceptor}, so that a wrong legacy name fails.
   */
  @ParameterizedTest
  @ValueSource(strings = {"polaris.persistence.nosql.", "polaris.persistence."})
  public void allProperties(String prefix) {
    var config =
        config(
            Map.ofEntries(
                entry(prefix + "reference-previous-head-count", "7"),
                entry(prefix + "max-index-stripes", "8"),
                entry(prefix + "max-embedded-index-size", "16k"),
                entry(prefix + "max-index-stripe-size", "64k"),
                entry(prefix + "retry.timeout", "PT45S"),
                entry(prefix + "retry.retries", "42"),
                entry(prefix + "retry.initial-sleep-lower", "PT0.030S"),
                entry(prefix + "retry.initial-sleep-upper", "PT0.040S"),
                entry(prefix + "retry.max-sleep", "PT0.500S"),
                entry(prefix + "retry.fair-retries", "UNFAIR"),
                entry(prefix + "bucketized-bulk-fetch-size", "9"),
                entry(prefix + "max-serialized-value-size", "100k"),
                entry(prefix + "cache.enable", "false"),
                entry(prefix + "cache.reference-ttl", "PT5M"),
                entry(prefix + "cache.reference-negative-ttl", "PT1M"),
                entry(prefix + "cache.sizing.fraction-of-max-heap-size", "0.3"),
                entry(prefix + "cache.sizing.fraction-min-size", "32M"),
                entry(prefix + "cache.sizing.fraction-adjustment", "128M"),
                entry(prefix + "cache.sizing.fixed-size", "64M"),
                entry(prefix + "cache.sizing.cache-capacity-overshoot", "0.2")));

    var params = config.getConfigMapping(PersistenceParams.class);
    assertThat(params.referencePreviousHeadCount()).isEqualTo(7);
    assertThat(params.maxIndexStripes()).isEqualTo(8);
    assertThat(params.maxEmbeddedIndexSize()).isEqualTo(MemorySize.valueOf("16k"));
    assertThat(params.maxIndexStripeSize()).isEqualTo(MemorySize.valueOf("64k"));
    assertThat(BuildableRetryConfig.builder().from(params.retryConfig()).build())
        .isEqualTo(
            BuildableRetryConfig.builder()
                .timeout(Duration.ofSeconds(45))
                .retries(42)
                .initialSleepLower(Duration.ofMillis(30))
                .initialSleepUpper(Duration.ofMillis(40))
                .maxSleep(Duration.ofMillis(500))
                .fairRetries(FairRetriesType.UNFAIR)
                .build());
    assertThat(params.bucketizedBulkFetchSize()).isEqualTo(9);
    assertThat(params.maxSerializedValueSize()).isEqualTo(MemorySize.valueOf("100k"));

    var cache = config.getConfigMapping(CacheConfig.class);
    assertThat(cache.enable()).contains(false);
    assertThat(cache.referenceTtl()).contains(Duration.ofMinutes(5));
    assertThat(cache.referenceNegativeTtl()).contains(Duration.ofMinutes(1));
    var sizing = cache.sizing().orElseThrow();
    assertThat(sizing.fractionOfMaxHeapSize()).hasValue(0.3);
    assertThat(sizing.fractionMinSize()).contains(MemorySize.valueOf("32M"));
    assertThat(sizing.fractionAdjustment()).contains(MemorySize.valueOf("128M"));
    assertThat(sizing.fixedSize()).contains(MemorySize.valueOf("64M"));
    assertThat(sizing.cacheCapacityOvershoot()).hasValue(0.2);
  }

  @Test
  public void currentNameTakesPrecedenceOverLegacyName() {
    var config =
        config(
            Map.of(
                "polaris.persistence.nosql.bucketized-bulk-fetch-size", "42",
                "polaris.persistence.bucketized-bulk-fetch-size", "24",
                "polaris.persistence.nosql.cache.reference-ttl", "PT5M",
                "polaris.persistence.cache.reference-ttl", "PT10M"));

    assertThat(config.getConfigMapping(PersistenceParams.class).bucketizedBulkFetchSize())
        .isEqualTo(42);
    assertThat(config.getConfigMapping(CacheConfig.class).referenceTtl())
        .contains(Duration.ofMinutes(5));
  }

  private static PersistenceParams mapping(Map<String, String> properties) {
    return config(properties).getConfigMapping(PersistenceParams.class);
  }

  private static SmallRyeConfig config(Map<String, String> properties) {
    return new SmallRyeConfigBuilder()
        .withMapping(PersistenceParams.class)
        .withMapping(CacheConfig.class)
        .addDiscoveredConverters()
        .addDiscoveredInterceptors()
        .withSources(new PropertiesConfigSource(properties, "test"))
        .build();
  }
}
