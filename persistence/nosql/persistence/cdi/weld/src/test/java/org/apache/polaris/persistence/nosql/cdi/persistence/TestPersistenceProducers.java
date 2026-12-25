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
package org.apache.polaris.persistence.nosql.cdi.persistence;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

import io.smallrye.config.PropertiesConfigSource;
import io.smallrye.config.SmallRyeConfigBuilder;
import java.util.Map;
import org.apache.polaris.persistence.nosql.api.PersistenceParams;
import org.junit.jupiter.api.Test;

class TestPersistenceProducers {
  private static PersistenceParams mapping(Map<String, String> properties) {
    return new SmallRyeConfigBuilder()
        .withMapping(PersistenceParams.class)
        .addDiscoveredConverters()
        .withSources(new PropertiesConfigSource(properties, "test"))
        .build()
        .getConfigMapping(PersistenceParams.class);
  }

  @Test
  void validatedCopiesConfiguredParams() {
    var params = mapping(Map.of("polaris.persistence.nosql.bucketized-bulk-fetch-size", "42"));

    var validated = PersistenceProducers.validated(params);

    assertThat(validated).isNotSameAs(params);
    assertThat(validated.bucketizedBulkFetchSize()).isEqualTo(42);
    assertThat(validated.maxEmbeddedIndexSize()).isEqualTo(params.maxEmbeddedIndexSize());
  }

  @Test
  void validatedRejectsInvalidConfiguredParams() {
    var params = mapping(Map.of("polaris.persistence.nosql.bucketized-bulk-fetch-size", "0"));

    assertThatIllegalStateException()
        .isThrownBy(() -> PersistenceProducers.validated(params))
        .withMessageContaining("bucketizedBulkFetchSize must be positive");
  }

  @Test
  void validatedRejectsInvalidConfiguredRetrySleepBounds() {
    var params =
        mapping(
            Map.of(
                "polaris.persistence.nosql.retry.initial-sleep-lower", "PT0.100S",
                "polaris.persistence.nosql.retry.initial-sleep-upper", "PT0.200S",
                "polaris.persistence.nosql.retry.max-sleep", "PT0.050S"));

    assertThatIllegalStateException()
        .isThrownBy(() -> PersistenceProducers.validated(params))
        .withMessageContaining("initialSleepLower must not be greater than maxSleep");
  }
}
