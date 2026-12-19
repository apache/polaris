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
package org.apache.polaris.service.persistence;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.common.collect.ImmutableMap;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import jakarta.inject.Inject;
import java.time.Duration;
import java.util.Map;
import org.apache.polaris.persistence.nosql.api.PersistenceParams;
import org.apache.polaris.persistence.nosql.api.cache.CacheConfig;
import org.apache.polaris.test.commons.NoSqlInMemoryProfile;
import org.junit.jupiter.api.Test;

@QuarkusTest
@TestProfile(NoSqlPersistenceParamsConfigTest.Profile.class)
class NoSqlPersistenceParamsConfigTest {
  @Inject PersistenceConfiguration persistenceConfiguration;
  @Inject PersistenceParams persistenceParams;
  @Inject CacheConfig cacheConfig;

  @Test
  void persistenceTypeIsNotAffected() {
    assertThat(persistenceConfiguration.type()).isEqualTo("nosql");
  }

  @Test
  void currentNamesAreRead() {
    assertThat(persistenceParams.maxIndexStripes()).isEqualTo(7);
  }

  @Test
  void legacyNamesAreStillRead() {
    // Legacy names, used as fallbacks by LegacyPersistenceParamsInterceptor
    assertThat(persistenceParams.retryConfig().timeout()).isEqualTo(Duration.ofSeconds(45));
    assertThat(persistenceParams.referencePreviousHeadCount()).isEqualTo(5);
    assertThat(cacheConfig.referenceTtl()).contains(Duration.ofMinutes(5));
  }

  @Test
  void currentNameTakesPrecedenceOverLegacyName() {
    assertThat(persistenceParams.bucketizedBulkFetchSize()).isEqualTo(42);
  }

  public static class Profile implements QuarkusTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      return ImmutableMap.<String, String>builder()
          .putAll(NoSqlInMemoryProfile.NOSQL_PERSISTENCE)
          .put("polaris.persistence.nosql.max-index-stripes", "7")
          .put("polaris.persistence.retry.timeout", "PT45S")
          .put("polaris.persistence.reference-previous-head-count", "5")
          .put("polaris.persistence.cache.reference-ttl", "PT5M")
          .put("polaris.persistence.nosql.bucketized-bulk-fetch-size", "42")
          .put("polaris.persistence.bucketized-bulk-fetch-size", "24")
          .build();
    }
  }
}
