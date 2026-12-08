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

import static org.apache.polaris.core.config.RealmConfigurationSource.EMPTY_CONFIG;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.config.RealmConfigImpl;
import org.apache.polaris.core.storage.StorageAccessConfig;
import org.apache.polaris.core.storage.StorageAccessProperty;
import org.apache.polaris.core.storage.cache.StorageCredentialCache;
import org.apache.polaris.core.storage.cache.StorageCredentialCacheKey;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

class ServiceProducersStorageCredentialCacheTest {

  private static final RealmConfig REALM_CONFIG = new RealmConfigImpl(EMPTY_CONFIG, () -> "realm");

  private static final StorageCredentialCacheKey KEY =
      new StorageCredentialCacheKey() {
        @Override
        public RealmConfig realmConfig() {
          return REALM_CONFIG;
        }

        @Override
        public StorageAccessConfig load() {
          return StorageAccessConfig.builder()
              .put(StorageAccessProperty.AWS_KEY_ID, "key")
              .put(StorageAccessProperty.AWS_SESSION_TOKEN_EXPIRES_AT_MS, "9999999999999")
              .build();
        }
      };

  @Test
  void cacheHitsAndMissesAreReportedToTheMeterRegistry() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    StorageCredentialCache cache =
        new ServiceProducers().storageCredentialCache(() -> 10_000, registry);

    cache.getOrLoad(KEY);
    cache.getOrLoad(KEY);
    cache.getOrLoad(KEY);

    Assertions.assertThat(gets(registry, "miss")).isEqualTo(1.0);
    Assertions.assertThat(gets(registry, "hit")).isEqualTo(2.0);
    Assertions.assertThat(
            registry
                .get("cache.loads")
                .tag("cache", "storage-credentials")
                .tag("result", "success")
                .timer()
                .count())
        .isEqualTo(1L);
  }

  @Test
  void maxEntriesIsReported() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();

    new ServiceProducers().storageCredentialCache(() -> 10_000, registry);

    Assertions.assertThat(
            registry.get("max_entries").tag("cache", "storage-credentials").gauge().value())
        .isEqualTo(10_000.0);
  }

  private static double gets(SimpleMeterRegistry registry, String result) {
    return registry
        .get("cache.gets")
        .tag("cache", "storage-credentials")
        .tag("result", result)
        .counter()
        .count();
  }
}
