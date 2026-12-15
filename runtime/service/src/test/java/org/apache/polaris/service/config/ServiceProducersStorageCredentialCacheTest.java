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
import java.time.Duration;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.config.RealmConfigImpl;
import org.apache.polaris.core.storage.StorageAccessConfig;
import org.apache.polaris.core.storage.StorageAccessProperty;
import org.apache.polaris.core.storage.cache.StorageCredentialCache;
import org.apache.polaris.core.storage.cache.StorageCredentialCacheKey;
import org.assertj.core.api.Assertions;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

class ServiceProducersStorageCredentialCacheTest {

  private static final RealmConfig REALM_CONFIG = new RealmConfigImpl(EMPTY_CONFIG, () -> "realm");

  private static final StorageCredentialCacheKey KEY = newKey();

  // Each call returns a key that is not equal to any other, so it gets its own cache entry.
  private static StorageCredentialCacheKey newKey() {
    return new StorageCredentialCacheKey() {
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
  }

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
  void cacheSizeIsReportedAndFollowsTheNumberOfEntries() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    StorageCredentialCache cache =
        new ServiceProducers().storageCredentialCache(() -> 10_000, registry);

    Assertions.assertThat(cacheSize(registry)).isEqualTo(0.0);

    cache.getOrLoad(newKey());
    cache.getOrLoad(newKey());
    cache.getOrLoad(newKey());

    Assertions.assertThat(cacheSize(registry)).isEqualTo(3.0);
  }

  @Test
  void failedLoadsAreReportedToTheMeterRegistry() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    StorageCredentialCache cache =
        new ServiceProducers().storageCredentialCache(() -> 10_000, registry);
    StorageCredentialCacheKey failingKey =
        new StorageCredentialCacheKey() {
          @Override
          public RealmConfig realmConfig() {
            return REALM_CONFIG;
          }

          @Override
          public StorageAccessConfig load() {
            throw new IllegalStateException("cloud provider unavailable");
          }
        };

    Assertions.assertThatThrownBy(() -> cache.getOrLoad(failingKey))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("cloud provider unavailable");

    Assertions.assertThat(loads(registry, "failure")).isEqualTo(1L);
    Assertions.assertThat(loads(registry, "success")).isEqualTo(0L);
    Assertions.assertThat(cacheSize(registry)).isEqualTo(0.0);
  }

  @Test
  void evictionsAreReportedWhenTheCacheIsFull() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();
    StorageCredentialCache cache = new ServiceProducers().storageCredentialCache(() -> 2, registry);

    for (int i = 0; i < 5; i++) {
      cache.getOrLoad(newKey());
    }

    // Caffeine removes the extra entries in the background, so wait for it to finish.
    Awaitility.await()
        .atMost(Duration.ofSeconds(10))
        .untilAsserted(() -> {
          Assertions.assertThat(evictions(registry, "SIZE")).isEqualTo(3L);
          Assertions.assertThat(cacheSize(registry)).isEqualTo(2.0);
        });
  }

  @Test
  void maxEntriesIsNotReported() {
    SimpleMeterRegistry registry = new SimpleMeterRegistry();

    new ServiceProducers().storageCredentialCache(() -> 10_000, registry);

    Assertions.assertThat(registry.find("max_entries").gauge()).isNull();
  }

  private static double cacheSize(SimpleMeterRegistry registry) {
    return registry.get("cache.size").tag("cache", "storage-credentials").gauge().value();
  }

  private static long loads(SimpleMeterRegistry registry, String result) {
    return registry
        .get("cache.loads")
        .tag("cache", "storage-credentials")
        .tag("result", result)
        .timer()
        .count();
  }

  private static long evictions(SimpleMeterRegistry registry, String cause) {
    return registry
        .get("cache.evictions")
        .tag("cache", "storage-credentials")
        .tag("cause", cause)
        .summary()
        .count();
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
