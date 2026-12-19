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

import io.smallrye.config.ConfigSourceInterceptorContext;
import io.smallrye.config.FallbackConfigSourceInterceptor;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.polaris.persistence.nosql.api.cache.CacheConfig;

/**
 * Provides fallback mappings from the legacy {@code polaris.persistence.*} names of the {@link
 * PersistenceParams} and {@link CacheConfig} properties to their current {@code
 * polaris.persistence.nosql.*} names. When a current property is not set, its value is
 * transparently read from the legacy property.
 */
public class LegacyPersistenceParamsInterceptor extends FallbackConfigSourceInterceptor {

  private static final Map<String, String> FALLBACKS =
      Map.ofEntries(
          legacy("reference-previous-head-count"),
          legacy("max-index-stripes"),
          legacy("max-embedded-index-size"),
          legacy("max-index-stripe-size"),
          legacy("retry.timeout"),
          legacy("retry.retries"),
          legacy("retry.initial-sleep-lower"),
          legacy("retry.initial-sleep-upper"),
          legacy("retry.max-sleep"),
          legacy("retry.fair-retries"),
          legacy("bucketized-bulk-fetch-size"),
          legacy("max-serialized-value-size"),
          legacy("cache.enable"),
          legacy("cache.reference-ttl"),
          legacy("cache.reference-negative-ttl"),
          legacy("cache.sizing.fraction-of-max-heap-size"),
          legacy("cache.sizing.fraction-min-size"),
          legacy("cache.sizing.fraction-adjustment"),
          legacy("cache.sizing.fixed-size"),
          legacy("cache.sizing.cache-capacity-overshoot"));

  private static final Map<String, String> CURRENT_NAMES =
      FALLBACKS.entrySet().stream()
          .collect(Collectors.toMap(Map.Entry::getValue, Map.Entry::getKey));

  public LegacyPersistenceParamsInterceptor() {
    super(FALLBACKS);
  }

  /**
   * Lists the current name instead of a legacy name. The legacy names are under the {@code
   * polaris.persistence} prefix of other config mappings, which would reject them as unknown
   * properties.
   */
  @Override
  public Iterator<String> iterateNames(ConfigSourceInterceptorContext context) {
    Set<String> names = new HashSet<>();
    context
        .iterateNames()
        .forEachRemaining(name -> names.add(CURRENT_NAMES.getOrDefault(name, name)));
    return names.iterator();
  }

  private static Map.Entry<String, String> legacy(String name) {
    return entry("polaris.persistence.nosql." + name, "polaris.persistence." + name);
  }
}
