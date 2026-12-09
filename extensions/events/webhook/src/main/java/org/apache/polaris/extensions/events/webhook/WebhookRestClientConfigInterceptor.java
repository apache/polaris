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
package org.apache.polaris.extensions.events.webhook;

import io.smallrye.config.ConfigSourceInterceptor;
import io.smallrye.config.ConfigSourceInterceptorContext;
import io.smallrye.config.ConfigValue;
import io.smallrye.config.Priorities;
import jakarta.annotation.Priority;
import java.time.Duration;
import java.util.Locale;
import java.util.Set;

/**
 * Projects {@code polaris.event-listener.webhook.*} onto the Quarkus REST client. Timeouts on that
 * client are milliseconds, while the operator setting is a duration.
 */
@Priority(Priorities.APPLICATION)
public class WebhookRestClientConfigInterceptor implements ConfigSourceInterceptor {

  static final String ENDPOINT = "polaris.event-listener.webhook.endpoint";
  static final String TIMEOUT = "polaris.event-listener.webhook.timeout";
  private static final String FALLBACK_URL = "http://127.0.0.1:9";
  private static final String DEFAULT_TIMEOUT = "10s";

  private static final Set<String> URLS =
      Set.of(
          "quarkus.rest-client.polaris-webhook.url",
          "quarkus.rest-client.\"polaris-webhook\".url",
          "quarkus.rest-client.\"org.apache.polaris.extensions.events.webhook.WebhookHttpClient\".url");

  private static final Set<String> TIMEOUTS =
      Set.of(
          "quarkus.rest-client.polaris-webhook.connect-timeout",
          "quarkus.rest-client.polaris-webhook.read-timeout",
          "quarkus.rest-client.\"polaris-webhook\".connect-timeout",
          "quarkus.rest-client.\"polaris-webhook\".read-timeout",
          "quarkus.rest-client.\"org.apache.polaris.extensions.events.webhook.WebhookHttpClient\".connect-timeout",
          "quarkus.rest-client.\"org.apache.polaris.extensions.events.webhook.WebhookHttpClient\".read-timeout");

  @Override
  public ConfigValue getValue(ConfigSourceInterceptorContext context, String name) {
    if (URLS.contains(name)) {
      String endpoint = value(context, ENDPOINT);
      return override(name, endpoint == null || endpoint.isBlank() ? FALLBACK_URL : endpoint);
    }
    if (TIMEOUTS.contains(name)) {
      String timeout = value(context, TIMEOUT);
      return override(name, Long.toString(toMillis(timeout == null ? DEFAULT_TIMEOUT : timeout)));
    }
    return context.proceed(name);
  }

  private static String value(ConfigSourceInterceptorContext context, String name) {
    ConfigValue configValue = context.proceed(name);
    return configValue == null ? null : configValue.getValue();
  }

  private static ConfigValue override(String name, String value) {
    return ConfigValue.builder().withName(name).withValue(value).build();
  }

  static long toMillis(String raw) {
    String value = raw.trim();
    try {
      return Long.parseLong(value);
    } catch (NumberFormatException ignored) {
      // Duration forms below.
    }
    String lower = value.toLowerCase(Locale.ROOT);
    if (lower.startsWith("pt")) {
      return Duration.parse(value.toUpperCase(Locale.ROOT)).toMillis();
    }
    if (lower.endsWith("ms")) {
      return Long.parseLong(lower.substring(0, lower.length() - 2).trim());
    }
    if (lower.endsWith("s")) {
      return Duration.ofSeconds(Long.parseLong(lower.substring(0, lower.length() - 1).trim()))
          .toMillis();
    }
    if (lower.endsWith("m")) {
      return Duration.ofMinutes(Long.parseLong(lower.substring(0, lower.length() - 1).trim()))
          .toMillis();
    }
    if (lower.endsWith("h")) {
      return Duration.ofHours(Long.parseLong(lower.substring(0, lower.length() - 1).trim()))
          .toMillis();
    }
    return Duration.parse(value).toMillis();
  }
}
