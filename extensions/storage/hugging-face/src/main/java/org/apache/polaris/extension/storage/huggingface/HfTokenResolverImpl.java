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
package org.apache.polaris.extension.storage.huggingface;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.TreeSet;
import org.jspecify.annotations.Nullable;

/**
 * CDI adapter that exposes {@link HfStorageConfiguration} as an {@link HfTokenResolver}. The
 * constructor copies the default token and every named token, so the bean holds no reference to the
 * configuration mapping and the mapping can be reloaded independently.
 */
@ApplicationScoped
public class HfTokenResolverImpl implements HfTokenResolver {

  private final Optional<String> defaultToken;
  private final Map<String, String> namedTokens;

  /**
   * For the client proxy ArC generates for this normal-scoped bean: the proxy subclass needs a
   * no-args constructor. A working instance always comes from the constructor below.
   */
  protected HfTokenResolverImpl() {
    this.defaultToken = Optional.empty();
    this.namedTokens = Map.of();
  }

  @Inject
  public HfTokenResolverImpl(HfStorageConfiguration configuration) {
    this.defaultToken = configuration.token().filter(token -> !token.isBlank());
    Map<String, String> named = new HashMap<>();
    configuration.storages().forEach((storageName, token) -> named.put(storageName, token.token()));
    this.namedTokens = Map.copyOf(named);
  }

  /** For tests and fixtures. */
  public HfTokenResolverImpl(Optional<String> defaultToken, Map<String, String> namedTokens) {
    this.defaultToken = defaultToken;
    this.namedTokens = Map.copyOf(namedTokens);
  }

  @Override
  public Optional<String> resolve(@Nullable String storageName) {
    if (storageName == null) {
      return defaultToken;
    }
    return Optional.ofNullable(namedTokens.get(storageName));
  }

  /** Lists the configured storage names and whether a default token exists. No token material. */
  @Override
  public String toString() {
    return "HfTokenResolverImpl{defaultToken="
        + (defaultToken.isPresent() ? "present" : "absent")
        + ", namedStorages="
        + new TreeSet<>(namedTokens.keySet())
        + "}";
  }
}
