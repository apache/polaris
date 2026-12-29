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
package org.apache.polaris.service.token.signing;

import io.quarkus.runtime.Startup;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.util.HashMap;
import java.util.Map;
import org.apache.polaris.token.signing.SigningKeySet;
import org.apache.polaris.token.signing.SigningKeySets;
import org.apache.polaris.token.signing.SigningKeyUnavailableException;
import org.apache.polaris.token.signing.pem.PemSigningKeySet;

/** Load all configured key sets at startup so invalid settings fail before serving requests. */
@ApplicationScoped
@Startup
public class ConfiguredSigningKeySets implements SigningKeySets {
  private final Map<String, SigningKeySet> keySets;

  @Inject
  public ConfiguredSigningKeySets(TokenSigningConfiguration configuration) {
    Map<String, SigningKeySet> sets = new HashMap<>();
    for (var entry : configuration.keySets().entrySet()) {
      String name = entry.getKey();
      var config = entry.getValue();
      if (name.isBlank()) {
        throw new IllegalArgumentException("Token signing key set name must not be blank");
      }
      if (!"pem".equals(config.type())) {
        throw new IllegalArgumentException(
            "Unsupported token signing key set type '" + config.type() + "' for " + name);
      }
      var pem = config.pem();
      String property = "polaris.token-signing.key-sets." + name;
      try {
        sets.put(
            name,
            new PemSigningKeySet(pem.activeKeyId(), pem.privateKeyFile(), pem.publicKeyFiles()));
      } catch (IllegalArgumentException e) {
        throw new IllegalArgumentException("Invalid " + property + ": " + e.getMessage(), e);
      } catch (SigningKeyUnavailableException e) {
        throw new SigningKeyUnavailableException(
            "Cannot initialize " + property + ": " + e.getMessage(), e);
      }
    }
    this.keySets = Map.copyOf(sets);
  }

  @Override
  public SigningKeySet get(String name) {
    SigningKeySet set = keySets.get(name);
    if (set == null) {
      throw new IllegalArgumentException("Unknown token signing key set: " + name);
    }
    return set;
  }
}
