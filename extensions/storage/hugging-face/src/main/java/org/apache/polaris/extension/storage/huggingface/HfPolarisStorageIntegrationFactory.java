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
import java.util.Optional;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.storage.PolarisStorageConfigurationInfo;
import org.apache.polaris.core.storage.PolarisStorageIntegration;
import org.apache.polaris.core.storage.PolarisStorageIntegrationFactory;
import org.apache.polaris.core.storage.hf.HfStorageConfigurationInfo;
import org.jspecify.annotations.NonNull;

/**
 * Contributes the Hugging Face credential integration to the server. {@code
 * PolarisStorageIntegrationProvider} resolves the factory for each storage type at startup, so a
 * server that assembles this extension can vend credentials for an {@code HF} catalog, and a server
 * that does not fails with a clear message when one is used.
 *
 * <p>The bean builds a new integration per call and holds no per-catalog state, as {@link
 * PolarisStorageIntegrationFactory} requires. The injected {@link RealmConfig} is request scoped,
 * so the ArC client proxy behind it repopulates the realm of the current request.
 */
@ApplicationScoped
public class HfPolarisStorageIntegrationFactory implements PolarisStorageIntegrationFactory {

  private final HfTokenResolver tokenResolver;
  private final Optional<String> endpoint;
  private final RealmConfig realmConfig;

  /**
   * For the client proxy ArC generates for this normal-scoped bean: the proxy subclass needs a
   * no-args constructor. A working instance always comes from the constructor below.
   */
  protected HfPolarisStorageIntegrationFactory() {
    this.tokenResolver = null;
    this.endpoint = Optional.empty();
    this.realmConfig = null;
  }

  @Inject
  public HfPolarisStorageIntegrationFactory(
      HfTokenResolver tokenResolver,
      HfStorageConfiguration configuration,
      RealmConfig realmConfig) {
    this.tokenResolver = tokenResolver;
    this.endpoint = configuration.endpoint();
    this.realmConfig = realmConfig;
  }

  @Override
  public PolarisStorageConfigurationInfo.StorageType getStorageType() {
    return PolarisStorageConfigurationInfo.StorageType.HF;
  }

  @Override
  public @NonNull PolarisStorageIntegration integrationFor(
      @NonNull PolarisStorageConfigurationInfo storageConfig) {
    if (!(storageConfig instanceof HfStorageConfigurationInfo hfConfig)) {
      throw new IllegalArgumentException(
          "Expected a Hugging Face storage config, got " + storageConfig.getClass().getName());
    }
    return new HfCredentialsStorageIntegration(tokenResolver, endpoint, realmConfig, hfConfig);
  }
}
