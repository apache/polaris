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
package org.apache.polaris.core.storage;

import org.jspecify.annotations.NonNull;

/**
 * Builds a {@link PolarisStorageIntegration} for a storage type whose credential vending lives
 * outside this repository's core, such as an extension module.
 *
 * <p>An implementation is a CDI bean, discovered by {@link PolarisStorageIntegrationProvider}, and
 * handles exactly one storage type. The provider is asked for an integration on every request
 * against a catalog of that type, so {@link #integrationFor} must stay cheap: build a new
 * integration per call, do not hold per-catalog state.
 *
 * <p>A storage type with no installed factory cannot vend credentials. The provider reports that as
 * a server-side failure, because the catalog passed its checks when it was created.
 */
public interface PolarisStorageIntegrationFactory {

  /** The storage type this factory handles. */
  PolarisStorageConfigurationInfo.StorageType getStorageType();

  /**
   * Build an integration bound to the given storage configuration.
   *
   * @param storageConfig a configuration of the type this factory handles
   * @throws IllegalArgumentException when the config is not of this factory's storage type
   */
  @NonNull PolarisStorageIntegration integrationFor(
      @NonNull PolarisStorageConfigurationInfo storageConfig);
}
