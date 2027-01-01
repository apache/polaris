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
package org.apache.polaris.core.storage.azure;

import com.azure.core.credential.TokenCredential;
import java.util.Optional;
import java.util.Set;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.storage.StorageAccessConfig;
import org.apache.polaris.core.storage.cache.StorageCredentialCacheKey;
import org.apache.polaris.immutables.PolarisImmutable;
import org.immutables.value.Value;

/**
 * Cache key for vended Azure SAS credentials. Azure SAS tokens do not support session tags, so the
 * credential vending context is not included, except for the principal name if {@code
 * AZURE_PER_PRINCIPAL_CREDENTIAL_CACHING_ENABLED} is set.
 */
@PolarisImmutable
public interface AzureStorageCredentialCacheKey extends StorageCredentialCacheKey {

  // ---- data fields: part of equals/hashCode ----

  @Value.Parameter(order = 1)
  String realmId();

  @Value.Parameter(order = 2)
  AzureStorageConfigurationInfo storageConfig();

  @Value.Parameter(order = 3)
  boolean allowedListAction();

  @Value.Parameter(order = 4)
  Set<String> allowedReadLocations();

  @Value.Parameter(order = 5)
  Set<String> allowedWriteLocations();

  /**
   * The requesting principal name if {@code AZURE_PER_PRINCIPAL_CREDENTIAL_CACHING_ENABLED} is set,
   * otherwise empty. It is not part of the SAS token. It only ensures that two principals never
   * share a token, so that the token's {@link StorageAccessConfig#credentialId()} belongs to one
   * principal.
   */
  @Value.Parameter(order = 6)
  Optional<String> principalName();

  // ---- aux: app-scoped invariants, excluded from equals/hashCode ----

  @Value.Parameter(order = 7)
  @Value.Auxiliary
  TokenCredential credential();

  @Override
  @Value.Parameter(order = 8)
  @Value.Auxiliary
  RealmConfig realmConfig();

  @Override
  default StorageAccessConfig load() {
    return AzureCredentialsStorageIntegration.compute(this);
  }

  static AzureStorageCredentialCacheKey of(
      String realmId,
      AzureStorageConfigurationInfo storageConfig,
      boolean allowedListAction,
      Set<String> allowedReadLocations,
      Set<String> allowedWriteLocations,
      Optional<String> principalName,
      TokenCredential credential,
      RealmConfig realmConfig) {
    return ImmutableAzureStorageCredentialCacheKey.of(
        realmId,
        storageConfig,
        allowedListAction,
        allowedReadLocations,
        allowedWriteLocations,
        principalName,
        credential,
        realmConfig);
  }
}
