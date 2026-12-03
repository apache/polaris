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
import com.azure.storage.common.StorageSharedKeyCredential;
import java.util.Set;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.storage.StorageAccessConfig;
import org.apache.polaris.core.storage.cache.StorageCredentialCacheKey;
import org.apache.polaris.immutables.PolarisImmutable;
import org.immutables.value.Value;
import org.jspecify.annotations.Nullable;

/**
 * Cache key for vended Azure SAS credentials. Azure SAS tokens do not support session tags, so
 * principal and credential vending context are never included.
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

  // ---- aux: app-scoped invariants, excluded from equals/hashCode ----

  @Value.Parameter(order = 6)
  @Value.Auxiliary
  TokenCredential credential();

  @Override
  @Value.Parameter(order = 7)
  @Value.Auxiliary
  RealmConfig realmConfig();

  /**
   * An optional storage account key credential. When it is for the storage account of the requested
   * location, the SAS is signed with the account key instead of a user delegation key.
   */
  @Value.Parameter(order = 8)
  @Value.Auxiliary
  @Nullable StorageSharedKeyCredential sharedKeyCredential();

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
      TokenCredential credential,
      RealmConfig realmConfig) {
    return of(
        realmId,
        storageConfig,
        allowedListAction,
        allowedReadLocations,
        allowedWriteLocations,
        credential,
        realmConfig,
        null);
  }

  static AzureStorageCredentialCacheKey of(
      String realmId,
      AzureStorageConfigurationInfo storageConfig,
      boolean allowedListAction,
      Set<String> allowedReadLocations,
      Set<String> allowedWriteLocations,
      TokenCredential credential,
      RealmConfig realmConfig,
      @Nullable StorageSharedKeyCredential sharedKeyCredential) {
    return ImmutableAzureStorageCredentialCacheKey.of(
        realmId,
        storageConfig,
        allowedListAction,
        allowedReadLocations,
        allowedWriteLocations,
        credential,
        realmConfig,
        sharedKeyCredential);
  }
}
