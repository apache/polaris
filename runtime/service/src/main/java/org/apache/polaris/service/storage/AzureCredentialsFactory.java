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
package org.apache.polaris.service.storage;

import com.azure.core.credential.TokenCredential;
import com.azure.identity.ClientSecretCredentialBuilder;
import com.azure.identity.DefaultAzureCredentialBuilder;
import com.azure.storage.common.StorageSharedKeyCredential;
import com.google.common.base.Preconditions;
import com.google.common.base.Suppliers;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;
import org.apache.polaris.core.config.FeatureConfiguration;
import org.apache.polaris.core.config.ProductionReadinessCheck;
import org.apache.polaris.core.config.ProductionReadinessCheck.Error;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.storage.azure.AzureCredential;
import org.apache.polaris.core.storage.azure.AzureStorageConfigurationInfo;
import org.apache.polaris.service.storage.StorageConfiguration.AzureStorageConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Selects the Azure credential of a storage configuration from the {@code polaris.storage.azure}
 * properties, or the {@code DefaultAzureCredential} chain when none apply. A new credential is
 * built on every call, except the {@code DefaultAzureCredential}, which is built once and shared:
 * it remembers which credential of its chain works, and that credential caches its tokens. The
 * vended credentials are cached by the caller.
 *
 * <p>Credential construction errors are reported by means of {@link IllegalStateException} to
 * induce 500 reposes at the API level, which normally do not expose error details to API clients.
 * Reporting 400 (Bad Request) errors can be confusing to clients that use catalog APIs with
 * credential vending, because Catalog configuration and {@link StorageConfiguration} are outside
 * the scope of those APIs. Similarly, {@link IllegalArgumentException} can expose failure details
 * to clients, which are not supposed to know anything about the low-level server configuration.
 */
@ApplicationScoped
public class AzureCredentialsFactory {
  private static final Logger LOGGER = LoggerFactory.getLogger(AzureCredentialsFactory.class);

  private final StorageConfiguration config;
  private final RealmConfig realmConfig;
  private final Supplier<TokenCredential> defaultCredential =
      Suppliers.memoize(() -> new DefaultAzureCredentialBuilder().build());

  /**
   * For the client proxy ArC generates for this normal-scoped bean: the proxy subclass needs a
   * no-args constructor. A working instance always comes from the constructor below.
   */
  @SuppressWarnings("unused") // needed for CDI
  protected AzureCredentialsFactory() {
    this.config = null;
    this.realmConfig = null;
  }

  @Inject
  AzureCredentialsFactory(StorageConfiguration storageConfiguration, RealmConfig realmConfig) {
    this.config = storageConfiguration;
    this.realmConfig = realmConfig;
  }

  /**
   * Returns the credential of the storage configuration. With {@code
   * RESOLVE_CREDENTIALS_BY_STORAGE_NAME}, a storage name selects its named credential and never
   * falls back. Otherwise the unnamed properties are used if set, else the {@code
   * DefaultAzureCredential} chain.
   */
  AzureCredential credential(AzureStorageConfigurationInfo storageConfig) {
    if (realmConfig == null || config == null) {
      throw new IllegalStateException("AzureCredentialsFactory was not initialized");
    }

    Optional<AzureStorageConfig> named;
    String storageName = storageConfig.getStorageName();
    if (storageName == null
        || !realmConfig.getConfig(FeatureConfiguration.RESOLVE_CREDENTIALS_BY_STORAGE_NAME)) {
      named = config.azure(null);
    } else {
      named = config.azure(storageName);
      Preconditions.checkState(
          named.isPresent(),
          "Named Azure storage credentials are not configured for " + storageName);
    }

    try {
      if (named.isPresent()) {
        if (named.get().hasKey()) {
          return new AzureCredential(
              new StorageSharedKeyCredential(
                  named.get().accountName().orElseThrow(), named.get().accountKey().orElseThrow()));
        } else if (named.get().hasPrincipal()) {
          String requested = storageConfig.getTenantId();
          if (!named.get().tenantId().orElseThrow().equalsIgnoreCase(requested)) {
            throw new IllegalArgumentException(
                "The tenantId of this storage configuration does not match the tenant configured for storage name '"
                    + storageName
                    + "'");
          }
          return new AzureCredential(
              new ClientSecretCredentialBuilder()
                  .tenantId(named.get().tenantId().orElseThrow())
                  .clientId(named.get().clientId().orElseThrow())
                  .clientSecret(named.get().clientSecret().orElseThrow())
                  .build());
        }
      }

      return new AzureCredential(defaultCredential.get());
    } catch (RuntimeException ex) {
      LOGGER.error("Unable to obtain base Azure credential for storage name: " + storageName, ex);
      throw new IllegalStateException("Invalid Azure credential config", ex);
    }
  }

  @Produces
  public ProductionReadinessCheck check() {
    if (config == null) {
      return ProductionReadinessCheck.of(
          Error.ofSevere("Azure credentials factory not initialized", "none"));
    }

    return ProductionReadinessCheck.of(
        config.azure().entrySet().stream()
            .map(e -> {
              List<String> accountProperties = e.getValue().providedAccountProperties(e.getKey());
              List<String> principalProperties =
                  e.getValue().providedPrincipalProperties(e.getKey());
              if (!accountProperties.isEmpty() && !principalProperties.isEmpty()) {
                return Error.ofSevere(
                    "Only tenant-id, client-id, client-secret or account-name, account-key can be set,"
                        + " but not both groups",
                    accountProperties.getFirst());
              }

              if (!principalProperties.isEmpty() && principalProperties.size() != 3) {
                return Error.ofSevere(
                    "All three tenant-id, client-id, client-secret properties should be set together",
                    principalProperties.getFirst());
              }

              if (!accountProperties.isEmpty() && accountProperties.size() != 2) {
                return Error.ofSevere(
                    "Both account-name and account-key should be set together",
                    accountProperties.getFirst());
              }
              return null;
            })
            .filter(Objects::nonNull)
            .toList());
  }
}
