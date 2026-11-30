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

import java.util.List;
import java.util.Optional;
import org.apache.iceberg.CatalogProperties;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.storage.CredentialVendingContext;
import org.apache.polaris.core.storage.LocationGrant;
import org.apache.polaris.core.storage.PolarisStorageIntegration;
import org.apache.polaris.core.storage.StorageAccessConfig;
import org.apache.polaris.core.storage.StorageAccessProperty;
import org.apache.polaris.core.storage.hf.HfStorageConfigurationInfo;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Vends the Hugging Face access token a client needs to read and write the files of a catalog's
 * tables, and the {@link org.apache.iceberg.io.FileIO} implementation that can address {@code
 * hf://buckets/...} locations.
 *
 * <p>Nothing is minted here: Hugging Face issues no short-lived, no prefix-scoped and no
 * downscopable bucket credential, so the vended credential is the server-held token for the
 * catalog's storage name, unchanged. A vended credential therefore has these limits, which no
 * Polaris configuration can remove:
 *
 * <ul>
 *   <li>It carries the token's whole reach, not the table locations Polaris authorized. A client
 *       can use it on every bucket and namespace the token can reach, and the allowed-location
 *       checks are then the only boundary Polaris enforces.
 *   <li>It never expires from Polaris' point of view, so no refresh endpoint is vended and {@code
 *       STORAGE_CREDENTIAL_DURATION_SECONDS} does not apply. Revoking the token at the Hub ends it.
 *   <li>The tokens are server-wide: every realm with a catalog whose storage name resolves to one
 *       uses it.
 * </ul>
 *
 * <p>The alternative, addressed by {@link HfFileIO} through OpenDAL, is a token rather than an S3
 * access key pair. That gives the client the whole Hugging Face API, not only bucket data. An
 * operator who needs the narrower reach can register the bucket as an S3 catalog that points at
 * {@code https://<namespace>.s3.hf.co} instead.
 */
public class HfCredentialsStorageIntegration implements PolarisStorageIntegration {

  private static final Logger LOGGER =
      LoggerFactory.getLogger(HfCredentialsStorageIntegration.class);

  private final HfTokenResolver tokenResolver;
  private final Optional<String> endpoint;
  private final RealmConfig realmConfig;
  private final HfStorageConfigurationInfo storageConfig;

  public HfCredentialsStorageIntegration(
      @NonNull HfTokenResolver tokenResolver,
      @NonNull Optional<String> endpoint,
      @NonNull RealmConfig realmConfig,
      @NonNull HfStorageConfigurationInfo storageConfig) {
    this.tokenResolver = tokenResolver;
    this.endpoint = endpoint.filter(value -> !value.isBlank());
    this.realmConfig = realmConfig;
    this.storageConfig = storageConfig;
  }

  @Override
  public StorageAccessConfig getStorageAccessConfig(
      @NonNull List<LocationGrant> grants,
      @NonNull Optional<String> refreshEndpoint,
      @NonNull CredentialVendingContext context) {
    String storageName = HfTokenResolver.effectiveStorageName(realmConfig, storageConfig);
    String token =
        tokenResolver.resolve(storageName).orElseThrow(() -> noToken(storageName, context));

    StorageAccessConfig.Builder builder = StorageAccessConfig.builder();
    builder.put(StorageAccessProperty.HF_TOKEN, token);
    endpoint.ifPresent(value -> builder.put(StorageAccessProperty.HF_ENDPOINT, value));
    // Clients build their FileIO from the properties of the load-table response. Vanilla
    // ResolvingFileIO has no mapping for the hf scheme and falls back to HadoopFileIO, which cannot
    // read hf:// locations, so the response names the FileIO this extension provides. Clients need
    // this extension on their classpath for it to resolve.
    builder.putExtraProperty(
        CatalogProperties.FILE_IO_IMPL, HfStorageConfigurationInfo.FILE_IO_IMPL_CLASS_NAME);
    // No refresh endpoint: the vended credential never expires from Polaris' point of view.
    return builder.build();
  }

  /**
   * Reports a vend attempt against a storage name the server holds no token for. The catalog passed
   * a token check at create and update, so the server configuration changed afterwards, for example
   * a removed token or a changed {@code RESOLVE_CREDENTIALS_BY_STORAGE_NAME}. That is a server-side
   * failure, not a bad request, so this is an {@link IllegalStateException}. The exception message
   * reaches the client, so it names no server property. The WARN line holds the detailed message,
   * which names the property an operator has to set.
   */
  private static IllegalStateException noToken(
      @Nullable String storageName, CredentialVendingContext context) {
    LOGGER.warn(
        "{} (catalog {})",
        HfTokenResolver.missingTokenMessage(storageName),
        context.catalogName().orElse("<none>"));
    return new IllegalStateException(
        storageName == null
            ? "No Hugging Face access token is configured on the server"
            : "Storage name '"
                + storageName
                + "' has no Hugging Face access token configured on the server");
  }
}
