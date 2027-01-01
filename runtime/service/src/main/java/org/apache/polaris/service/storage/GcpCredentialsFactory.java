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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.polaris.service.storage.StorageConfiguration.DEFAULT_NAME_KEY;

import com.fasterxml.jackson.core.json.JsonReadFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.google.auth.oauth2.ExternalAccountCredentials;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.common.base.Strings;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import org.apache.polaris.core.config.FeatureConfiguration;
import org.apache.polaris.core.config.ProductionReadinessCheck;
import org.apache.polaris.core.config.ProductionReadinessCheck.Error;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.storage.gcp.GcpStorageConfigurationInfo;
import org.apache.polaris.service.storage.StorageConfiguration.GcpStorageConfig;

/**
 * Selects the GCP credentials of a storage configuration from the {@code polaris.storage.gcp}
 * properties. In order: the credentials of the storage name, the unnamed credentials, the GCP
 * access token, the application default credentials. Credentials read from a file or a property are
 * loaded the first time they are used and then shared; a failed load is retried on the next use.
 * The vended credentials are cached by the caller.
 *
 * <p>The error messages can reach API clients, so they never include a configured value.
 */
@ApplicationScoped
public class GcpCredentialsFactory {

  private static final String CREDENTIALS_FILE = "credentials-file";
  private static final String CREDENTIALS = "credentials";

  // When the content is set in application.properties, the \n escapes of the private key become
  // real line breaks, which strict JSON rejects inside a string.
  private static final ObjectMapper MAPPER =
      JsonMapper.builder().enable(JsonReadFeature.ALLOW_UNESCAPED_CONTROL_CHARS).build();

  private final StorageConfiguration storageConfiguration;
  private final RealmConfig realmConfig;
  private final Supplier<GoogleCredentials> defaultCredentials;
  // By storage name; the unnamed credentials are under DEFAULT_NAME_KEY.
  private final Map<String, GoogleCredentials> loadedCredentials = new ConcurrentHashMap<>();

  /**
   * For the client proxy ArC generates for this normal-scoped bean: the proxy subclass needs a
   * no-args constructor. A working instance always comes from the constructor below.
   */
  protected GcpCredentialsFactory() {
    this.storageConfiguration = null;
    this.realmConfig = null;
    this.defaultCredentials = null;
  }

  @Inject
  GcpCredentialsFactory(
      StorageConfiguration storageConfiguration, RealmConfig realmConfig, Clock clock) {
    this.storageConfiguration = storageConfiguration;
    this.realmConfig = realmConfig;
    // The GCP access token or the application default credentials, built once.
    this.defaultCredentials = storageConfiguration.gcpCredentialsSupplier(clock);
  }

  /**
   * Returns the credentials of the storage configuration. With {@code
   * RESOLVE_CREDENTIALS_BY_STORAGE_NAME}, a storage name selects its named credentials and never
   * falls back; an empty name counts as no name. Otherwise the unnamed credentials are used if set,
   * else the GCP access token or the application default credentials.
   */
  GoogleCredentials credentials(GcpStorageConfigurationInfo storageConfig) {
    String storageName = storageConfig.getStorageName();
    if (!Strings.isNullOrEmpty(storageName)
        && realmConfig.getConfig(FeatureConfiguration.RESOLVE_CREDENTIALS_BY_STORAGE_NAME)) {
      // Attribution may replace the source credentials with a per-principal federated identity: it
      // does when the storage has a gcpServiceAccount and the request has a principal, and falls
      // back to the source credentials otherwise. A storage name would then apply only to some
      // requests, so refuse the combination rather than ignore either setting.
      if (realmConfig.getConfig(FeatureConfiguration.GCS_PRINCIPAL_ATTRIBUTION_ENABLED)) {
        throw new IllegalStateException(
            "Storage name '"
                + storageName
                + "' cannot be used while GCS_PRINCIPAL_ATTRIBUTION_ENABLED is true");
      }
      GcpStorageConfig named =
          storageConfiguration
              .gcp(storageName)
              .orElseThrow(() ->
                  new IllegalStateException(
                      "Storage name '" + storageName + "' is not configured on the server"));
      return loaded(storageName, named);
    }
    // Blank properties count as not set, so they still select the default credentials.
    return storageConfiguration
        .gcp(null)
        .filter(GcpCredentialsFactory::hasCredentials)
        .map(unnamed -> loaded(DEFAULT_NAME_KEY, unnamed))
        .orElseGet(defaultCredentials);
  }

  /** Reports GCP credentials properties that cannot be used, or that are ignored. */
  @Produces
  public ProductionReadinessCheck check() {
    List<Error> errors = new ArrayList<>();
    storageConfiguration
        .gcp()
        .forEach((name, gcp) -> {
          boolean bothSet = gcp.credentialsFile().isPresent() && gcp.credentials().isPresent();
          if (bothSet || (!DEFAULT_NAME_KEY.equals(name) && !hasCredentials(gcp))) {
            errors.add(Error.ofSevere(exactlyOneMessage(name), property(name, CREDENTIALS_FILE)));
          }
        });
    if (storageConfiguration.gcpAccessToken().isPresent()
        && storageConfiguration
            .gcp(null)
            .filter(GcpCredentialsFactory::hasCredentials)
            .isPresent()) {
      errors.add(
          Error.of(
              "The GCP access token is ignored because polaris.storage.gcp.credentials-file or "
                  + "polaris.storage.gcp.credentials is set.",
              "polaris.storage.gcp.token"));
    }
    return ProductionReadinessCheck.of(errors);
  }

  private static boolean hasCredentials(GcpStorageConfig gcp) {
    return gcp.credentialsFile().isPresent() || gcp.credentials().isPresent();
  }

  private static String property(String name, String property) {
    return "polaris.storage.gcp." + (DEFAULT_NAME_KEY.equals(name) ? "" : name + ".") + property;
  }

  private static String exactlyOneMessage(String name) {
    return "Exactly one of "
        + property(name, CREDENTIALS_FILE)
        + " and "
        + property(name, CREDENTIALS)
        + " must be set.";
  }

  private GoogleCredentials loaded(String name, GcpStorageConfig gcp) {
    // A failed load throws out of computeIfAbsent and stores nothing.
    return loadedCredentials.computeIfAbsent(name, key -> load(key, gcp));
  }

  private static GoogleCredentials load(String name, GcpStorageConfig gcp) {
    Optional<Path> credentialsFile = gcp.credentialsFile();
    Optional<String> credentials = gcp.credentials();
    if (credentialsFile.isPresent() == credentials.isPresent()) {
      throw new IllegalStateException(exactlyOneMessage(name));
    }
    if (credentials.isPresent()) {
      return parse(property(name, CREDENTIALS), credentials.get().getBytes(UTF_8));
    }
    String property = property(name, CREDENTIALS_FILE);
    byte[] content;
    try {
      content = Files.readAllBytes(credentialsFile.get());
    } catch (IOException e) {
      // The cause names the file, for the server log. The message names only the property.
      throw new IllegalStateException(
          "Failed to read GCP credentials from " + property + ": " + e.getClass().getSimpleName(),
          e);
    }
    return parse(property, content);
  }

  private static GoogleCredentials parse(String property, byte[] content) {
    try {
      String type = MAPPER.readTree(content).path("type").asText();
      InputStream stream = new ByteArrayInputStream(content);
      if ("service_account".equals(type)) {
        return ServiceAccountCredentials.fromStream(stream);
      }
      if ("external_account".equals(type)) {
        return ExternalAccountCredentials.fromStream(stream);
      }
    } catch (IOException | RuntimeException e) {
      // No cause, even for the server log: parser and library messages can repeat the content.
      throw new IllegalStateException(
          "Failed to load GCP credentials from " + property + ": " + e.getClass().getSimpleName());
    }
    throw new IllegalStateException(
        "Unsupported GCP credentials in "
            + property
            + ": only service_account and external_account credentials are accepted");
  }
}
