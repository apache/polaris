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

package org.apache.polaris.service.catalog.io;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import jakarta.enterprise.context.RequestScoped;
import jakarta.inject.Inject;
import java.time.Clock;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.polaris.core.StructuredLogKeys;
import org.apache.polaris.core.auth.PolarisPrincipal;
import org.apache.polaris.core.config.FeatureConfiguration;
import org.apache.polaris.core.context.CallContext;
import org.apache.polaris.core.context.RealmContext;
import org.apache.polaris.core.entity.PolarisEntity;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.persistence.PolarisResolvedPathWrapper;
import org.apache.polaris.core.rest.NamespaceUtils;
import org.apache.polaris.core.storage.CredentialVendingContext;
import org.apache.polaris.core.storage.LocationGrant;
import org.apache.polaris.core.storage.PolarisStorageActions;
import org.apache.polaris.core.storage.PolarisStorageIntegration;
import org.apache.polaris.core.storage.PolarisStorageIntegration.StagedCredentialRequest;
import org.apache.polaris.core.storage.PolarisStorageIntegrationProvider;
import org.apache.polaris.core.storage.StorageAccessConfig;
import org.jspecify.annotations.NonNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Request-scoped entry point for vending scoped storage credentials. Resolves the storage
 * integration for the given entity path via {@link PolarisStorageIntegrationProvider}, builds a
 * {@link CredentialVendingContext} from the resolved entity path and request-scoped state (or, for
 * background tasks, from the catalog name and table identifier the task carries), and delegates to
 * the integration.
 */
@RequestScoped
public class StorageAccessConfigProvider {

  private static final Logger LOGGER = LoggerFactory.getLogger(StorageAccessConfigProvider.class);

  private final CallContext callContext;
  private final PolarisPrincipal polarisPrincipal;
  private final RealmContext realmContext;
  private final PolarisStorageIntegrationProvider storageIntegrationProvider;
  private final Clock clock;

  @Inject
  public StorageAccessConfigProvider(
      CallContext callContext,
      PolarisPrincipal polarisPrincipal,
      RealmContext realmContext,
      PolarisStorageIntegrationProvider storageIntegrationProvider,
      Clock clock) {
    this.callContext = callContext;
    this.polarisPrincipal = polarisPrincipal;
    this.realmContext = realmContext;
    this.storageIntegrationProvider = storageIntegrationProvider;
    this.clock = clock;
  }

  public StorageAccessConfig getStorageAccessConfig(
      @NonNull TableIdentifier tableIdentifier,
      @NonNull Set<String> tableLocations,
      @NonNull Set<PolarisStorageActions> storageActions,
      @NonNull Optional<String> refreshCredentialsEndpoint,
      @NonNull PolarisResolvedPathWrapper resolvedPath) {
    List<PolarisEntity> resolvedEntityPath = resolvedPath.getRawFullPath();
    return getStorageAccessConfig(
        tableIdentifier,
        resolvedEntityPath,
        tableLocations,
        storageActions,
        refreshCredentialsEndpoint,
        buildCredentialVendingContext(resolvedEntityPath));
  }

  public StorageAccessConfig getStagedStorageAccessConfig(
      TableIdentifier identifier,
      String location,
      PolarisResolvedPathWrapper resolvedPath,
      StagedCredentialRequest request,
      Optional<String> refreshEndpoint) {
    if (callContext
        .getRealmConfig()
        .getConfig(FeatureConfiguration.SKIP_CREDENTIAL_SUBSCOPING_INDIRECTION)) {
      throw new UnsupportedOperationException("Staged refresh requires scoped credential vending");
    }
    List<PolarisEntity> path = resolvedPath.getRawFullPath();
    PolarisStorageIntegration integration = storageIntegrationProvider.getStorageIntegration(path);
    if (integration == null) {
      throw new UnsupportedOperationException(
          "Staged refresh requires a configured storage integration");
    }
    Optional<String> catalogName =
        path.stream()
            .findFirst()
            .filter(entity -> entity.getType() == PolarisEntityType.CATALOG)
            .map(PolarisEntity::getName);
    StorageAccessConfig access =
        integration.getStagedStorageAccessConfig(
            new LocationGrant(Set.of(location), Set.of(PolarisStorageActions.ALL)),
            buildCredentialVendingContext(
                catalogName, identifier.namespace(), Optional.of(identifier.name())),
            request,
            refreshEndpoint,
            clock);
    if (!request.hasUsableGrant(access, clock.instant())) {
      throw new UnsupportedOperationException(
          "Provider did not issue scoped credentials within the staged deadline");
    }
    return access;
  }

  /**
   * Vends storage credentials for a background task acting on {@code tableIdentifier}. The
   * credential vending context is built from {@code catalogName} and {@code tableIdentifier};
   * {@code resolvedTaskPath} is only used to look up the storage integration.
   */
  public StorageAccessConfig getStorageAccessConfigForTask(
      @NonNull Optional<String> catalogName,
      @NonNull TableIdentifier tableIdentifier,
      @NonNull Set<String> tableLocations,
      @NonNull Set<PolarisStorageActions> storageActions,
      @NonNull PolarisResolvedPathWrapper resolvedTaskPath) {
    return getStorageAccessConfig(
        tableIdentifier,
        resolvedTaskPath.getRawFullPath(),
        tableLocations,
        storageActions,
        Optional.empty(),
        buildCredentialVendingContext(
            catalogName, tableIdentifier.namespace(), Optional.of(tableIdentifier.name())));
  }

  private StorageAccessConfig getStorageAccessConfig(
      @NonNull TableIdentifier tableIdentifier,
      @NonNull List<PolarisEntity> resolvedEntityPath,
      @NonNull Set<String> tableLocations,
      @NonNull Set<PolarisStorageActions> storageActions,
      @NonNull Optional<String> refreshCredentialsEndpoint,
      @NonNull CredentialVendingContext credentialVendingContext) {
    LOGGER
        .atDebug()
        .addKeyValue(StructuredLogKeys.TABLE_IDENTIFIER, tableIdentifier)
        .addKeyValue(StructuredLogKeys.TABLE_LOCATION, tableLocations)
        .log("Fetching client credentials for table");

    boolean skipCredentialSubscopingIndirection =
        callContext
            .getRealmConfig()
            .getConfig(FeatureConfiguration.SKIP_CREDENTIAL_SUBSCOPING_INDIRECTION);
    PolarisStorageIntegration integration =
        skipCredentialSubscopingIndirection
            ? null
            : storageIntegrationProvider.getStorageIntegration(resolvedEntityPath);

    StorageAccessConfig accessConfig;
    if (integration == null) {
      accessConfig = StorageAccessConfig.builder().supportsCredentialVending(false).build();
    } else {
      // Non-delegated loadTable still calls in here to fetch storage extra-properties
      // (endpoint/region/path-style) and passes no actions; treat that as a READ grant so
      // the integration emits a well-formed inline policy rather than calling STS empty-handed.
      Set<PolarisStorageActions> effectiveActions =
          storageActions.isEmpty() ? Set.of(PolarisStorageActions.READ) : storageActions;

      accessConfig =
          integration.getStorageAccessConfig(
              List.of(new LocationGrant(tableLocations, effectiveActions)),
              refreshCredentialsEndpoint,
              credentialVendingContext);
    }

    LOGGER
        .atDebug()
        .addKeyValue(StructuredLogKeys.TABLE_IDENTIFIER, tableIdentifier)
        .addKeyValue(StructuredLogKeys.CREDENTIAL_KEYS, accessConfig.credentials().keySet())
        .addKeyValue(StructuredLogKeys.EXTRA_PROPERTIES, accessConfig.extraProperties())
        .log("Loaded scoped credentials for table");
    if (accessConfig.credentials().isEmpty()) {
      LOGGER.debug("No credentials found for table");
    }
    return accessConfig;
  }

  private CredentialVendingContext buildCredentialVendingContext(
      List<PolarisEntity> resolvedEntityPath) {
    Optional<String> catalogName = Optional.empty();
    Namespace namespace = Namespace.empty();
    Optional<String> tableName = Optional.empty();

    if (!resolvedEntityPath.isEmpty()) {
      // First entity is the catalog; paths not rooted at a catalog leave it unset
      PolarisEntity root = resolvedEntityPath.get(0);
      if (root.getType() == PolarisEntityType.CATALOG) {
        catalogName = Optional.of(root.getName());
      }

      // Last entity is the table/view
      PolarisEntity leaf = resolvedEntityPath.get(resolvedEntityPath.size() - 1);
      if (leaf.getType() == PolarisEntityType.TABLE_LIKE) {
        tableName = Optional.of(leaf.getName());
      }

      // Namespace entities are between catalog and leaf
      if (resolvedEntityPath.size() > 2) {
        namespace =
            Namespace.of(
                resolvedEntityPath.subList(1, resolvedEntityPath.size() - 1).stream()
                    .map(PolarisEntity::getName)
                    .toArray(String[]::new));
      }
    }

    return buildCredentialVendingContext(catalogName, namespace, tableName);
  }

  private CredentialVendingContext buildCredentialVendingContext(
      Optional<String> catalogName, Namespace namespace, Optional<String> tableName) {
    CredentialVendingContext.Builder builder = CredentialVendingContext.builder();

    List<String> sessionTagFields =
        callContext
            .getRealmConfig()
            .getConfig(FeatureConfiguration.SESSION_TAGS_IN_SUBSCOPED_CREDENTIAL);

    builder.realm(Optional.of(realmContext.getRealmIdentifier()));
    builder.catalogName(catalogName);
    // The single place where a namespace becomes the dot-separated string documented on
    // CredentialVendingContext#namespace, so request and task paths stay consistent. Note that a
    // level containing a dot is indistinguishable from nested levels in this value.
    builder.namespace(
        namespace.isEmpty()
            ? Optional.empty()
            : Optional.of(NamespaceUtils.joinNamespace(namespace, ".")));
    builder.tableName(tableName);

    builder.principalName(Optional.of(polarisPrincipal.getName()));

    Set<String> roles = polarisPrincipal.getRoles();
    if (roles != null && !roles.isEmpty()) {
      String rolesString = roles.stream().sorted().collect(Collectors.joining(","));
      builder.activatedRoles(Optional.of(rolesString));
    }

    if (sessionTagFields.contains(FeatureConfiguration.SESSION_TAG_FIELD_TRACE_ID)) {
      builder.traceId(getCurrentTraceId());
    }

    return builder.build();
  }

  private Optional<String> getCurrentTraceId() {
    SpanContext spanContext = Span.current().getSpanContext();
    if (spanContext.isValid()) {
      return Optional.of(spanContext.getTraceId());
    }
    return Optional.empty();
  }
}
