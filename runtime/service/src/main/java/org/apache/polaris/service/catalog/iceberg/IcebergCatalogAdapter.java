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
package org.apache.polaris.service.catalog.iceberg;

import static org.apache.polaris.service.catalog.validation.IcebergPropertiesValidation.validateIcebergProperties;

import com.google.common.annotations.VisibleForTesting;
import jakarta.enterprise.context.RequestScoped;
import jakarta.inject.Inject;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.SecurityContext;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.rest.requests.CommitTransactionRequest;
import org.apache.iceberg.rest.requests.CreateNamespaceRequest;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.CreateViewRequest;
import org.apache.iceberg.rest.requests.ImmutableCreateViewRequest;
import org.apache.iceberg.rest.requests.RegisterTableRequest;
import org.apache.iceberg.rest.requests.RegisterViewRequest;
import org.apache.iceberg.rest.requests.RenameTableRequest;
import org.apache.iceberg.rest.requests.ReportMetricsRequest;
import org.apache.iceberg.rest.requests.UpdateNamespacePropertiesRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.polaris.core.StructuredLogKeys;
import org.apache.polaris.core.auth.PolarisPrincipal;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.context.CallContext;
import org.apache.polaris.core.context.RealmContext;
import org.apache.polaris.core.rest.NamespaceUtils;
import org.apache.polaris.core.rest.PolarisResourcePaths;
import org.apache.polaris.service.catalog.AccessDelegationMode;
import org.apache.polaris.service.catalog.CatalogPrefixParser;
import org.apache.polaris.service.catalog.api.IcebergRestCatalogApiService;
import org.apache.polaris.service.catalog.api.IcebergRestConfigurationApiService;
import org.apache.polaris.service.catalog.api.PolarisCatalogStagedCredentialsApiService;
import org.apache.polaris.service.catalog.common.CatalogAdapter;
import org.apache.polaris.service.catalog.config.CatalogConfigHandler;
import org.apache.polaris.service.catalog.validation.EntityNameValidator;
import org.apache.polaris.service.config.ReservedProperties;
import org.apache.polaris.service.http.IcebergHttpUtil;
import org.apache.polaris.service.http.IfNoneMatch;
import org.apache.polaris.service.types.CommitTableRequest;
import org.apache.polaris.service.types.CommitViewRequest;
import org.apache.polaris.service.types.NotificationRequest;
import org.jboss.resteasy.reactive.server.core.CurrentRequestManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * An adapter between generated service types like `IcebergRestCatalogApiService` and
 * `IcebergCatalogHandler`.
 */
@RequestScoped
public class IcebergCatalogAdapter
    implements IcebergRestCatalogApiService,
        IcebergRestConfigurationApiService,
        PolarisCatalogStagedCredentialsApiService,
        CatalogAdapter {

  private static final Logger LOGGER = LoggerFactory.getLogger(IcebergCatalogAdapter.class);

  private final RealmConfig realmConfig;
  private final CatalogPrefixParser prefixParser;
  private final ReservedProperties reservedProperties;
  private final IcebergCatalogHandlerFactory handlerFactory;
  private final CatalogConfigHandler configHandler;

  @Inject StagedCredentialTokens stagedCredentialTokens;

  @Inject
  public IcebergCatalogAdapter(
      CallContext callContext,
      CatalogPrefixParser prefixParser,
      ReservedProperties reservedProperties,
      IcebergCatalogHandlerFactory handlerFactory,
      CatalogConfigHandler configHandler) {
    this.realmConfig = callContext.getRealmConfig();
    this.prefixParser = prefixParser;
    this.reservedProperties = reservedProperties;
    this.handlerFactory = handlerFactory;
    this.configHandler = configHandler;
  }

  /**
   * Execute operations on a catalog wrapper and ensure we close the BaseCatalog afterward. This
   * will typically ensure the underlying FileIO is closed.
   */
  private Response withCatalog(
      SecurityContext securityContext,
      String prefix,
      Function<IcebergCatalogHandler, Response> action) {
    String catalogName = prefixParser.prefixToCatalogName(prefix);
    return withCatalogByName(securityContext, catalogName, action);
  }

  private Response withCatalogByName(
      SecurityContext securityContext,
      String catalogName,
      Function<IcebergCatalogHandler, Response> action) {
    try (IcebergCatalogHandler wrapper = newHandler(securityContext, catalogName)) {
      return action.apply(wrapper);
    } catch (RuntimeException e) {
      LOGGER.debug("RuntimeException while operating on catalog. Propagating to caller.", e);
      throw e;
    } catch (Exception e) {
      LOGGER.error("Error while operating on catalog", e);
      throw new RuntimeException(e);
    }
  }

  @VisibleForTesting
  IcebergCatalogHandler newHandler(SecurityContext securityContext, String catalogName) {
    PolarisPrincipal principal = validatePrincipal(securityContext);
    return handlerFactory.createHandler(catalogName, principal);
  }

  @Override
  public Response createNamespace(
      String prefix,
      CreateNamespaceRequest createNamespaceRequest,
      UUID idempotencyKey,
      RealmContext realmContext,
      SecurityContext securityContext) {
    createNamespaceRequest.validate();
    validateIcebergProperties(realmConfig, createNamespaceRequest.properties());
    EntityNameValidator.validateNamespace(createNamespaceRequest.namespace());
    return withCatalog(
        securityContext,
        prefix,
        catalog -> Response.ok(catalog.createNamespace(createNamespaceRequest)).build());
  }

  @Override
  public Response listNamespaces(
      String prefix,
      String pageToken,
      Integer pageSize,
      String parent,
      RealmContext realmContext,
      SecurityContext securityContext) {
    Optional<Namespace> namespaceOptional =
        Optional.ofNullable(parent)
            .map(namespace ->
                NamespaceUtils.splitNamespace(
                    namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR));
    return withCatalog(
        securityContext,
        prefix,
        catalog ->
            Response.ok(
                    catalog.listNamespaces(
                        namespaceOptional.orElse(Namespace.of()), pageToken, pageSize))
                .build());
  }

  @Override
  public Response loadNamespaceMetadata(
      String prefix, String namespace, RealmContext realmContext, SecurityContext securityContext) {
    Namespace ns =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    return withCatalog(
        securityContext, prefix, catalog -> Response.ok(catalog.loadNamespaceMetadata(ns)).build());
  }

  /**
   * For situations where we typically expect a metadataLocation to be present in the response and
   * so expect to insert an etag header, this helper gracefully falls back to omitting the header if
   * unable to get metadata location and logs a warning.
   */
  private Response.ResponseBuilder tryInsertETagHeader(
      Response.ResponseBuilder builder,
      LoadTableResponse response,
      String namespace,
      String tableName) {
    if (response.metadataLocation() != null) {
      builder =
          builder.header(
              HttpHeaders.ETAG,
              IcebergHttpUtil.generateETagForMetadataFileLocation(response.metadataLocation()));
    } else {
      LOGGER
          .atWarn()
          .addKeyValue(StructuredLogKeys.NAMESPACE, namespace)
          .addKeyValue(StructuredLogKeys.TABLE_NAME, tableName)
          .log("Response has null metadataLocation; omitting etag");
    }
    return builder;
  }

  @Override
  public Response namespaceExists(
      String prefix, String namespace, RealmContext realmContext, SecurityContext securityContext) {
    Namespace ns =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    return withCatalog(
        securityContext,
        prefix,
        catalog -> {
          catalog.namespaceExists(ns);
          return Response.status(Response.Status.NO_CONTENT).build();
        });
  }

  @Override
  public Response dropNamespace(
      String prefix,
      String namespace,
      UUID idempotencyKey,
      RealmContext realmContext,
      SecurityContext securityContext) {
    Namespace ns =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    return withCatalog(
        securityContext,
        prefix,
        catalog -> {
          catalog.dropNamespace(ns);
          return Response.status(Response.Status.NO_CONTENT).build();
        });
  }

  @Override
  public Response updateProperties(
      String prefix,
      String namespace,
      UpdateNamespacePropertiesRequest updateNamespacePropertiesRequest,
      UUID idempotencyKey,
      RealmContext realmContext,
      SecurityContext securityContext) {
    updateNamespacePropertiesRequest.validate();
    validateIcebergProperties(realmConfig, updateNamespacePropertiesRequest.updates());
    Namespace ns =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    UpdateNamespacePropertiesRequest revisedRequest =
        UpdateNamespacePropertiesRequest.builder()
            .removeAll(
                reservedProperties.removeReservedProperties(
                    updateNamespacePropertiesRequest.removals()))
            .updateAll(
                reservedProperties.removeReservedProperties(
                    updateNamespacePropertiesRequest.updates()))
            .build();
    return withCatalog(
        securityContext,
        prefix,
        catalog -> Response.ok(catalog.updateNamespaceProperties(ns, revisedRequest)).build());
  }

  @Override
  public Response createTable(
      String prefix,
      String namespace,
      CreateTableRequest createTableRequest,
      List<String> accessDelegationModes,
      UUID idempotencyKey,
      RealmContext realmContext,
      SecurityContext securityContext) {
    createTableRequest.validate();
    validateIcebergProperties(realmConfig, createTableRequest.properties());
    EnumSet<AccessDelegationMode> delegationModes =
        AccessDelegationMode.fromProtocolValuesList(accessDelegationModes);
    Namespace ns =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    TableIdentifier identifier = TableIdentifier.of(ns, createTableRequest.name());
    EntityNameValidator.validateIdentifier(identifier);
    List<String> optIn = requestHeaderValues(StagedCredentialTokens.OPT_IN_HEADER);
    if (!optIn.isEmpty() && (!List.of("true").equals(optIn) || !createTableRequest.stageCreate())) {
      throw new BadRequestException(
          "Staged credential refresh requires a staged create and a single true opt-in header");
    }
    return withCatalog(
        securityContext,
        prefix,
        catalog -> {
          Optional<String> refreshCredentialsEndpoint =
              Optional.of(
                  getRefreshCredentialsEndpoint(
                      prefix, TableIdentifier.of(namespace, createTableRequest.name())));
          if (createTableRequest.stageCreate()) {
            if (!optIn.isEmpty()) {
              String endpoint =
                  new PolarisResourcePaths(
                          prefix, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR_ENCODED)
                      .stagedCredentialsPath(identifier);
              return Response.ok(
                      catalog.createTableStagedWithRefresh(
                          ns,
                          createTableRequest,
                          delegationModes,
                          endpoint,
                          stagedCredentialTokens))
                  .header(HttpHeaders.CACHE_CONTROL, "no-store")
                  .build();
            }
            return Response.ok(
                    catalog.createTableStaged(
                        ns, createTableRequest, delegationModes, refreshCredentialsEndpoint))
                .build();
          } else {
            LoadTableResponse response =
                catalog.createTableDirect(
                    ns, createTableRequest, delegationModes, refreshCredentialsEndpoint);
            return tryInsertETagHeader(
                    Response.ok(response), response, namespace, createTableRequest.name())
                .build();
          }
        });
  }

  @Override
  public Response listTables(
      String prefix,
      String namespace,
      String pageToken,
      Integer pageSize,
      RealmContext realmContext,
      SecurityContext securityContext) {
    Namespace ns =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    return withCatalog(
        securityContext,
        prefix,
        catalog -> Response.ok(catalog.listTables(ns, pageToken, pageSize)).build());
  }

  @Override
  public Response loadTable(
      String prefix,
      String namespace,
      String table,
      List<String> accessDelegationModes,
      String ifNoneMatchString,
      String snapshots,
      String referencedBy,
      RealmContext realmContext,
      SecurityContext securityContext) {
    EnumSet<AccessDelegationMode> delegationModes =
        AccessDelegationMode.fromProtocolValuesList(accessDelegationModes);
    Namespace ns =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    TableIdentifier tableIdentifier = TableIdentifier.of(ns, table);

    IfNoneMatch ifNoneMatch = IfNoneMatch.fromHeader(ifNoneMatchString);

    if (ifNoneMatch.isWildcard()) {
      throw new BadRequestException("If-None-Match may not take the value of '*'");
    }

    return withCatalog(
        securityContext,
        prefix,
        catalog -> {
          Optional<LoadTableResponse> response =
              catalog.loadTable(
                  tableIdentifier,
                  snapshots,
                  ifNoneMatch,
                  delegationModes,
                  Optional.of(getRefreshCredentialsEndpoint(prefix, tableIdentifier)));

          if (response.isEmpty()) {
            return Response.notModified().build();
          }

          return tryInsertETagHeader(Response.ok(response.get()), response.get(), namespace, table)
              .build();
        });
  }

  /**
   * The path of the credentials endpoint for {@code tableIdentifier}. The path is static; whether
   * it is returned to the client is decided by the storage integration, where credentials are
   * vended, not here.
   */
  private static String getRefreshCredentialsEndpoint(
      String prefix, TableIdentifier tableIdentifier) {
    return new PolarisResourcePaths(prefix, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR_ENCODED)
        .credentialsPath(tableIdentifier);
  }

  @Override
  public Response tableExists(
      String prefix,
      String namespace,
      String table,
      RealmContext realmContext,
      SecurityContext securityContext) {
    Namespace ns =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    TableIdentifier tableIdentifier = TableIdentifier.of(ns, table);
    return withCatalog(
        securityContext,
        prefix,
        catalog -> {
          catalog.tableExists(tableIdentifier);
          return Response.status(Response.Status.NO_CONTENT).build();
        });
  }

  @Override
  public Response dropTable(
      String prefix,
      String namespace,
      String table,
      UUID idempotencyKey,
      Boolean purgeRequested,
      RealmContext realmContext,
      SecurityContext securityContext) {
    Namespace ns =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    TableIdentifier tableIdentifier = TableIdentifier.of(ns, table);
    return withCatalog(
        securityContext,
        prefix,
        catalog -> {
          if (purgeRequested != null && purgeRequested) {
            catalog.dropTableWithPurge(tableIdentifier);
          } else {
            catalog.dropTableWithoutPurge(tableIdentifier);
          }
          return Response.status(Response.Status.NO_CONTENT).build();
        });
  }

  @Override
  public Response registerTable(
      String prefix,
      String namespace,
      RegisterTableRequest registerTableRequest,
      List<String> accessDelegationModes,
      UUID idempotencyKey,
      RealmContext realmContext,
      SecurityContext securityContext) {
    registerTableRequest.validate();
    Namespace ns =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    TableIdentifier tableIdentifier = TableIdentifier.of(ns, registerTableRequest.name());
    EntityNameValidator.validateIdentifier(tableIdentifier);
    EnumSet<AccessDelegationMode> delegationModes =
        AccessDelegationMode.fromProtocolValuesList(accessDelegationModes);
    return withCatalog(
        securityContext,
        prefix,
        catalog -> {
          LoadTableResponse response =
              catalog.registerTable(
                  ns,
                  registerTableRequest,
                  delegationModes,
                  Optional.of(getRefreshCredentialsEndpoint(prefix, tableIdentifier)));
          return tryInsertETagHeader(
                  Response.ok(response), response, namespace, registerTableRequest.name())
              .build();
        });
  }

  @Override
  public Response renameTable(
      String prefix,
      RenameTableRequest renameTableRequest,
      UUID idempotencyKey,
      RealmContext realmContext,
      SecurityContext securityContext) {
    validateRenameRequest(renameTableRequest);
    return withCatalog(
        securityContext,
        prefix,
        catalog -> {
          catalog.renameTable(renameTableRequest);
          return Response.status(Response.Status.NO_CONTENT).build();
        });
  }

  @Override
  public Response updateTable(
      String prefix,
      String namespace,
      String table,
      CommitTableRequest commitTableRequest,
      UUID idempotencyKey,
      RealmContext realmContext,
      SecurityContext securityContext) {
    commitTableRequest.updates().stream()
        .filter(MetadataUpdate.SetProperties.class::isInstance)
        .map(MetadataUpdate.SetProperties.class::cast)
        .forEach(setProperties -> validateIcebergProperties(realmConfig, setProperties.updated()));

    UpdateTableRequest revisedRequest =
        UpdateTableRequest.create(
            commitTableRequest.identifier(),
            commitTableRequest.requirements(),
            commitTableRequest.updates().stream()
                .map(reservedProperties::removeReservedProperties)
                .toList());
    Namespace ns =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    TableIdentifier tableIdentifier = TableIdentifier.of(ns, table);
    return withCatalog(
        securityContext,
        prefix,
        catalog -> {
          if (CatalogHandlerUtils.isCreate(revisedRequest)) {
            return Response.ok(catalog.updateTableForStagedCreate(tableIdentifier, revisedRequest))
                .build();
          } else {
            return Response.ok(catalog.updateTable(tableIdentifier, revisedRequest)).build();
          }
        });
  }

  @Override
  public Response createView(
      String prefix,
      String namespace,
      CreateViewRequest createViewRequest,
      RealmContext realmContext,
      SecurityContext securityContext) {
    createViewRequest.validate();
    validateIcebergProperties(realmConfig, createViewRequest.properties());

    CreateViewRequest revisedRequest =
        ImmutableCreateViewRequest.copyOf(createViewRequest)
            .withProperties(
                reservedProperties.removeReservedProperties(createViewRequest.properties()));
    Namespace ns =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    EntityNameValidator.validateIdentifier(TableIdentifier.of(ns, revisedRequest.name()));
    return withCatalog(
        securityContext,
        prefix,
        catalog -> Response.ok(catalog.createView(ns, revisedRequest)).build());
  }

  @Override
  public Response registerView(
      String prefix,
      String namespace,
      RegisterViewRequest registerViewRequest,
      UUID idempotencyKey,
      RealmContext realmContext,
      SecurityContext securityContext) {
    registerViewRequest.validate();
    Namespace ns =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    EntityNameValidator.validateIdentifier(TableIdentifier.of(ns, registerViewRequest.name()));
    return withCatalog(
        securityContext,
        prefix,
        catalog -> Response.ok(catalog.registerView(ns, registerViewRequest)).build());
  }

  @Override
  public Response listViews(
      String prefix,
      String namespace,
      String pageToken,
      Integer pageSize,
      RealmContext realmContext,
      SecurityContext securityContext) {
    Namespace ns =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    return withCatalog(
        securityContext,
        prefix,
        catalog -> Response.ok(catalog.listViews(ns, pageToken, pageSize)).build());
  }

  @Override
  public Response refreshStagedCredentials(
      String token,
      String prefix,
      String namespace,
      String table,
      RealmContext realmContext,
      SecurityContext securityContext) {
    if (token == null || requestHeaderValues(StagedCredentialTokens.TOKEN_HEADER).size() > 1) {
      throw new BadRequestException("Supply exactly one staged location token");
    }
    Namespace ns =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    TableIdentifier identifier = TableIdentifier.of(ns, table);
    EntityNameValidator.validateIdentifier(identifier);
    return withCatalog(
        securityContext,
        prefix,
        catalog ->
            Response.ok(catalog.refreshStagedCredentials(identifier, token, stagedCredentialTokens))
                .header(HttpHeaders.CACHE_CONTROL, "no-store")
                .build());
  }

  private static List<String> requestHeaderValues(String name) {
    var context = CurrentRequestManager.get();
    if (context == null) {
      return List.of();
    }
    List<String> values = context.getContainerRequestContext().getHeaders().get(name);
    return values == null ? List.of() : values;
  }

  @Override
  public Response loadCredentials(
      String prefix,
      String namespace,
      String table,
      String planId,
      String referencedBy,
      RealmContext realmContext,
      SecurityContext securityContext) {
    Namespace ns =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    TableIdentifier tableIdentifier = TableIdentifier.of(ns, table);
    Optional<String> refreshEndpoint =
        Optional.of(getRefreshCredentialsEndpoint(prefix, tableIdentifier));
    return withCatalog(
        securityContext,
        prefix,
        catalog -> Response.ok(catalog.loadCredentials(tableIdentifier, refreshEndpoint)).build());
  }

  @Override
  public Response loadView(
      String prefix,
      String namespace,
      String view,
      String referencedBy,
      RealmContext realmContext,
      SecurityContext securityContext) {
    Namespace ns =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    TableIdentifier tableIdentifier = TableIdentifier.of(ns, view);
    return withCatalog(
        securityContext, prefix, catalog -> Response.ok(catalog.loadView(tableIdentifier)).build());
  }

  @Override
  public Response viewExists(
      String prefix,
      String namespace,
      String view,
      RealmContext realmContext,
      SecurityContext securityContext) {
    Namespace ns =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    TableIdentifier tableIdentifier = TableIdentifier.of(ns, view);
    return withCatalog(
        securityContext,
        prefix,
        catalog -> {
          catalog.viewExists(tableIdentifier);
          return Response.status(Response.Status.NO_CONTENT).build();
        });
  }

  @Override
  public Response dropView(
      String prefix,
      String namespace,
      String view,
      UUID idempotencyKey,
      RealmContext realmContext,
      SecurityContext securityContext) {
    Namespace ns =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    TableIdentifier tableIdentifier = TableIdentifier.of(ns, view);
    return withCatalog(
        securityContext,
        prefix,
        catalog -> {
          catalog.dropView(tableIdentifier);
          return Response.status(Response.Status.NO_CONTENT).build();
        });
  }

  @Override
  public Response renameView(
      String prefix,
      RenameTableRequest renameTableRequest,
      UUID idempotencyKey,
      RealmContext realmContext,
      SecurityContext securityContext) {
    validateRenameRequest(renameTableRequest);
    return withCatalog(
        securityContext,
        prefix,
        catalog -> {
          catalog.renameView(renameTableRequest);
          return Response.status(Response.Status.NO_CONTENT).build();
        });
  }

  /**
   * Validates a rename request before it reaches the catalog. The {@code source} and {@code
   * destination} identifiers are optional in the wire format (bean validation is disabled for the
   * Iceberg REST models), so a missing identifier must be rejected here with a 400 rather than
   * surfacing later as an opaque {@link NullPointerException}. Only the destination is subject to
   * the entity-name character policy; the source is left unchecked so that objects created before
   * the policy existed can still be renamed away.
   */
  private static void validateRenameRequest(RenameTableRequest renameTableRequest) {
    if (renameTableRequest.source() == null) {
      throw new IllegalArgumentException("Rename request is missing the source identifier");
    }
    if (renameTableRequest.destination() == null) {
      throw new IllegalArgumentException("Rename request is missing the destination identifier");
    }
    EntityNameValidator.validateIdentifier(renameTableRequest.destination());
  }

  @Override
  public Response replaceView(
      String prefix,
      String namespace,
      String view,
      CommitViewRequest commitViewRequest,
      UUID idempotencyKey,
      RealmContext realmContext,
      SecurityContext securityContext) {
    UpdateTableRequest revisedRequest =
        UpdateTableRequest.create(
            commitViewRequest.identifier(),
            commitViewRequest.requirements(),
            commitViewRequest.updates().stream()
                .map(reservedProperties::removeReservedProperties)
                .toList());
    Namespace ns =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    TableIdentifier tableIdentifier = TableIdentifier.of(ns, view);
    return withCatalog(
        securityContext,
        prefix,
        catalog -> Response.ok(catalog.replaceView(tableIdentifier, revisedRequest)).build());
  }

  @Override
  public Response commitTransaction(
      String prefix,
      CommitTransactionRequest commitTransactionRequest,
      UUID idempotencyKey,
      RealmContext realmContext,
      SecurityContext securityContext) {
    commitTransactionRequest.tableChanges().stream()
        .flatMap(updateTableRequest -> updateTableRequest.updates().stream())
        .filter(MetadataUpdate.SetProperties.class::isInstance)
        .map(MetadataUpdate.SetProperties.class::cast)
        .forEach(setProperties -> validateIcebergProperties(realmConfig, setProperties.updated()));

    CommitTransactionRequest revisedRequest =
        new CommitTransactionRequest(
            commitTransactionRequest.tableChanges().stream()
                .map(r -> {
                  return UpdateTableRequest.create(
                      r.identifier(),
                      r.requirements(),
                      r.updates().stream()
                          .map(reservedProperties::removeReservedProperties)
                          .toList());
                })
                .toList());
    return withCatalog(
        securityContext,
        prefix,
        catalog -> {
          catalog.commitTransaction(revisedRequest);
          return Response.status(Response.Status.NO_CONTENT).build();
        });
  }

  @Override
  public Response reportMetrics(
      String prefix,
      String namespace,
      String table,
      ReportMetricsRequest reportMetricsRequest,
      RealmContext realmContext,
      SecurityContext securityContext) {
    Namespace ns =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    TableIdentifier tableIdentifier = TableIdentifier.of(ns, table);
    return withCatalog(
        securityContext,
        prefix,
        catalog -> {
          catalog.reportMetrics(tableIdentifier, reportMetricsRequest);
          return Response.status(Response.Status.NO_CONTENT).build();
        });
  }

  @Override
  public Response sendNotification(
      String prefix,
      String namespace,
      String table,
      NotificationRequest notificationRequest,
      RealmContext realmContext,
      SecurityContext securityContext) {
    Namespace ns =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    TableIdentifier tableIdentifier = TableIdentifier.of(ns, table);
    return withCatalog(
        securityContext,
        prefix,
        catalog -> {
          catalog.sendNotification(tableIdentifier, notificationRequest);
          return Response.status(Response.Status.NO_CONTENT).build();
        });
  }

  /** From IcebergRestConfigurationApiService. */
  @Override
  public Response getConfig(
      String warehouse, RealmContext realmContext, SecurityContext securityContext) {
    if (warehouse == null) {
      throw new BadRequestException("Please specify a warehouse");
    }
    return Response.ok(configHandler.getConfig(warehouse, validatePrincipal(securityContext)))
        .build();
  }
}
