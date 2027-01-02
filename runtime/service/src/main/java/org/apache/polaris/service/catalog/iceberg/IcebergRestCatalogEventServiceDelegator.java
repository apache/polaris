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

import com.google.common.annotations.VisibleForTesting;
import io.smallrye.common.annotation.Identifier;
import jakarta.annotation.Priority;
import jakarta.decorator.Decorator;
import jakarta.decorator.Delegate;
import jakarta.inject.Inject;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.SecurityContext;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.requests.CommitTransactionRequest;
import org.apache.iceberg.rest.requests.CreateNamespaceRequest;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.CreateViewRequest;
import org.apache.iceberg.rest.requests.RegisterTableRequest;
import org.apache.iceberg.rest.requests.RegisterViewRequest;
import org.apache.iceberg.rest.requests.RenameTableRequest;
import org.apache.iceberg.rest.requests.ReportMetricsRequest;
import org.apache.iceberg.rest.requests.UpdateNamespacePropertiesRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.CreateNamespaceResponse;
import org.apache.iceberg.rest.responses.GetNamespaceResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.rest.responses.LoadViewResponse;
import org.apache.iceberg.rest.responses.UpdateNamespacePropertiesResponse;
import org.apache.polaris.core.collection.AttributeMap;
import org.apache.polaris.core.collection.ImmutableAttributeMap;
import org.apache.polaris.core.context.RealmContext;
import org.apache.polaris.core.rest.NamespaceUtils;
import org.apache.polaris.service.catalog.CatalogPrefixParser;
import org.apache.polaris.service.catalog.api.IcebergRestCatalogApiService;
import org.apache.polaris.service.catalog.common.CatalogAdapter;
import org.apache.polaris.service.events.EventAttributes;
import org.apache.polaris.service.events.PolarisEvent;
import org.apache.polaris.service.events.PolarisEventDispatcher;
import org.apache.polaris.service.events.PolarisEventMetadataFactory;
import org.apache.polaris.service.events.PolarisEventType;
import org.apache.polaris.service.types.CommitTableRequest;
import org.apache.polaris.service.types.CommitViewRequest;
import org.apache.polaris.service.types.NotificationRequest;

@Decorator
@Priority(1000)
public class IcebergRestCatalogEventServiceDelegator
    implements IcebergRestCatalogApiService, CatalogAdapter {

  @Inject @Delegate IcebergCatalogAdapter delegate;
  @Inject PolarisEventDispatcher polarisEventDispatcher;
  @Inject PolarisEventMetadataFactory eventMetadataFactory;
  @Inject CatalogPrefixParser prefixParser;

  @Inject
  @Identifier("event-attribute-map")
  AttributeMap eventAttributeMap;

  // Constructor for testing - allows manual dependency injection
  @VisibleForTesting
  public IcebergRestCatalogEventServiceDelegator(
      IcebergCatalogAdapter delegate,
      PolarisEventDispatcher polarisEventDispatcher,
      PolarisEventMetadataFactory eventMetadataFactory,
      CatalogPrefixParser prefixParser,
      AttributeMap eventAttributeMap) {
    this.delegate = delegate;
    this.polarisEventDispatcher = polarisEventDispatcher;
    this.eventMetadataFactory = eventMetadataFactory;
    this.prefixParser = prefixParser;
    this.eventAttributeMap = eventAttributeMap;
  }

  // Default constructor for CDI
  public IcebergRestCatalogEventServiceDelegator() {}

  @Override
  public Response createNamespace(
      String prefix,
      CreateNamespaceRequest createNamespaceRequest,
      UUID idempotencyKey,
      RealmContext realmContext,
      SecurityContext securityContext) {
    String catalogName = prefixParser.prefixToCatalogName(prefix);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.BEFORE_CREATE_NAMESPACE)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.BEFORE_CREATE_NAMESPACE,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, createNamespaceRequest.namespace())
                  .put(EventAttributes.CREATE_NAMESPACE_REQUEST, createNamespaceRequest)
                  .build()));
    }
    Response resp =
        delegate.createNamespace(
            prefix, createNamespaceRequest, idempotencyKey, realmContext, securityContext);
    CreateNamespaceResponse createNamespaceResponse = (CreateNamespaceResponse) resp.getEntity();
    if (polarisEventDispatcher.hasListeners(PolarisEventType.AFTER_CREATE_NAMESPACE)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.AFTER_CREATE_NAMESPACE,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, createNamespaceResponse.namespace())
                  .put(EventAttributes.NAMESPACE_PROPERTIES, createNamespaceResponse.properties())
                  .build()));
    }
    return resp;
  }

  @Override
  public Response listNamespaces(
      String prefix,
      String pageToken,
      Integer pageSize,
      String parent,
      RealmContext realmContext,
      SecurityContext securityContext) {
    String catalogName = prefixParser.prefixToCatalogName(prefix);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.BEFORE_LIST_NAMESPACES)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.BEFORE_LIST_NAMESPACES,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.PARENT_NAMESPACE_FQN, parent)
                  .build()));
    }
    Response resp =
        delegate.listNamespaces(prefix, pageToken, pageSize, parent, realmContext, securityContext);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.AFTER_LIST_NAMESPACES)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.AFTER_LIST_NAMESPACES,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.PARENT_NAMESPACE_FQN, parent)
                  .build()));
    }
    return resp;
  }

  @Override
  public Response loadNamespaceMetadata(
      String prefix, String namespace, RealmContext realmContext, SecurityContext securityContext) {
    String catalogName = prefixParser.prefixToCatalogName(prefix);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.BEFORE_LOAD_NAMESPACE_METADATA)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.BEFORE_LOAD_NAMESPACE_METADATA,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(
                      EventAttributes.NAMESPACE,
                      NamespaceUtils.splitNamespace(
                          namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR))
                  .build()));
    }
    Response resp =
        delegate.loadNamespaceMetadata(prefix, namespace, realmContext, securityContext);
    GetNamespaceResponse getNamespaceResponse = (GetNamespaceResponse) resp.getEntity();
    if (polarisEventDispatcher.hasListeners(PolarisEventType.AFTER_LOAD_NAMESPACE_METADATA)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.AFTER_LOAD_NAMESPACE_METADATA,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, getNamespaceResponse.namespace())
                  .put(EventAttributes.NAMESPACE_PROPERTIES, getNamespaceResponse.properties())
                  .build()));
    }
    return resp;
  }

  @Override
  public Response namespaceExists(
      String prefix, String namespace, RealmContext realmContext, SecurityContext securityContext) {
    String catalogName = prefixParser.prefixToCatalogName(prefix);
    Namespace namespaceObj =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.BEFORE_CHECK_EXISTS_NAMESPACE)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.BEFORE_CHECK_EXISTS_NAMESPACE,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .build()));
    }
    Response resp = delegate.namespaceExists(prefix, namespace, realmContext, securityContext);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.AFTER_CHECK_EXISTS_NAMESPACE)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.AFTER_CHECK_EXISTS_NAMESPACE,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .build()));
    }
    return resp;
  }

  @Override
  public Response dropNamespace(
      String prefix,
      String namespace,
      UUID idempotencyKey,
      RealmContext realmContext,
      SecurityContext securityContext) {
    String catalogName = prefixParser.prefixToCatalogName(prefix);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.BEFORE_DROP_NAMESPACE)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.BEFORE_DROP_NAMESPACE,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(
                      EventAttributes.NAMESPACE,
                      NamespaceUtils.splitNamespace(
                          namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR))
                  .build()));
    }
    Response resp =
        delegate.dropNamespace(prefix, namespace, idempotencyKey, realmContext, securityContext);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.AFTER_DROP_NAMESPACE)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.AFTER_DROP_NAMESPACE,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE_FQN, namespace)
                  .build()));
    }
    return resp;
  }

  @Override
  public Response updateProperties(
      String prefix,
      String namespace,
      UpdateNamespacePropertiesRequest updateNamespacePropertiesRequest,
      UUID idempotencyKey,
      RealmContext realmContext,
      SecurityContext securityContext) {
    String catalogName = prefixParser.prefixToCatalogName(prefix);
    Namespace namespaceObj =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.BEFORE_UPDATE_NAMESPACE_PROPERTIES)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.BEFORE_UPDATE_NAMESPACE_PROPERTIES,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .put(
                      EventAttributes.UPDATE_NAMESPACE_PROPERTIES_REQUEST,
                      updateNamespacePropertiesRequest)
                  .build()));
    }
    Response resp =
        delegate.updateProperties(
            prefix,
            namespace,
            updateNamespacePropertiesRequest,
            idempotencyKey,
            realmContext,
            securityContext);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.AFTER_UPDATE_NAMESPACE_PROPERTIES)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.AFTER_UPDATE_NAMESPACE_PROPERTIES,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .put(
                      EventAttributes.UPDATE_NAMESPACE_PROPERTIES_RESPONSE,
                      (UpdateNamespacePropertiesResponse) resp.getEntity())
                  .build()));
    }
    return resp;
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
    String catalogName = prefixParser.prefixToCatalogName(prefix);
    Namespace namespaceObj =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.BEFORE_CREATE_TABLE)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.BEFORE_CREATE_TABLE,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .put(EventAttributes.TABLE_NAME, createTableRequest.name())
                  .put(EventAttributes.CREATE_TABLE_REQUEST, createTableRequest)
                  .put(EventAttributes.ACCESS_DELEGATION_MODES, accessDelegationModes)
                  .build()));
    }
    Response resp =
        delegate.createTable(
            prefix,
            namespace,
            createTableRequest,
            accessDelegationModes,
            idempotencyKey,
            realmContext,
            securityContext);
    if (!createTableRequest.stageCreate()
        && polarisEventDispatcher.hasListeners(PolarisEventType.AFTER_CREATE_TABLE)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.AFTER_CREATE_TABLE,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .put(EventAttributes.TABLE_NAME, createTableRequest.name())
                  .put(EventAttributes.LOAD_TABLE_RESPONSE, (LoadTableResponse) resp.getEntity())
                  .build()));
    }
    dispatchVendedCredentials(catalogName, namespaceObj, createTableRequest.name());
    return resp;
  }

  @Override
  public Response listTables(
      String prefix,
      String namespace,
      String pageToken,
      Integer pageSize,
      RealmContext realmContext,
      SecurityContext securityContext) {
    String catalogName = prefixParser.prefixToCatalogName(prefix);
    Namespace namespaceObj =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.BEFORE_LIST_TABLES)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.BEFORE_LIST_TABLES,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .build()));
    }
    Response resp =
        delegate.listTables(prefix, namespace, pageToken, pageSize, realmContext, securityContext);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.AFTER_LIST_TABLES)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.AFTER_LIST_TABLES,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .build()));
    }
    return resp;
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
    String catalogName = prefixParser.prefixToCatalogName(prefix);
    Namespace namespaceObj =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.BEFORE_LOAD_TABLE)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.BEFORE_LOAD_TABLE,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .put(EventAttributes.TABLE_NAME, table)
                  .put(EventAttributes.ACCESS_DELEGATION_MODES, accessDelegationModes)
                  .put(EventAttributes.IF_NONE_MATCH_STRING, ifNoneMatchString)
                  .put(EventAttributes.SNAPSHOTS, snapshots)
                  .build()));
    }
    Response resp =
        delegate.loadTable(
            prefix,
            namespace,
            table,
            accessDelegationModes,
            ifNoneMatchString,
            snapshots,
            referencedBy,
            realmContext,
            securityContext);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.AFTER_LOAD_TABLE)) {
      // Conditional GET (If-None-Match match) returns 304 notModified() with no entity. Do not
      // cast/store a null LOAD_TABLE_RESPONSE on the after-event.
      ImmutableAttributeMap.Builder afterAttributes =
          ImmutableAttributeMap.builder()
              .put(EventAttributes.CATALOG_NAME, catalogName)
              .put(EventAttributes.NAMESPACE, namespaceObj)
              .put(EventAttributes.TABLE_NAME, table);
      if (resp.getEntity() instanceof LoadTableResponse loadTableResponse) {
        afterAttributes.put(EventAttributes.LOAD_TABLE_RESPONSE, loadTableResponse);
      }
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.AFTER_LOAD_TABLE,
              eventMetadataFactory.create(),
              afterAttributes.build()));
    }
    dispatchVendedCredentials(catalogName, namespaceObj, table);
    return resp;
  }

  @Override
  public Response tableExists(
      String prefix,
      String namespace,
      String table,
      RealmContext realmContext,
      SecurityContext securityContext) {
    String catalogName = prefixParser.prefixToCatalogName(prefix);
    Namespace namespaceObj =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.BEFORE_CHECK_EXISTS_TABLE)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.BEFORE_CHECK_EXISTS_TABLE,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .put(EventAttributes.TABLE_NAME, table)
                  .build()));
    }
    Response resp = delegate.tableExists(prefix, namespace, table, realmContext, securityContext);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.AFTER_CHECK_EXISTS_TABLE)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.AFTER_CHECK_EXISTS_TABLE,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .put(EventAttributes.TABLE_NAME, table)
                  .build()));
    }
    return resp;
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
    String catalogName = prefixParser.prefixToCatalogName(prefix);
    Namespace namespaceObj =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.BEFORE_DROP_TABLE)) {

      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.BEFORE_DROP_TABLE,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .put(EventAttributes.TABLE_NAME, table)
                  .put(EventAttributes.PURGE_REQUESTED, purgeRequested)
                  .build()));
    }
    Response resp =
        delegate.dropTable(
            prefix,
            namespace,
            table,
            idempotencyKey,
            purgeRequested,
            realmContext,
            securityContext);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.AFTER_DROP_TABLE)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.AFTER_DROP_TABLE,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .put(EventAttributes.TABLE_NAME, table)
                  .put(EventAttributes.PURGE_REQUESTED, purgeRequested)
                  .build()));
    }
    return resp;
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
    String catalogName = prefixParser.prefixToCatalogName(prefix);
    Namespace namespaceObj =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.BEFORE_REGISTER_TABLE)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.BEFORE_REGISTER_TABLE,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .put(EventAttributes.TABLE_NAME, registerTableRequest.name())
                  .put(EventAttributes.REGISTER_TABLE_REQUEST, registerTableRequest)
                  .build()));
    }
    Response resp =
        delegate.registerTable(
            prefix,
            namespace,
            registerTableRequest,
            accessDelegationModes,
            idempotencyKey,
            realmContext,
            securityContext);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.AFTER_REGISTER_TABLE)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.AFTER_REGISTER_TABLE,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .put(EventAttributes.TABLE_NAME, registerTableRequest.name())
                  .put(EventAttributes.LOAD_TABLE_RESPONSE, (LoadTableResponse) resp.getEntity())
                  .build()));
    }
    dispatchVendedCredentials(catalogName, namespaceObj, registerTableRequest.name());
    return resp;
  }

  @Override
  public Response renameTable(
      String prefix,
      RenameTableRequest renameTableRequest,
      UUID idempotencyKey,
      RealmContext realmContext,
      SecurityContext securityContext) {
    String catalogName = prefixParser.prefixToCatalogName(prefix);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.BEFORE_RENAME_TABLE)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.BEFORE_RENAME_TABLE,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.RENAME_TABLE_REQUEST, renameTableRequest)
                  .build()));
    }
    Response resp =
        delegate.renameTable(
            prefix, renameTableRequest, idempotencyKey, realmContext, securityContext);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.AFTER_RENAME_TABLE)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.AFTER_RENAME_TABLE,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.RENAME_TABLE_REQUEST, renameTableRequest)
                  .build()));
    }
    return resp;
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
    String catalogName = prefixParser.prefixToCatalogName(prefix);
    Namespace namespaceObj =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.BEFORE_UPDATE_TABLE)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.BEFORE_UPDATE_TABLE,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .put(EventAttributes.TABLE_NAME, table)
                  .put(EventAttributes.UPDATE_TABLE_REQUEST, commitTableRequest)
                  .build()));
    }
    Response resp =
        delegate.updateTable(
            prefix,
            namespace,
            table,
            commitTableRequest,
            idempotencyKey,
            realmContext,
            securityContext);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.AFTER_UPDATE_TABLE)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.AFTER_UPDATE_TABLE,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .put(EventAttributes.TABLE_NAME, table)
                  .put(EventAttributes.UPDATE_TABLE_REQUEST, commitTableRequest)
                  .put(
                      EventAttributes.TABLE_METADATA,
                      ((LoadTableResponse) resp.getEntity()).tableMetadata())
                  .build()));
    }
    return resp;
  }

  @Override
  public Response createView(
      String prefix,
      String namespace,
      CreateViewRequest createViewRequest,
      RealmContext realmContext,
      SecurityContext securityContext) {
    String catalogName = prefixParser.prefixToCatalogName(prefix);
    Namespace namespaceObj =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.BEFORE_CREATE_VIEW)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.BEFORE_CREATE_VIEW,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .put(EventAttributes.VIEW_NAME, createViewRequest.name())
                  .put(EventAttributes.CREATE_VIEW_REQUEST, createViewRequest)
                  .build()));
    }
    Response resp =
        delegate.createView(prefix, namespace, createViewRequest, realmContext, securityContext);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.AFTER_CREATE_VIEW)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.AFTER_CREATE_VIEW,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .put(EventAttributes.VIEW_NAME, createViewRequest.name())
                  .put(EventAttributes.LOAD_VIEW_RESPONSE, (LoadViewResponse) resp.getEntity())
                  .build()));
    }
    return resp;
  }

  @Override
  public Response registerView(
      String prefix,
      String namespace,
      RegisterViewRequest registerViewRequest,
      UUID idempotencyKey,
      RealmContext realmContext,
      SecurityContext securityContext) {
    String catalogName = prefixParser.prefixToCatalogName(prefix);
    Namespace namespaceObj =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.BEFORE_REGISTER_VIEW)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.BEFORE_REGISTER_VIEW,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .put(EventAttributes.VIEW_NAME, registerViewRequest.name())
                  .put(EventAttributes.REGISTER_VIEW_REQUEST, registerViewRequest)
                  .build()));
    }
    Response resp =
        delegate.registerView(
            prefix, namespace, registerViewRequest, idempotencyKey, realmContext, securityContext);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.AFTER_REGISTER_VIEW)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.AFTER_REGISTER_VIEW,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .put(EventAttributes.VIEW_NAME, registerViewRequest.name())
                  .put(EventAttributes.LOAD_VIEW_RESPONSE, (LoadViewResponse) resp.getEntity())
                  .build()));
    }
    return resp;
  }

  @Override
  public Response listViews(
      String prefix,
      String namespace,
      String pageToken,
      Integer pageSize,
      RealmContext realmContext,
      SecurityContext securityContext) {
    String catalogName = prefixParser.prefixToCatalogName(prefix);
    Namespace namespaceObj =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.BEFORE_LIST_VIEWS)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.BEFORE_LIST_VIEWS,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .build()));
    }
    Response resp =
        delegate.listViews(prefix, namespace, pageToken, pageSize, realmContext, securityContext);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.AFTER_LIST_VIEWS)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.AFTER_LIST_VIEWS,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .build()));
    }
    return resp;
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
    String catalogName = prefixParser.prefixToCatalogName(prefix);
    Namespace namespaceObj =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.BEFORE_LOAD_CREDENTIALS)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.BEFORE_LOAD_CREDENTIALS,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .put(EventAttributes.TABLE_NAME, table)
                  .build()));
    }
    Response resp =
        delegate.loadCredentials(
            prefix, namespace, table, planId, referencedBy, realmContext, securityContext);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.AFTER_LOAD_CREDENTIALS)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.AFTER_LOAD_CREDENTIALS,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .put(EventAttributes.TABLE_NAME, table)
                  .build()));
    }
    dispatchVendedCredentials(catalogName, namespaceObj, table);
    return resp;
  }

  @Override
  public Response loadView(
      String prefix,
      String namespace,
      String view,
      String referencedBy,
      RealmContext realmContext,
      SecurityContext securityContext) {
    String catalogName = prefixParser.prefixToCatalogName(prefix);
    Namespace namespaceObj =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.BEFORE_LOAD_VIEW)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.BEFORE_LOAD_VIEW,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .put(EventAttributes.VIEW_NAME, view)
                  .build()));
    }
    Response resp =
        delegate.loadView(prefix, namespace, view, referencedBy, realmContext, securityContext);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.AFTER_LOAD_VIEW)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.AFTER_LOAD_VIEW,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .put(EventAttributes.VIEW_NAME, view)
                  .put(EventAttributes.LOAD_VIEW_RESPONSE, (LoadViewResponse) resp.getEntity())
                  .build()));
    }
    return resp;
  }

  @Override
  public Response viewExists(
      String prefix,
      String namespace,
      String view,
      RealmContext realmContext,
      SecurityContext securityContext) {
    String catalogName = prefixParser.prefixToCatalogName(prefix);
    Namespace namespaceObj =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.BEFORE_CHECK_EXISTS_VIEW)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.BEFORE_CHECK_EXISTS_VIEW,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .put(EventAttributes.VIEW_NAME, view)
                  .build()));
    }
    Response resp = delegate.viewExists(prefix, namespace, view, realmContext, securityContext);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.AFTER_CHECK_EXISTS_VIEW)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.AFTER_CHECK_EXISTS_VIEW,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .put(EventAttributes.VIEW_NAME, view)
                  .build()));
    }
    return resp;
  }

  @Override
  public Response dropView(
      String prefix,
      String namespace,
      String view,
      UUID idempotencyKey,
      RealmContext realmContext,
      SecurityContext securityContext) {
    String catalogName = prefixParser.prefixToCatalogName(prefix);
    Namespace namespaceObj =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.BEFORE_DROP_VIEW)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.BEFORE_DROP_VIEW,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .put(EventAttributes.VIEW_NAME, view)
                  .build()));
    }
    Response resp =
        delegate.dropView(prefix, namespace, view, idempotencyKey, realmContext, securityContext);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.AFTER_DROP_VIEW)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.AFTER_DROP_VIEW,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .put(EventAttributes.VIEW_NAME, view)
                  .build()));
    }
    return resp;
  }

  @Override
  public Response renameView(
      String prefix,
      RenameTableRequest renameTableRequest,
      UUID idempotencyKey,
      RealmContext realmContext,
      SecurityContext securityContext) {
    String catalogName = prefixParser.prefixToCatalogName(prefix);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.BEFORE_RENAME_VIEW)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.BEFORE_RENAME_VIEW,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.RENAME_TABLE_REQUEST, renameTableRequest)
                  .build()));
    }
    Response resp =
        delegate.renameView(
            prefix, renameTableRequest, idempotencyKey, realmContext, securityContext);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.AFTER_RENAME_VIEW)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.AFTER_RENAME_VIEW,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.RENAME_TABLE_REQUEST, renameTableRequest)
                  .build()));
    }
    return resp;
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
    String catalogName = prefixParser.prefixToCatalogName(prefix);
    Namespace namespaceObj =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.BEFORE_REPLACE_VIEW)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.BEFORE_REPLACE_VIEW,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .put(EventAttributes.VIEW_NAME, view)
                  .put(EventAttributes.COMMIT_VIEW_REQUEST, commitViewRequest)
                  .build()));
    }
    Response resp =
        delegate.replaceView(
            prefix,
            namespace,
            view,
            commitViewRequest,
            idempotencyKey,
            realmContext,
            securityContext);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.AFTER_REPLACE_VIEW)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.AFTER_REPLACE_VIEW,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .put(EventAttributes.VIEW_NAME, view)
                  .put(EventAttributes.COMMIT_VIEW_REQUEST, commitViewRequest)
                  .put(EventAttributes.LOAD_VIEW_RESPONSE, (LoadViewResponse) resp.getEntity())
                  .build()));
    }
    return resp;
  }

  @Override
  public Response commitTransaction(
      String prefix,
      CommitTransactionRequest commitTransactionRequest,
      UUID idempotencyKey,
      RealmContext realmContext,
      SecurityContext securityContext) {
    String catalogName = prefixParser.prefixToCatalogName(prefix);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.BEFORE_COMMIT_TRANSACTION)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.BEFORE_COMMIT_TRANSACTION,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.COMMIT_TRANSACTION_REQUEST, commitTransactionRequest)
                  .build()));
    }
    if (polarisEventDispatcher.hasListeners(PolarisEventType.BEFORE_UPDATE_TABLE)) {
      for (UpdateTableRequest req : commitTransactionRequest.tableChanges()) {
        polarisEventDispatcher.dispatch(
            new PolarisEvent(
                PolarisEventType.BEFORE_UPDATE_TABLE,
                eventMetadataFactory.create(),
                ImmutableAttributeMap.builder()
                    .put(EventAttributes.CATALOG_NAME, catalogName)
                    .put(EventAttributes.NAMESPACE, req.identifier().namespace())
                    .put(EventAttributes.TABLE_NAME, req.identifier().name())
                    .put(EventAttributes.UPDATE_TABLE_REQUEST, req)
                    .build()));
      }
    }
    Response resp =
        delegate.commitTransaction(
            prefix, commitTransactionRequest, idempotencyKey, realmContext, securityContext);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.AFTER_COMMIT_TRANSACTION)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.AFTER_COMMIT_TRANSACTION,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.COMMIT_TRANSACTION_REQUEST, commitTransactionRequest)
                  .build()));
    }
    Map<TableIdentifier, TableMetadata> tableMetadataByIdentifier =
        eventAttributeMap.getRequired(EventAttributes.TABLE_METADATAS);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.AFTER_UPDATE_TABLE)) {
      for (UpdateTableRequest req : commitTransactionRequest.tableChanges()) {
        TableMetadata tableMetadata = tableMetadataByIdentifier.get(req.identifier());
        polarisEventDispatcher.dispatch(
            new PolarisEvent(
                PolarisEventType.AFTER_UPDATE_TABLE,
                eventMetadataFactory.create(),
                ImmutableAttributeMap.builder()
                    .put(EventAttributes.CATALOG_NAME, catalogName)
                    .put(EventAttributes.NAMESPACE, req.identifier().namespace())
                    .put(EventAttributes.TABLE_NAME, req.identifier().name())
                    .put(EventAttributes.UPDATE_TABLE_REQUEST, req)
                    .put(EventAttributes.TABLE_METADATA, tableMetadata)
                    .build()));
      }
    }
    return resp;
  }

  @Override
  public Response reportMetrics(
      String prefix,
      String namespace,
      String table,
      ReportMetricsRequest reportMetricsRequest,
      RealmContext realmContext,
      SecurityContext securityContext) {
    return delegate.reportMetrics(
        prefix, namespace, table, reportMetricsRequest, realmContext, securityContext);
  }

  @Override
  public Response sendNotification(
      String prefix,
      String namespace,
      String table,
      NotificationRequest notificationRequest,
      RealmContext realmContext,
      SecurityContext securityContext) {
    String catalogName = prefixParser.prefixToCatalogName(prefix);
    Namespace namespaceObj =
        NamespaceUtils.splitNamespace(namespace, NamespaceUtils.DEFAULT_NAMESPACE_SEPARATOR);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.BEFORE_SEND_NOTIFICATION)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.BEFORE_SEND_NOTIFICATION,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .put(EventAttributes.TABLE_NAME, table)
                  .put(EventAttributes.NOTIFICATION_REQUEST, notificationRequest)
                  .build()));
    }
    Response resp =
        delegate.sendNotification(
            prefix, namespace, table, notificationRequest, realmContext, securityContext);
    if (polarisEventDispatcher.hasListeners(PolarisEventType.AFTER_SEND_NOTIFICATION)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.AFTER_SEND_NOTIFICATION,
              eventMetadataFactory.create(),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.CATALOG_NAME, catalogName)
                  .put(EventAttributes.NAMESPACE, namespaceObj)
                  .put(EventAttributes.TABLE_NAME, table)
                  .build()));
    }
    return resp;
  }

  /**
   * Sends {@code AFTER_VEND_CREDENTIALS} if the response contains storage credentials. The handler
   * describes them in the request-scoped attribute map. They are removed from it, so that one
   * vended credential never leads to two events.
   */
  private void dispatchVendedCredentials(String catalogName, Namespace namespace, String table) {
    List<String> storageActions = eventAttributeMap.remove(EventAttributes.STORAGE_ACTIONS);
    Long expiresAtMs = eventAttributeMap.remove(EventAttributes.CREDENTIAL_EXPIRES_AT_MS);
    String credentialId = eventAttributeMap.remove(EventAttributes.CREDENTIAL_ID);
    if (storageActions == null
        || !polarisEventDispatcher.hasListeners(PolarisEventType.AFTER_VEND_CREDENTIALS)) {
      return;
    }
    ImmutableAttributeMap.Builder attributes =
        ImmutableAttributeMap.builder()
            .put(EventAttributes.CATALOG_NAME, catalogName)
            .put(EventAttributes.NAMESPACE, namespace)
            .put(EventAttributes.TABLE_NAME, table)
            .put(EventAttributes.TABLE_IDENTIFIER, TableIdentifier.of(namespace, table))
            .put(EventAttributes.STORAGE_ACTIONS, storageActions);
    if (expiresAtMs != null) {
      attributes.put(EventAttributes.CREDENTIAL_EXPIRES_AT_MS, expiresAtMs);
    }
    if (credentialId != null) {
      attributes.put(EventAttributes.CREDENTIAL_ID, credentialId);
    }
    polarisEventDispatcher.dispatch(
        new PolarisEvent(
            PolarisEventType.AFTER_VEND_CREDENTIALS,
            eventMetadataFactory.create(),
            attributes.build()));
  }
}
