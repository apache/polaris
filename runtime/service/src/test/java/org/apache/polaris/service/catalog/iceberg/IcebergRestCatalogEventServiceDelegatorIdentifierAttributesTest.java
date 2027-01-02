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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.SecurityContext;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.rest.requests.CreateNamespaceRequest;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.CreateViewRequest;
import org.apache.iceberg.rest.requests.RegisterTableRequest;
import org.apache.iceberg.rest.requests.RegisterViewRequest;
import org.apache.iceberg.rest.responses.CreateNamespaceResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.rest.responses.LoadViewResponse;
import org.apache.iceberg.types.Types;
import org.apache.polaris.core.collection.MutableAttributeMap;
import org.apache.polaris.core.context.RealmContext;
import org.apache.polaris.service.catalog.CatalogPrefixParser;
import org.apache.polaris.service.events.EventAttributes;
import org.apache.polaris.service.events.PolarisEvent;
import org.apache.polaris.service.events.PolarisEventDispatcher;
import org.apache.polaris.service.events.PolarisEventMetadata;
import org.apache.polaris.service.events.PolarisEventMetadataFactory;
import org.apache.polaris.service.events.PolarisEventType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

public class IcebergRestCatalogEventServiceDelegatorIdentifierAttributesTest {

  private static final Namespace NAMESPACE = Namespace.of("db", "team");
  private static final String NAMESPACE_PATH = "db\u001Fteam";

  private IcebergCatalogAdapter delegate;
  private PolarisEventDispatcher eventDispatcher;
  private PolarisEventMetadataFactory eventMetadataFactory;
  private CatalogPrefixParser prefixParser;
  private IcebergRestCatalogEventServiceDelegator delegator;

  @BeforeEach
  void setUp() {
    delegate = mock(IcebergCatalogAdapter.class);
    eventDispatcher = mock(PolarisEventDispatcher.class);
    eventMetadataFactory = mock(PolarisEventMetadataFactory.class);
    prefixParser = mock(CatalogPrefixParser.class);
    when(prefixParser.prefixToCatalogName(anyString())).thenReturn("test-catalog");
    when(eventMetadataFactory.create())
        .thenReturn(PolarisEventMetadata.builder().realmId("test-realm").build());
    when(eventDispatcher.hasListeners(any())).thenReturn(true);

    delegator =
        new IcebergRestCatalogEventServiceDelegator(
            delegate,
            eventDispatcher,
            eventMetadataFactory,
            prefixParser,
            new MutableAttributeMap());
  }

  @Test
  void beforeCreateNamespaceSetsNamespaceAttribute() {
    CreateNamespaceRequest request =
        CreateNamespaceRequest.builder().withNamespace(NAMESPACE).build();
    when(delegate.createNamespace(anyString(), any(), any(), any(), any()))
        .thenReturn(
            Response.ok(CreateNamespaceResponse.builder().withNamespace(NAMESPACE).build())
                .build());

    delegator.createNamespace(
        "prefix", request, null, mock(RealmContext.class), mock(SecurityContext.class));

    PolarisEvent beforeEvent = firstDispatchedEvent(PolarisEventType.BEFORE_CREATE_NAMESPACE);
    assertThat(beforeEvent.attributes().get(EventAttributes.NAMESPACE)).isEqualTo(NAMESPACE);
  }

  @Test
  void dropNamespaceEventsSetNamespaceAttribute() {
    when(delegate.dropNamespace(anyString(), anyString(), any(), any(), any()))
        .thenReturn(Response.noContent().build());

    delegator.dropNamespace(
        "prefix", NAMESPACE_PATH, null, mock(RealmContext.class), mock(SecurityContext.class));

    PolarisEvent beforeEvent = firstDispatchedEvent(PolarisEventType.BEFORE_DROP_NAMESPACE);
    assertThat(beforeEvent.attributes().get(EventAttributes.NAMESPACE)).isEqualTo(NAMESPACE);
    assertThat(beforeEvent.attributes().get(EventAttributes.NAMESPACE_FQN))
        .isEqualTo(NAMESPACE_PATH);

    PolarisEvent afterEvent = firstDispatchedEvent(PolarisEventType.AFTER_DROP_NAMESPACE);
    assertThat(afterEvent.attributes().get(EventAttributes.NAMESPACE)).isEqualTo(NAMESPACE);
    assertThat(afterEvent.attributes().get(EventAttributes.NAMESPACE_FQN))
        .isEqualTo(NAMESPACE_PATH);
  }

  @Test
  void beforeCreateAndRegisterTableSetTableName() {
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
    CreateTableRequest createRequest =
        CreateTableRequest.builder().withName("created_table").withSchema(schema).build();
    when(delegate.createTable(anyString(), anyString(), any(), any(), any(), any(), any()))
        .thenReturn(Response.ok(mock(LoadTableResponse.class)).build());

    delegator.createTable(
        "prefix",
        NAMESPACE_PATH,
        createRequest,
        null,
        null,
        mock(RealmContext.class),
        mock(SecurityContext.class));

    assertThat(
            firstDispatchedEvent(PolarisEventType.BEFORE_CREATE_TABLE)
                .attributes()
                .get(EventAttributes.TABLE_NAME))
        .isEqualTo("created_table");

    RegisterTableRequest registerRequest = mock(RegisterTableRequest.class);
    when(registerRequest.name()).thenReturn("registered_table");
    when(delegate.registerTable(anyString(), anyString(), any(), any(), any(), any(), any()))
        .thenReturn(Response.ok(mock(LoadTableResponse.class)).build());

    delegator.registerTable(
        "prefix",
        NAMESPACE_PATH,
        registerRequest,
        null,
        null,
        mock(RealmContext.class),
        mock(SecurityContext.class));

    assertThat(
            firstDispatchedEvent(PolarisEventType.BEFORE_REGISTER_TABLE)
                .attributes()
                .get(EventAttributes.TABLE_NAME))
        .isEqualTo("registered_table");
  }

  @Test
  void beforeCreateAndRegisterViewSetViewName() {
    CreateViewRequest createViewRequest = mock(CreateViewRequest.class);
    when(createViewRequest.name()).thenReturn("created_view");
    when(delegate.createView(anyString(), anyString(), any(), any(), any()))
        .thenReturn(Response.ok(mock(LoadViewResponse.class)).build());

    delegator.createView(
        "prefix",
        NAMESPACE_PATH,
        createViewRequest,
        mock(RealmContext.class),
        mock(SecurityContext.class));

    assertThat(
            firstDispatchedEvent(PolarisEventType.BEFORE_CREATE_VIEW)
                .attributes()
                .get(EventAttributes.VIEW_NAME))
        .isEqualTo("created_view");

    RegisterViewRequest registerViewRequest = mock(RegisterViewRequest.class);
    when(registerViewRequest.name()).thenReturn("registered_view");
    when(delegate.registerView(anyString(), anyString(), any(), any(), any(), any()))
        .thenReturn(Response.ok(mock(LoadViewResponse.class)).build());

    delegator.registerView(
        "prefix",
        NAMESPACE_PATH,
        registerViewRequest,
        null,
        mock(RealmContext.class),
        mock(SecurityContext.class));

    assertThat(
            firstDispatchedEvent(PolarisEventType.BEFORE_REGISTER_VIEW)
                .attributes()
                .get(EventAttributes.VIEW_NAME))
        .isEqualTo("registered_view");
  }

  private PolarisEvent firstDispatchedEvent(PolarisEventType eventType) {
    ArgumentCaptor<PolarisEvent> eventCaptor = ArgumentCaptor.forClass(PolarisEvent.class);
    verify(eventDispatcher, atLeastOnce()).dispatch(eventCaptor.capture());
    return eventCaptor.getAllValues().stream()
        .filter(event -> event.type() == eventType)
        .findFirst()
        .orElseThrow(() -> new AssertionError("No dispatched event of type " + eventType));
  }
}
