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
package org.apache.polaris.service.catalog.generic;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.SecurityContext;
import org.apache.iceberg.catalog.Namespace;
import org.apache.polaris.core.context.RealmContext;
import org.apache.polaris.service.catalog.CatalogPrefixParser;
import org.apache.polaris.service.events.EventAttributes;
import org.apache.polaris.service.events.PolarisEvent;
import org.apache.polaris.service.events.PolarisEventDispatcher;
import org.apache.polaris.service.events.PolarisEventMetadata;
import org.apache.polaris.service.events.PolarisEventMetadataFactory;
import org.apache.polaris.service.events.PolarisEventType;
import org.apache.polaris.service.types.CreateGenericTableRequest;
import org.apache.polaris.service.types.GenericTable;
import org.apache.polaris.service.types.LoadGenericTableResponse;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

public class CatalogGenericTableEventServiceDelegatorTest {

  private static final Namespace NAMESPACE = Namespace.of("db", "team");
  private static final String NAMESPACE_PATH = "db\u001Fteam";
  private static final String TABLE_NAME = "generic_tbl";

  private GenericTableCatalogAdapter delegate;
  private PolarisEventDispatcher eventDispatcher;
  private PolarisEventMetadataFactory eventMetadataFactory;
  private CatalogPrefixParser prefixParser;
  private CatalogGenericTableEventServiceDelegator delegator;

  @BeforeEach
  void setUp() {
    delegate = mock(GenericTableCatalogAdapter.class);
    eventDispatcher = mock(PolarisEventDispatcher.class);
    eventMetadataFactory = mock(PolarisEventMetadataFactory.class);
    prefixParser = mock(CatalogPrefixParser.class);
    when(prefixParser.prefixToCatalogName(anyString())).thenReturn("test-catalog");
    when(eventMetadataFactory.create())
        .thenReturn(PolarisEventMetadata.builder().realmId("test-realm").build());
    when(eventDispatcher.hasListeners(any())).thenReturn(true);

    delegator =
        new CatalogGenericTableEventServiceDelegator(
            delegate, eventDispatcher, eventMetadataFactory, prefixParser);
  }

  @Test
  void createDropLoadAndListEmitStandardIdentifierAttributes() {
    CreateGenericTableRequest createRequest =
        CreateGenericTableRequest.builder().setName(TABLE_NAME).setFormat("delta").build();
    GenericTable table = GenericTable.builder().setName(TABLE_NAME).setFormat("delta").build();
    when(delegate.createGenericTable(anyString(), anyString(), any(), any(), any(), any()))
        .thenReturn(
            Response.ok(LoadGenericTableResponse.builder().setTable(table).build()).build());
    when(delegate.dropGenericTable(anyString(), anyString(), anyString(), any(), any()))
        .thenReturn(Response.ok().build());
    when(delegate.loadGenericTable(anyString(), anyString(), anyString(), any(), any(), any()))
        .thenReturn(
            Response.ok(LoadGenericTableResponse.builder().setTable(table).build()).build());
    when(delegate.listGenericTables(anyString(), anyString(), any(), any(), any(), any()))
        .thenReturn(Response.ok().build());

    delegator.createGenericTable(
        "prefix",
        NAMESPACE_PATH,
        createRequest,
        null,
        mock(RealmContext.class),
        mock(SecurityContext.class));
    delegator.dropGenericTable(
        "prefix",
        NAMESPACE_PATH,
        TABLE_NAME,
        mock(RealmContext.class),
        mock(SecurityContext.class));
    delegator.loadGenericTable(
        "prefix",
        NAMESPACE_PATH,
        TABLE_NAME,
        null,
        mock(RealmContext.class),
        mock(SecurityContext.class));
    delegator.listGenericTables(
        "prefix",
        NAMESPACE_PATH,
        null,
        null,
        mock(RealmContext.class),
        mock(SecurityContext.class));

    assertHasNamespaceAndTableName(PolarisEventType.BEFORE_CREATE_GENERIC_TABLE, TABLE_NAME);
    assertHasNamespaceAndTableName(PolarisEventType.AFTER_CREATE_GENERIC_TABLE, TABLE_NAME);
    assertHasNamespaceAndTableName(PolarisEventType.BEFORE_DROP_GENERIC_TABLE, TABLE_NAME);
    assertHasNamespaceAndTableName(PolarisEventType.AFTER_DROP_GENERIC_TABLE, TABLE_NAME);
    assertHasNamespaceAndTableName(PolarisEventType.BEFORE_LOAD_GENERIC_TABLE, TABLE_NAME);
    assertHasNamespaceAndTableName(PolarisEventType.AFTER_LOAD_GENERIC_TABLE, TABLE_NAME);

    PolarisEvent beforeList = firstDispatchedEvent(PolarisEventType.BEFORE_LIST_GENERIC_TABLES);
    assertThat(beforeList.attributes().get(EventAttributes.NAMESPACE)).isEqualTo(NAMESPACE);
    assertThat(beforeList.attributes().containsKey(EventAttributes.TABLE_NAME)).isFalse();
    assertThat(beforeList.attributes().get(EventAttributes.NAMESPACE_NAME))
        .isEqualTo(NAMESPACE_PATH);

    PolarisEvent afterList = firstDispatchedEvent(PolarisEventType.AFTER_LIST_GENERIC_TABLES);
    assertThat(afterList.attributes().get(EventAttributes.NAMESPACE)).isEqualTo(NAMESPACE);
    assertThat(afterList.attributes().containsKey(EventAttributes.TABLE_NAME)).isFalse();
  }

  private void assertHasNamespaceAndTableName(PolarisEventType eventType, String tableName) {
    PolarisEvent event = firstDispatchedEvent(eventType);
    assertThat(event.attributes().get(EventAttributes.NAMESPACE)).isEqualTo(NAMESPACE);
    assertThat(event.attributes().get(EventAttributes.TABLE_NAME)).isEqualTo(tableName);
    assertThat(event.attributes().get(EventAttributes.NAMESPACE_NAME)).isEqualTo(NAMESPACE_PATH);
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
