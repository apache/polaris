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

package org.apache.polaris.extensions.events.kafka;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.polaris.core.collection.ImmutableAttributeMap;
import org.apache.polaris.service.events.EventAttributes;
import org.apache.polaris.service.events.ImmutablePolarisEventMetadata;
import org.apache.polaris.service.events.PolarisEvent;
import org.apache.polaris.service.events.PolarisEventType;
import org.junit.jupiter.api.Test;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

class EventToJsonMapperTest {

  @Test
  void includesVendedCredentialAttributes() {
    PolarisEvent event =
        new PolarisEvent(
            PolarisEventType.AFTER_VEND_CREDENTIALS,
            ImmutablePolarisEventMetadata.builder().realmId("test-realm").build(),
            ImmutableAttributeMap.builder()
                .put(EventAttributes.TABLE_IDENTIFIER, TableIdentifier.of("ns", "table"))
                .put(EventAttributes.STORAGE_ACTIONS, List.of("READ", "LIST"))
                .put(EventAttributes.CREDENTIAL_EXPIRES_AT_MS, 1893553445000L)
                .put(EventAttributes.CREDENTIAL_ID, "ASIATESTACCESSKEYID")
                .build());

    Map<String, Object> json =
        JsonMapper.shared()
            .readValue(new EventToJsonMapper().eventToJson(event), new TypeReference<>() {});

    assertThat(json)
        .containsEntry("table_identifier", List.of("ns", "table"))
        .containsEntry("storage_actions", List.of("READ", "LIST"))
        .containsEntry("credential_expires_at_ms", 1893553445000L)
        .containsEntry("credential_id", "ASIATESTACCESSKEYID");
  }

  @Test
  void omitsAbsentCredentialAttributes() {
    PolarisEvent event =
        new PolarisEvent(
            PolarisEventType.AFTER_VEND_CREDENTIALS,
            ImmutablePolarisEventMetadata.builder().realmId("test-realm").build(),
            ImmutableAttributeMap.builder()
                .put(EventAttributes.STORAGE_ACTIONS, List.of("READ", "LIST"))
                .build());

    Map<String, Object> json =
        JsonMapper.shared()
            .readValue(new EventToJsonMapper().eventToJson(event), new TypeReference<>() {});

    assertThat(json)
        .containsOnlyKeys("event_type", "event_id", "timestamp", "storage_actions", "realm_id");
  }
}
