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
package org.apache.polaris.service.lineage.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.openlineage.server.OpenLineage;
import tools.jackson.core.JacksonException;
import tools.jackson.core.JsonParser;
import tools.jackson.databind.DeserializationContext;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ValueDeserializer;

/** Jackson 3 deserializer for the Jackson 2-generated OpenLineage event classes. */
public final class PolarisLineageEventJackson3Deserializer
    extends ValueDeserializer<PolarisLineageEvent> {

  private static final ObjectMapper LEGACY_MAPPER = new ObjectMapper().findAndRegisterModules();

  @Override
  public PolarisLineageEvent deserialize(JsonParser parser, DeserializationContext context)
      throws JacksonException {
    JsonNode node = context.readTree(parser);
    String schemaUrl = node.has("schemaURL") ? node.get("schemaURL").asString() : null;
    Class<? extends OpenLineage.BaseEvent> target =
        PolarisLineageEventDeserializer.variantForSchemaUrl(schemaUrl);
    try {
      return new PolarisLineageEvent(LEGACY_MAPPER.readValue(node.toString(), target));
    } catch (Exception e) {
      return context.reportInputMismatch(
          PolarisLineageEvent.class, "Unable to parse OpenLineage event: %s", e.getMessage());
    }
  }
}
