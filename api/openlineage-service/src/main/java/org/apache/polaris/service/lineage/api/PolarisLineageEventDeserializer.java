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

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.ObjectCodec;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonNode;
import io.openlineage.server.OpenLineage;
import java.io.IOException;

/**
 * Deserializes an OpenLineage event JSON body into a {@link PolarisLineageEvent} wrapping the
 * correct {@link OpenLineage.RunEvent}, {@link OpenLineage.JobEvent}, or {@link
 * OpenLineage.DatasetEvent} variant by inspecting the trailing path segment of the {@code
 * schemaURL} field.
 *
 * <p>The OpenLineage spec requires every event to include a {@code schemaURL} pointing at the
 * variant's JSON schema fragment, e.g. {@code
 * https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent}. The fragment name is the
 * stable discriminator across spec versions.
 *
 * <p>The discriminator is only trusted when {@code schemaURL} actually points at the OpenLineage
 * schema (its prefix is {@value #OPENLINEAGE_SCHEMA_URL_PREFIX}); this prevents an arbitrary URL
 * ending in {@code /JobEvent} from steering deserialization. If {@code schemaURL} is missing, does
 * not carry that prefix, or ends in an unrecognized fragment, the body is parsed as a {@code
 * RunEvent} — the most common variant and the same fallback Marquez (the OpenLineage reference
 * server) uses.
 *
 * <p>This replaces the earlier {@code @JsonTypeInfo} + {@code TypeIdResolver} + sealed-wrapper
 * approach: a single deserializer keeps the {@code schemaURL} dispatch in one place and avoids the
 * write-side type-id round-trip that the resolver never actually emitted.
 */
public class PolarisLineageEventDeserializer extends JsonDeserializer<PolarisLineageEvent> {

  /** Canonical prefix of an OpenLineage schema URL, e.g. {@code .../2-0-2/OpenLineage.json}. */
  static final String OPENLINEAGE_SCHEMA_URL_PREFIX = "https://openlineage.io/spec/";

  @Override
  public PolarisLineageEvent deserialize(JsonParser parser, DeserializationContext context)
      throws IOException {
    ObjectCodec codec = parser.getCodec();
    // Not codec.readTree(): with FAIL_ON_TRAILING_TOKENS, it rejects the events after this one in a
    // batch.
    JsonNode node = context.readTree(parser);
    JsonNode schemaUrl = node.get("schemaURL");
    Class<? extends OpenLineage.BaseEvent> target =
        variantFor(schemaUrl == null ? null : schemaUrl.asText());
    return new PolarisLineageEvent(codec.treeToValue(node, target));
  }

  private static Class<? extends OpenLineage.BaseEvent> variantFor(String schemaUrl) {
    // Only trust the trailing fragment as a discriminator when the URL is actually an OpenLineage
    // schema URL; otherwise fall back to RunEvent rather than let an arbitrary URL pick the
    // variant.
    if (schemaUrl == null || !schemaUrl.startsWith(OPENLINEAGE_SCHEMA_URL_PREFIX)) {
      return OpenLineage.RunEvent.class;
    }
    String[] segments = schemaUrl.split("/");
    String tail = segments[segments.length - 1];
    return switch (tail) {
      case "JobEvent" -> OpenLineage.JobEvent.class;
      case "DatasetEvent" -> OpenLineage.DatasetEvent.class;
      default -> OpenLineage.RunEvent.class;
    };
  }
}
