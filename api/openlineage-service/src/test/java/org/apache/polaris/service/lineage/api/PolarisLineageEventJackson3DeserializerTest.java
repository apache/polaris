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

import static org.assertj.core.api.Assertions.assertThat;

import io.openlineage.server.OpenLineage;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

/** Verifies Jackson 3 dispatches OpenLineage payloads to their event variants. */
class PolarisLineageEventJackson3DeserializerTest {

  private static final String SCHEMA_BASE = "https://openlineage.io/spec/2-0-2/OpenLineage.json";
  private static final ObjectMapper MAPPER = JsonMapper.builder().build();

  @Test
  void dispatchesRunJobAndDatasetEvents() throws Exception {
    assertThat(parse(runEvent()).event()).isInstanceOf(OpenLineage.RunEvent.class);
    assertThat(parse(jobEvent()).event()).isInstanceOf(OpenLineage.JobEvent.class);
    assertThat(parse(datasetEvent()).event()).isInstanceOf(OpenLineage.DatasetEvent.class);
  }

  @Test
  void fallsBackToRunEventWhenSchemaUrlIsMissingOrUnknown() throws Exception {
    assertThat(parse(runEventWithoutSchemaUrl()).event()).isInstanceOf(OpenLineage.RunEvent.class);
    assertThat(parse(runEventWithUnknownSchemaUrl()).event())
        .isInstanceOf(OpenLineage.RunEvent.class);
  }

  private static PolarisLineageEvent parse(String json) throws Exception {
    return MAPPER.readValue(json, PolarisLineageEvent.class);
  }

  private static String runEvent() {
    return """
    {
      "eventTime": "2024-01-01T00:00:00Z",
      "eventType": "START",
      "run": {"runId": "123e4567-e89b-12d3-a456-426614174000"},
      "job": {"namespace": "test", "name": "job"},
      "producer": "https://example.com",
      "schemaURL": "%s#/$defs/RunEvent",
      "inputs": [],
      "outputs": []
    }
    """
        .formatted(SCHEMA_BASE);
  }

  private static String jobEvent() {
    return """
    {
      "eventTime": "2024-01-01T00:00:00Z",
      "job": {"namespace": "test", "name": "job"},
      "producer": "https://example.com",
      "schemaURL": "%s#/$defs/JobEvent"
    }
    """
        .formatted(SCHEMA_BASE);
  }

  private static String datasetEvent() {
    return """
    {
      "eventTime": "2024-01-01T00:00:00Z",
      "dataset": {"namespace": "db", "name": "orders_daily"},
      "producer": "https://example.com",
      "schemaURL": "%s#/$defs/DatasetEvent"
    }
    """
        .formatted(SCHEMA_BASE);
  }

  private static String runEventWithoutSchemaUrl() {
    return runEvent().replace("\"schemaURL\": \"" + SCHEMA_BASE + "#/$defs/RunEvent\",", "");
  }

  private static String runEventWithUnknownSchemaUrl() {
    return runEvent().replace(SCHEMA_BASE + "#/$defs/RunEvent", "https://example.com/UnknownEvent");
  }
}
