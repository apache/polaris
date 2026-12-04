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
package org.apache.polaris.service.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

class PolarisIcebergObjectMapperCustomizerTest {

  private static ObjectMapper customizedMapper() {
    ObjectMapper mapper = new ObjectMapper();
    new PolarisIcebergObjectMapperCustomizer("10M").customize(mapper);
    return mapper;
  }

  @Test
  void rejectsContentAfterTheFirstJsonValue() {
    ObjectMapper mapper = customizedMapper();
    assertThatThrownBy(() -> mapper.readTree("{\"a\":1} trailing"))
        .isInstanceOf(JsonProcessingException.class);
  }

  @Test
  void acceptsASingleJsonValue() throws JsonProcessingException {
    ObjectMapper mapper = customizedMapper();
    assertThat(mapper.readTree("{\"a\":1}").get("a").asInt()).isEqualTo(1);
  }
}
