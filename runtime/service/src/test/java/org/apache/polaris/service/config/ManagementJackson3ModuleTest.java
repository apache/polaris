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

import java.util.stream.Stream;
import org.apache.polaris.core.admin.model.AddGrantRequest;
import org.apache.polaris.core.admin.model.CreateCatalogRequest;
import org.apache.polaris.core.admin.model.CreateCatalogRoleRequest;
import org.apache.polaris.core.admin.model.CreatePrincipalRequest;
import org.apache.polaris.core.admin.model.CreatePrincipalRoleRequest;
import org.apache.polaris.core.admin.model.GrantCatalogRoleRequest;
import org.apache.polaris.core.admin.model.GrantPrincipalRoleRequest;
import org.apache.polaris.core.admin.model.RevokeGrantRequest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

class ManagementJackson3ModuleTest {
  private static final ObjectMapper MAPPER =
      JsonMapper.builder()
          .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
          .addModule(new ManagementJackson3Module())
          .build();

  @ParameterizedTest
  @MethodSource("requestShapes")
  void acceptsLegacyAndCurrentRequestShapes(Class<?> type, String field, String payload) {
    Object legacy = MAPPER.readValue(payload, type);
    Object current = MAPPER.readValue("{\"" + field + "\":" + payload + ",\"future\":true}", type);

    assertThat(current).usingRecursiveComparison().isEqualTo(legacy);
  }

  static Stream<Arguments> requestShapes() {
    String catalog =
        """
        {"type":"INTERNAL","name":"warehouse",
         "storageConfigInfo":{"storageType":"FILE","allowedLocations":["file:///tmp/catalog/"]},
         "properties":{"default-base-location":"file:///tmp/catalog/"}}
        """;
    String role = "{\"name\":\"analyst\",\"properties\":{\"owner\":\"test\"}}";
    String grant = "{\"type\":\"catalog\",\"privilege\":\"TABLE_CREATE\"}";
    return Stream.of(
        Arguments.of(CreateCatalogRequest.class, "catalog", catalog),
        Arguments.of(CreatePrincipalRequest.class, "principal", role),
        Arguments.of(CreatePrincipalRoleRequest.class, "principalRole", role),
        Arguments.of(GrantPrincipalRoleRequest.class, "principalRole", role),
        Arguments.of(CreateCatalogRoleRequest.class, "catalogRole", role),
        Arguments.of(GrantCatalogRoleRequest.class, "catalogRole", role),
        Arguments.of(AddGrantRequest.class, "grant", grant),
        Arguments.of(RevokeGrantRequest.class, "grant", grant));
  }

  @Test
  void preservesCredentialRotationFlag() {
    CreatePrincipalRequest current =
        MAPPER.readValue(
            "{\"principal\":{\"name\":\"alice\"},\"credentialRotationRequired\":true}",
            CreatePrincipalRequest.class);

    assertThat(current.getCredentialRotationRequired()).isTrue();
  }

  @Test
  void rejectsUnknownGrantType() {
    assertThatThrownBy(
            () -> MAPPER.readValue("{\"grant\":{\"type\":\"invalid\"}}", AddGrantRequest.class))
        .isInstanceOf(JacksonException.class);
  }
}
