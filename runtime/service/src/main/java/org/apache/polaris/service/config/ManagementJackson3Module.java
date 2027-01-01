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

import java.util.function.Function;
import org.apache.polaris.core.admin.model.AddGrantRequest;
import org.apache.polaris.core.admin.model.Catalog;
import org.apache.polaris.core.admin.model.CatalogRole;
import org.apache.polaris.core.admin.model.CreateCatalogRequest;
import org.apache.polaris.core.admin.model.CreateCatalogRoleRequest;
import org.apache.polaris.core.admin.model.CreatePrincipalRequest;
import org.apache.polaris.core.admin.model.CreatePrincipalRoleRequest;
import org.apache.polaris.core.admin.model.GrantCatalogRoleRequest;
import org.apache.polaris.core.admin.model.GrantPrincipalRoleRequest;
import org.apache.polaris.core.admin.model.GrantResource;
import org.apache.polaris.core.admin.model.Principal;
import org.apache.polaris.core.admin.model.PrincipalRole;
import org.apache.polaris.core.admin.model.RevokeGrantRequest;
import tools.jackson.core.JsonParser;
import tools.jackson.databind.DeserializationContext;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ValueDeserializer;
import tools.jackson.databind.module.SimpleModule;

/** Jackson 3 deserializers for the legacy management request payloads. */
public final class ManagementJackson3Module extends SimpleModule {
  public ManagementJackson3Module() {
    super("polaris-management-jackson3");
    bind(
        CreateCatalogRequest.class,
        "catalog",
        Catalog.class,
        catalog -> CreateCatalogRequest.builder().setCatalog(catalog).build());
    bind(
        CreatePrincipalRoleRequest.class,
        "principalRole",
        PrincipalRole.class,
        role -> CreatePrincipalRoleRequest.builder().setPrincipalRole(role).build());
    bind(
        GrantPrincipalRoleRequest.class,
        "principalRole",
        PrincipalRole.class,
        role -> GrantPrincipalRoleRequest.builder().setPrincipalRole(role).build());
    bind(
        CreateCatalogRoleRequest.class,
        "catalogRole",
        CatalogRole.class,
        role -> CreateCatalogRoleRequest.builder().setCatalogRole(role).build());
    bind(
        GrantCatalogRoleRequest.class,
        "catalogRole",
        CatalogRole.class,
        role -> GrantCatalogRoleRequest.builder().setCatalogRole(role).build());
    bind(
        AddGrantRequest.class,
        "grant",
        GrantResource.class,
        grant -> AddGrantRequest.builder().setGrant(grant).build());
    bind(
        RevokeGrantRequest.class,
        "grant",
        GrantResource.class,
        grant -> RevokeGrantRequest.builder().setGrant(grant).build());
    addDeserializer(
        CreatePrincipalRequest.class,
        new ValueDeserializer<CreatePrincipalRequest>() {
          @Override
          public CreatePrincipalRequest deserialize(JsonParser parser, DeserializationContext ctx) {
            JsonNode root = ctx.readTree(parser);
            var builder = CreatePrincipalRequest.builder();
            if (root.has("principal")) {
              builder.setPrincipal(ctx.readTreeAsValue(root.get("principal"), Principal.class));
              builder.setCredentialRotationRequired(
                  ctx.readTreeAsValue(root.get("credentialRotationRequired"), Boolean.class));
            } else {
              builder.setPrincipal(ctx.readTreeAsValue(root, Principal.class));
            }
            return builder.build();
          }
        });
  }

  private <T, V> void bind(Class<T> request, String field, Class<V> payload, Function<V, T> wrap) {
    addDeserializer(
        request,
        new ValueDeserializer<T>() {
          @Override
          public T deserialize(JsonParser parser, DeserializationContext ctx) {
            JsonNode root = ctx.readTree(parser);
            JsonNode value = root.has(field) ? root.get(field) : root;
            return wrap.apply(ctx.readTreeAsValue(value, payload));
          }
        });
  }
}
