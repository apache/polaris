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

package org.apache.polaris.extension.auth.ranger.utils;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.commons.lang3.StringUtils;
import org.apache.polaris.core.auth.PathSegment;
import org.apache.polaris.core.auth.PolarisAuthorizableOperation;
import org.apache.polaris.core.auth.PolarisPrincipal;
import org.apache.polaris.core.auth.PolarisPrincipalAttributePrefixes;
import org.apache.polaris.core.auth.PolarisSecurable;
import org.apache.polaris.core.entity.PolarisEntity;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.persistence.PolarisResolvedPathWrapper;
import org.apache.polaris.core.persistence.ResolvedPolarisEntity;
import org.apache.ranger.authz.api.RangerAuthzException;
import org.apache.ranger.authz.model.RangerAccessInfo;
import org.apache.ranger.authz.model.RangerResourceInfo;
import org.apache.ranger.authz.model.RangerUserInfo;
import org.apache.ranger.authz.util.RangerResourceNameParser;
import org.jspecify.annotations.Nullable;

public class RangerUtils {

  // the resource hierarchy of the Polaris service-def, keyed by the type of the leaf resource
  private static final Map<String, RangerResourceNameParser> RRN_PARSERS =
      Map.of(
          "root", rrnParser("root"),
          "principal", rrnParser("root/principal"),
          "catalog", rrnParser("root/catalog"),
          "namespace", rrnParser("root/catalog/namespace"),
          "table", rrnParser("root/catalog/namespace/table"),
          "policy", rrnParser("root/catalog/namespace/policy"));

  public static String toResourceType(PolarisEntityType entityType) {
    return switch (entityType) {
      case ROOT -> "root";
      case PRINCIPAL -> "principal";
      case CATALOG -> "catalog";
      case NAMESPACE -> "namespace";
      case TABLE_LIKE -> "table";
      case POLICY -> "policy";
      default -> throw new UnsupportedOperationException(entityType + ": unsupported entity type");
    };
  }

  /**
   * Builds the Ranger authz-api user DTO, including derived namespaced principal attributes.
   *
   * <p>Apache Ranger 2.9.0's embedded authorizer constructs {@code RangerAccessRequestImpl} from
   * the user name, groups, and roles only and does not copy {@link RangerUserInfo#getAttributes()}
   * onto the request that policy evaluation uses. These attributes are still populated so the DTO
   * matches the authz-api contract; they cannot currently change a Ranger policy decision.
   */
  public static RangerUserInfo toUserInfo(PolarisPrincipal principal) {
    return new RangerUserInfo(
        principal.getName(), getUserAttributes(principal), null, principal.getRoles());
  }

  /**
   * Builds the access to evaluate for {@code securable}, or for {@code resolvedPath} if no
   * securable is given. The resource is named after the securable, so that an entity that does not
   * exist is evaluated as itself rather than as its deepest existing parent, which {@code
   * resolvedPath} ends at. The resource attributes come from the entities of {@code resolvedPath}.
   */
  public static RangerAccessInfo toAccessInfo(
      PolarisResolvedPathWrapper resolvedPath,
      @Nullable PolarisSecurable securable,
      PolarisAuthorizableOperation authzOp,
      Set<String> privileges,
      String realmContextId) {
    RangerResourceInfo resource = new RangerResourceInfo();
    resource.setName(
        securable == null
            ? toResourcePath(resolvedPath, realmContextId)
            : toResourcePath(securable.getPathSegments(), realmContextId));
    resource.setAttributes(getResourceAttributes(resolvedPath));
    return new RangerAccessInfo(resource, authzOp.name(), privileges);
  }

  public static String toResourcePath(
      PolarisResolvedPathWrapper resolvedPath, String realmContextId) {
    return toResourcePath(
        resolvedPath.getResolvedFullPath().stream()
            .map(ResolvedPolarisEntity::getEntity)
            .filter(entity -> entity.getType() != PolarisEntityType.ROOT)
            .map(entity -> new PathSegment(entity.getType(), entity.getName()))
            .toList(),
        realmContextId);
  }

  private static String toResourcePath(List<PathSegment> path, String realmContextId) {
    String resourceType =
        path.isEmpty()
            ? toResourceType(PolarisEntityType.ROOT)
            : toResourceType(path.get(path.size() - 1).entityType());

    List<String> values = new ArrayList<>();
    values.add(realmContextId);

    // A Polaris path carries one entity per namespace level, while the hierarchy above has a
    // single namespace resource. Every level therefore collapses into one value, and
    // toResourceName() escapes the separator between them so that the value is not read back
    // as several resources.
    StringBuilder namespaceLevels = null;
    for (PathSegment segment : path) {
      if (segment.entityType() == PolarisEntityType.NAMESPACE) {
        if (namespaceLevels == null) {
          namespaceLevels = new StringBuilder(segment.name());
        } else {
          namespaceLevels
              .append(RangerResourceNameParser.DEFAULT_RRN_RESOURCE_SEP)
              .append(segment.name());
        }

        continue;
      }

      if (namespaceLevels != null) {
        values.add(namespaceLevels.toString());
        namespaceLevels = null;
      }

      values.add(segment.name());
    }

    if (namespaceLevels != null) {
      values.add(namespaceLevels.toString());
    }

    return resourceType
        + RangerResourceNameParser.RRN_RESOURCE_TYPE_SEP
        + RRN_PARSERS.get(resourceType).toResourceName(values.toArray(new String[0]));
  }

  private static RangerResourceNameParser rrnParser(String template) {
    try {
      return new RangerResourceNameParser(template);
    } catch (RangerAuthzException excp) {
      throw new IllegalStateException(template + ": invalid resource template", excp);
    }
  }

  private static Map<String, Object> getResourceAttributes(
      PolarisResolvedPathWrapper resourcePath) {
    Map<String, Object> ret = null;

    for (ResolvedPolarisEntity resolvedEntity : resourcePath.getResolvedFullPath()) {
      PolarisEntity entity = resolvedEntity.getEntity();

      if (StringUtils.isNotBlank(entity.getProperties())) {
        if (ret == null) {
          ret = new HashMap<>(entity.getPropertiesAsMap());
        } else {
          ret.putAll(entity.getPropertiesAsMap());
        }
      }
    }

    return ret == null ? Collections.emptyMap() : ret;
  }

  private static Map<String, Object> getUserAttributes(PolarisPrincipal principal) {
    Map<String, String> derived =
        PolarisPrincipalAttributePrefixes.derivedStringAttributes(principal);
    return derived.isEmpty() ? Collections.emptyMap() : new HashMap<>(derived);
  }
}
