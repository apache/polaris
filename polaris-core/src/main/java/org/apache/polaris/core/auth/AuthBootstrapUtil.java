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

package org.apache.polaris.core.auth;

import static com.google.common.base.Preconditions.checkState;

import com.google.common.base.Preconditions;
import java.util.Optional;
import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.entity.PolarisBaseEntity;
import org.apache.polaris.core.entity.PolarisEntityConstants;
import org.apache.polaris.core.entity.PolarisEntityCore;
import org.apache.polaris.core.entity.PolarisEntitySubType;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.entity.PolarisPrincipalSecrets;
import org.apache.polaris.core.entity.PolarisPrivilege;
import org.apache.polaris.core.entity.PrincipalEntity;
import org.apache.polaris.core.entity.PrincipalRoleEntity;
import org.apache.polaris.core.persistence.PolarisMetaStoreManager;
import org.apache.polaris.core.persistence.dao.entity.BaseResult;
import org.apache.polaris.core.persistence.dao.entity.CreatePrincipalResult;
import org.apache.polaris.core.persistence.dao.entity.EntityResult;
import org.apache.polaris.core.persistence.dao.entity.GenerateEntityIdResult;
import org.apache.polaris.core.persistence.dao.entity.LoadGrantsResult;
import org.apache.polaris.core.persistence.dao.entity.PrincipalSecretsResult;
import org.apache.polaris.core.persistence.dao.entity.PrivilegeResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Utility class for sharing root Polaris Principal setup code among all persistence
 * implementations.
 *
 * <p>Note: this class is not meant to be reused outside of Polaris code.
 */
public class AuthBootstrapUtil {
  private static final Logger LOGGER = LoggerFactory.getLogger(AuthBootstrapUtil.class);

  private AuthBootstrapUtil() {}

  public static PrincipalSecretsResult createPolarisPrincipalForRealm(
      PolarisMetaStoreManager metaStoreManager, PolarisCallContext ctx) {

    // Create a root container entity that can represent the securable for any top-level grants.
    PolarisBaseEntity rootContainer =
        new PolarisBaseEntity(
            PolarisEntityConstants.getNullId(),
            PolarisEntityConstants.getRootEntityId(),
            PolarisEntityType.ROOT,
            PolarisEntitySubType.NULL_SUBTYPE,
            PolarisEntityConstants.getRootEntityId(),
            PolarisEntityConstants.getRootContainerName());
    EntityResult rootContainerResult =
        metaStoreManager.createEntityIfNotExists(ctx, null, rootContainer);
    checkState(
        rootContainerResult.isSuccess() || rootContainerResult.alreadyExists(),
        "Unable to create the root container: %s",
        rootContainerResult.getReturnStatus());

    Optional<PrincipalEntity> existingRootPrincipal = metaStoreManager.findRootPrincipal(ctx);
    boolean rootPrincipalAlreadyExisted = existingRootPrincipal.isPresent();
    PrincipalEntity rootPrincipal;
    PolarisPrincipalSecrets createdRootPrincipalSecrets = null;
    if (existingRootPrincipal.isPresent()) {
      rootPrincipal = existingRootPrincipal.get();
    } else {
      CreatePrincipalResult principalResult =
          metaStoreManager.createPrincipal(
              ctx,
              new PrincipalEntity.Builder()
                  .setId(generateId(metaStoreManager, ctx))
                  .setName(PolarisEntityConstants.getRootPrincipalName())
                  .setCreateTimestamp(System.currentTimeMillis())
                  .build());
      if (principalResult.alreadyExists()) {
        Optional<PrincipalEntity> concurrentlyCreatedPrincipal =
            metaStoreManager.findRootPrincipal(ctx);
        checkState(concurrentlyCreatedPrincipal.isPresent(), "Unable to load the root principal");
        rootPrincipal = concurrentlyCreatedPrincipal.get();
        rootPrincipalAlreadyExisted = true;
      } else {
        checkState(
            principalResult.isSuccess(),
            "Unable to create the root principal: %s",
            principalResult.getReturnStatus());
        rootPrincipal = principalResult.getPrincipal();
        createdRootPrincipalSecrets = principalResult.getPrincipalSecrets();
      }
    }

    // now create the account admin principal role
    Optional<PrincipalRoleEntity> existingServiceAdminRole =
        metaStoreManager.findPrincipalRoleByName(
            ctx, PolarisEntityConstants.getNameOfPrincipalServiceAdminRole());
    boolean serviceAdminRoleAlreadyExisted = existingServiceAdminRole.isPresent();
    PrincipalRoleEntity serviceAdminPrincipalRole;
    if (existingServiceAdminRole.isPresent()) {
      serviceAdminPrincipalRole = existingServiceAdminRole.get();
    } else {
      serviceAdminPrincipalRole =
          new PrincipalRoleEntity.Builder()
              .setId(generateId(metaStoreManager, ctx))
              .setName(PolarisEntityConstants.getNameOfPrincipalServiceAdminRole())
              .setCreateTimestamp(System.currentTimeMillis())
              .build();
      EntityResult roleResult =
          metaStoreManager.createEntityIfNotExists(ctx, null, serviceAdminPrincipalRole);
      if (roleResult.alreadyExists()) {
        Optional<PrincipalRoleEntity> concurrentlyCreatedRole =
            metaStoreManager.findPrincipalRoleByName(
                ctx, PolarisEntityConstants.getNameOfPrincipalServiceAdminRole());
        checkState(
            concurrentlyCreatedRole.isPresent(), "Unable to load the service admin principal role");
        serviceAdminPrincipalRole = concurrentlyCreatedRole.get();
        serviceAdminRoleAlreadyExisted = true;
      } else {
        checkState(
            roleResult.isSuccess(),
            "Unable to create the service admin principal role: %s",
            roleResult.getReturnStatus());
      }
    }

    // we also need to grant usage on the account-admin principal to the principal
    boolean usageGrantWasMissing =
        rootPrincipalAlreadyExisted
            && serviceAdminRoleAlreadyExisted
            && grantIsMissing(
                metaStoreManager,
                ctx,
                rootPrincipal,
                serviceAdminPrincipalRole,
                PolarisPrivilege.PRINCIPAL_ROLE_USAGE);
    PrivilegeResult usageGrant =
        metaStoreManager.grantPrivilegeOnSecurableToRole(
            ctx,
            rootPrincipal,
            null,
            serviceAdminPrincipalRole,
            PolarisPrivilege.PRINCIPAL_ROLE_USAGE);
    checkState(
        usageGrant.isSuccess(),
        "Unable to grant usage on the service admin principal role: %s",
        usageGrant.getReturnStatus());
    if (usageGrantWasMissing) {
      LOGGER.warn(
          "The root principal did not hold {} on the service admin principal role; bootstrap has"
              + " granted it again.",
          PolarisPrivilege.PRINCIPAL_ROLE_USAGE);
    }

    // grant SERVICE_MANAGE_ACCESS on the rootContainer to the serviceAdminPrincipalRole
    boolean manageAccessGrantWasMissing =
        serviceAdminRoleAlreadyExisted
            && grantIsMissing(
                metaStoreManager,
                ctx,
                serviceAdminPrincipalRole,
                rootContainer,
                PolarisPrivilege.SERVICE_MANAGE_ACCESS);
    PrivilegeResult manageAccessGrant =
        metaStoreManager.grantPrivilegeOnSecurableToRole(
            ctx,
            serviceAdminPrincipalRole,
            null,
            rootContainer,
            PolarisPrivilege.SERVICE_MANAGE_ACCESS);
    checkState(
        manageAccessGrant.isSuccess(),
        "Unable to grant service management on the root container: %s",
        manageAccessGrant.getReturnStatus());
    if (manageAccessGrantWasMissing) {
      LOGGER.warn(
          "The service admin principal role did not hold {} on the root container; bootstrap has"
              + " granted it again.",
          PolarisPrivilege.SERVICE_MANAGE_ACCESS);
    }

    if (rootPrincipalAlreadyExisted) {
      LOGGER.info("Realm is already bootstrapped (root principal exists).");
      return new PrincipalSecretsResult(
          BaseResult.ReturnStatus.ENTITY_ALREADY_EXISTS, "realm is already bootstrapped");
    }
    // Return the secrets as they were created: a metastore that stores only secret hashes cannot
    // give the client secret back when the secrets are loaded again.
    return new PrincipalSecretsResult(createdRootPrincipalSecrets);
  }

  private static boolean grantIsMissing(
      PolarisMetaStoreManager metaStoreManager,
      PolarisCallContext ctx,
      PolarisEntityCore grantee,
      PolarisEntityCore securable,
      PolarisPrivilege privilege) {
    LoadGrantsResult grants = metaStoreManager.loadGrantsToGrantee(ctx, grantee);
    checkState(
        grants.isSuccess(),
        "Unable to load the grants of '%s': %s",
        grantee.getName(),
        grants.getReturnStatus());
    return grants.getGrantRecords().stream()
        .noneMatch(record ->
            record.getSecurableCatalogId() == securable.getCatalogId()
                && record.getSecurableId() == securable.getId()
                && record.getPrivilegeCode() == privilege.getCode());
  }

  private static long generateId(PolarisMetaStoreManager metaStoreManager, PolarisCallContext ctx) {
    GenerateEntityIdResult res = metaStoreManager.generateNewEntityId(ctx);
    Preconditions.checkState(res.isSuccess(), "Unable to generate id for polaris entity");
    return res.getId();
  }
}
