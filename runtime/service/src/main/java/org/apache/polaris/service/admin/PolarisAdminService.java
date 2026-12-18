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
package org.apache.polaris.service.admin;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static org.apache.polaris.service.catalog.common.ExceptionUtils.noSuchNamespaceException;
import static org.apache.polaris.service.catalog.common.ExceptionUtils.notFoundExceptionForTableLikeEntity;

import com.google.common.base.Strings;
import jakarta.enterprise.context.RequestScoped;
import jakarta.inject.Inject;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Stream;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.StructuredLogKeys;
import org.apache.polaris.core.admin.model.AuthenticationParameters;
import org.apache.polaris.core.admin.model.AwsStorageConfigInfo;
import org.apache.polaris.core.admin.model.BearerAuthenticationParameters;
import org.apache.polaris.core.admin.model.Catalog;
import org.apache.polaris.core.admin.model.CatalogGrant;
import org.apache.polaris.core.admin.model.CatalogPrivilege;
import org.apache.polaris.core.admin.model.CatalogRole;
import org.apache.polaris.core.admin.model.ConnectionConfigInfo;
import org.apache.polaris.core.admin.model.CreateCatalogRequest;
import org.apache.polaris.core.admin.model.ExternalCatalog;
import org.apache.polaris.core.admin.model.GrantResource;
import org.apache.polaris.core.admin.model.NamespaceGrant;
import org.apache.polaris.core.admin.model.NamespacePrivilege;
import org.apache.polaris.core.admin.model.OAuthClientCredentialsParameters;
import org.apache.polaris.core.admin.model.PolicyGrant;
import org.apache.polaris.core.admin.model.PolicyPrivilege;
import org.apache.polaris.core.admin.model.Principal;
import org.apache.polaris.core.admin.model.PrincipalRole;
import org.apache.polaris.core.admin.model.PrincipalWithCredentials;
import org.apache.polaris.core.admin.model.PrincipalWithCredentialsCredentials;
import org.apache.polaris.core.admin.model.ResetPrincipalRequest;
import org.apache.polaris.core.admin.model.SemanticModelGrant;
import org.apache.polaris.core.admin.model.SemanticModelPrivilege;
import org.apache.polaris.core.admin.model.StorageConfigInfo;
import org.apache.polaris.core.admin.model.TableGrant;
import org.apache.polaris.core.admin.model.TablePrivilege;
import org.apache.polaris.core.admin.model.UpdateCatalogRequest;
import org.apache.polaris.core.admin.model.UpdateCatalogRoleRequest;
import org.apache.polaris.core.admin.model.UpdatePrincipalRequest;
import org.apache.polaris.core.admin.model.UpdatePrincipalRoleRequest;
import org.apache.polaris.core.admin.model.ViewGrant;
import org.apache.polaris.core.admin.model.ViewPrivilege;
import org.apache.polaris.core.auth.AuthorizationRequest;
import org.apache.polaris.core.auth.AuthorizationState;
import org.apache.polaris.core.auth.PathSegment;
import org.apache.polaris.core.auth.PolarisAuthorizableOperation;
import org.apache.polaris.core.auth.PolarisAuthorizer;
import org.apache.polaris.core.auth.PolarisPrincipal;
import org.apache.polaris.core.auth.PolarisPrincipalAttributes;
import org.apache.polaris.core.auth.PolarisSecurable;
import org.apache.polaris.core.auth.PrivilegeGrantAuthorizationIntent;
import org.apache.polaris.core.auth.RoleAssignmentAuthorizationIntent;
import org.apache.polaris.core.auth.RootPrivilegeGrantAuthorizationIntent;
import org.apache.polaris.core.auth.SingleTargetAuthorizationIntent;
import org.apache.polaris.core.auth.TargetlessAuthorizationIntent;
import org.apache.polaris.core.catalog.PolarisCatalogHelpers;
import org.apache.polaris.core.config.FeatureConfiguration;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.connection.AuthenticationParametersDpo;
import org.apache.polaris.core.connection.ConnectionConfigInfoDpo;
import org.apache.polaris.core.context.CallContext;
import org.apache.polaris.core.entity.CatalogEntity;
import org.apache.polaris.core.entity.CatalogRoleEntity;
import org.apache.polaris.core.entity.NamespaceEntity;
import org.apache.polaris.core.entity.PolarisBaseEntity;
import org.apache.polaris.core.entity.PolarisEntity;
import org.apache.polaris.core.entity.PolarisEntityConstants;
import org.apache.polaris.core.entity.PolarisEntityCore;
import org.apache.polaris.core.entity.PolarisEntitySubType;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.entity.PolarisGrantRecord;
import org.apache.polaris.core.entity.PolarisPrincipalSecrets;
import org.apache.polaris.core.entity.PolarisPrivilege;
import org.apache.polaris.core.entity.PrincipalEntity;
import org.apache.polaris.core.entity.PrincipalRoleEntity;
import org.apache.polaris.core.entity.table.GenericTableEntity;
import org.apache.polaris.core.entity.table.IcebergTableLikeEntity;
import org.apache.polaris.core.entity.table.federated.FederatedEntities;
import org.apache.polaris.core.exceptions.CommitConflictException;
import org.apache.polaris.core.identity.dpo.ServiceIdentityInfoDpo;
import org.apache.polaris.core.identity.provider.ServiceIdentityProvider;
import org.apache.polaris.core.persistence.PolarisMetaStoreManager;
import org.apache.polaris.core.persistence.PolarisResolvedPathWrapper;
import org.apache.polaris.core.persistence.dao.entity.BaseResult;
import org.apache.polaris.core.persistence.dao.entity.CreateCatalogResult;
import org.apache.polaris.core.persistence.dao.entity.CreatePrincipalResult;
import org.apache.polaris.core.persistence.dao.entity.DropEntityResult;
import org.apache.polaris.core.persistence.dao.entity.EntityResult;
import org.apache.polaris.core.persistence.dao.entity.LoadGrantsResult;
import org.apache.polaris.core.persistence.dao.entity.PrincipalSecretsResult;
import org.apache.polaris.core.persistence.dao.entity.PrivilegeResult;
import org.apache.polaris.core.persistence.resolver.PolarisResolutionManifest;
import org.apache.polaris.core.persistence.resolver.ResolutionManifestFactory;
import org.apache.polaris.core.persistence.resolver.Resolvable;
import org.apache.polaris.core.persistence.resolver.ResolvedPathKey;
import org.apache.polaris.core.persistence.resolver.ResolverPath;
import org.apache.polaris.core.persistence.resolver.ResolverStatus;
import org.apache.polaris.core.policy.PolicyEntity;
import org.apache.polaris.core.policy.exceptions.NoSuchPolicyException;
import org.apache.polaris.core.secrets.SecretReference;
import org.apache.polaris.core.secrets.UserSecretsManager;
import org.apache.polaris.core.semantic.SemanticModelEntity;
import org.apache.polaris.core.semantic.exceptions.NoSuchSemanticModelException;
import org.apache.polaris.core.storage.PolarisStorageConfigurationInfo;
import org.apache.polaris.core.storage.StorageLocation;
import org.apache.polaris.core.storage.aws.AwsStorageConfigurationInfo;
import org.apache.polaris.core.storage.aws.S3CredentialVendingMechanism;
import org.apache.polaris.core.storage.azure.AzureStorageConfigurationInfo;
import org.apache.polaris.service.catalog.common.PolarisSecurableMapper;
import org.apache.polaris.service.catalog.validation.IcebergPropertiesValidation;
import org.apache.polaris.service.config.ReservedProperties;
import org.apache.polaris.service.storage.S3CredentialVendingMechanisms;
import org.apache.polaris.service.types.PolicyIdentifier;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Just as an Iceberg Catalog represents the logical model of Iceberg business logic to manage
 * Namespaces, Tables and Views, abstracted away from Iceberg REST objects, this class represents
 * the logical model for managing realm-level Catalogs, Principals, Roles, and Grants.
 *
 * <p>Different API implementers could expose different REST, gRPC, etc., interfaces that delegate
 * to this logical model without being tightly coupled to a single frontend protocol, and can
 * provide different implementations of PolarisEntityManager to abstract away the implementation of
 * the persistence layer.
 */
@RequestScoped
public class PolarisAdminService {
  private static final Logger LOGGER = LoggerFactory.getLogger(PolarisAdminService.class);

  private final CallContext callContext;
  private final RealmConfig realmConfig;
  private final ResolutionManifestFactory resolutionManifestFactory;
  private final PolarisPrincipal polarisPrincipal;
  private final PolarisAuthorizer authorizer;
  private final PolarisMetaStoreManager metaStoreManager;
  private final UserSecretsManager userSecretsManager;
  private final ServiceIdentityProvider serviceIdentityProvider;
  private final ReservedProperties reservedProperties;
  private final S3CredentialVendingMechanisms vendingMechanisms;
  private final CatalogConfigValidators catalogConfigValidators;

  @Inject
  public PolarisAdminService(
      @NonNull CallContext callContext,
      @NonNull ResolutionManifestFactory resolutionManifestFactory,
      @NonNull PolarisMetaStoreManager metaStoreManager,
      @NonNull UserSecretsManager userSecretsManager,
      @NonNull ServiceIdentityProvider serviceIdentityProvider,
      @NonNull PolarisPrincipal principal,
      @NonNull PolarisAuthorizer authorizer,
      @NonNull ReservedProperties reservedProperties,
      @NonNull S3CredentialVendingMechanisms vendingMechanisms,
      @NonNull CatalogConfigValidators catalogConfigValidators) {
    this.callContext = callContext;
    this.realmConfig = callContext.getRealmConfig();
    this.resolutionManifestFactory = resolutionManifestFactory;
    this.metaStoreManager = metaStoreManager;
    this.polarisPrincipal = principal;
    this.authorizer = authorizer;
    this.userSecretsManager = userSecretsManager;
    this.serviceIdentityProvider = serviceIdentityProvider;
    this.reservedProperties = reservedProperties;
    this.catalogConfigValidators = catalogConfigValidators;
    this.vendingMechanisms = vendingMechanisms;
  }

  private PolarisCallContext getCurrentPolarisContext() {
    return callContext.getPolarisCallContext();
  }

  private UserSecretsManager getUserSecretsManager() {
    return userSecretsManager;
  }

  private ServiceIdentityProvider getServiceIdentityProvider() {
    return serviceIdentityProvider;
  }

  private PolarisResolutionManifest newResolutionManifest(@Nullable String catalogName) {
    return resolutionManifestFactory.createResolutionManifest(polarisPrincipal, catalogName);
  }

  private static PrincipalEntity getPrincipalByName(
      PolarisResolutionManifest resolutionManifest, String principalName) {
    return Optional.ofNullable(
            resolutionManifest.getResolvedTopLevelEntity(
                principalName, PolarisEntityType.PRINCIPAL))
        .map(PolarisResolvedPathWrapper::getRawLeafEntity)
        .map(PrincipalEntity::of)
        .orElseThrow(() -> new NotFoundException("Principal %s not found", principalName));
  }

  private static PrincipalRoleEntity getPrincipalRoleByName(
      PolarisResolutionManifest resolutionManifest, String principalRoleName) {
    return Optional.ofNullable(
            resolutionManifest.getResolvedTopLevelEntity(
                principalRoleName, PolarisEntityType.PRINCIPAL_ROLE))
        .map(PolarisResolvedPathWrapper::getRawLeafEntity)
        .map(PrincipalRoleEntity::of)
        .orElseThrow(() -> new NotFoundException("PrincipalRole %s not found", principalRoleName));
  }

  private static CatalogEntity getCatalogByName(
      PolarisResolutionManifest resolutionManifest, String catalogName) {
    return Optional.ofNullable(resolutionManifest.getResolvedCatalogEntity())
        .filter(c -> c.getName().equals(catalogName))
        .orElseThrow(() -> new NotFoundException("Catalog %s not found", catalogName));
  }

  private static CatalogRoleEntity getCatalogRoleByName(
      PolarisResolutionManifest resolutionManifest, String catalogRoleName) {
    return Optional.ofNullable(
            resolutionManifest.getResolvedPath(ResolvedPathKey.ofCatalogRole(catalogRoleName)))
        .map(PolarisResolvedPathWrapper::getRawLeafEntity)
        .map(CatalogRoleEntity::of)
        .orElseThrow(() -> new NotFoundException("CatalogRole %s not found", catalogRoleName));
  }

  private void authorizeBasicRootOperationOrThrow(PolarisAuthorizableOperation op) {
    PolarisResolutionManifest resolutionManifest = newResolutionManifest(null);
    AuthorizationState authorizationState = new AuthorizationState(resolutionManifest);
    AuthorizationRequest authorizationRequest =
        new AuthorizationRequest(polarisPrincipal, List.of(new TargetlessAuthorizationIntent(op)));
    authorizer.resolveAuthorizationInputs(authorizationState, authorizationRequest);
    PolarisResolvedPathWrapper rootContainerWrapper =
        resolutionManifest.getResolvedRootContainerEntityAsPath();
    authorizer.authorize(authorizationState, authorizationRequest).throwIfDenied();
  }

  private PolarisResolutionManifest authorizeBasicTopLevelEntityOperationOrThrow(
      PolarisAuthorizableOperation op, String topLevelEntityName, PolarisEntityType entityType) {
    String referenceCatalogName =
        entityType == PolarisEntityType.CATALOG ? topLevelEntityName : null;
    return authorizeBasicTopLevelEntityOperationOrThrow(
        op, topLevelEntityName, entityType, referenceCatalogName);
  }

  private PolarisResolutionManifest authorizeBasicTopLevelEntityOperationOrThrow(
      PolarisAuthorizableOperation op,
      String topLevelEntityName,
      PolarisEntityType entityType,
      @Nullable String referenceCatalogName) {
    PolarisResolutionManifest resolutionManifest = newResolutionManifest(referenceCatalogName);
    resolutionManifest.addTopLevelName(topLevelEntityName, entityType, false /* isOptional */);
    AuthorizationState authorizationState = new AuthorizationState(resolutionManifest);
    if (referenceCatalogName != null) {
      authorizationState.select(Resolvable.REFERENCE_CATALOG);
    }
    AuthorizationRequest authorizationRequest =
        new AuthorizationRequest(
            polarisPrincipal,
            List.of(
                new SingleTargetAuthorizationIntent(
                    op, PolarisSecurable.of(new PathSegment(entityType, topLevelEntityName)))));
    authorizer.resolveAuthorizationInputs(authorizationState, authorizationRequest);
    ResolverStatus status = resolutionManifest.getPrimaryResolverStatusOrThrow();
    if (status.getStatus() == ResolverStatus.StatusEnum.ENTITY_COULD_NOT_BE_RESOLVED) {
      throw new NotFoundException(
          "TopLevelEntity of type %s does not exist: %s", entityType, topLevelEntityName);
    }
    PolarisResolvedPathWrapper topLevelEntityWrapper =
        resolutionManifest.getResolvedTopLevelEntity(topLevelEntityName, entityType);

    PolarisEntity entity = topLevelEntityWrapper.getResolvedLeafEntity().getEntity();
    if (isSelfEntity(entity) && isSelfOperation(op) && hasFullPrincipalRoleScope()) {
      LOGGER
          .atDebug()
          .addKeyValue(StructuredLogKeys.PRINCIPAL_NAME, topLevelEntityName)
          .log("Allowing rotate own credentials");
    } else {
      authorizer.authorize(authorizationState, authorizationRequest).throwIfDenied();
    }
    return resolutionManifest;
  }

  /**
   * Returns true if the target entity is the same as the current authenticated {@link
   * PolarisPrincipal}.
   */
  private boolean isSelfEntity(PolarisEntity entity) {
    // External principals are not backed by the metastore, so they can never be the stored target
    // entity: a name match would be an accidental collision, not genuine self-service. Denying the
    // shortcut forces such callers through the authorizer.
    boolean externalPrincipal =
        polarisPrincipal
            .getAttributes()
            .getOptional(PolarisPrincipalAttributes.EXTERNAL_PRINCIPAL_ATTRIBUTE_KEY)
            .orElse(false);
    if (externalPrincipal) {
      return false;
    }
    // Entity name is unique for (realm_id, catalog_id, parent_id, type_code),
    // which is reduced to (realm_id, type_code) for top-level entities;
    // so there can be only one principal with a given name inside any realm.
    return entity.getType() == PolarisEntityType.PRINCIPAL
        && entity.getName().equals(polarisPrincipal.getName());
  }

  /**
   * Returns true if the operation is a "self" operation, that is, an operation that is being
   * performed by the principal on itself.
   *
   * <p>TODO: If we do add more "self" privilege operations for PRINCIPAL targets this should be
   * extracted into an EnumSet and/or pushed down into PolarisAuthorizer.
   */
  private static boolean isSelfOperation(PolarisAuthorizableOperation op) {
    return op.equals(PolarisAuthorizableOperation.ROTATE_CREDENTIALS);
  }

  /**
   * Returns true if the caller authenticated with the {@code PRINCIPAL_ROLE:ALL} pseudo-role. Only
   * such callers may rotate their own credentials without an authorizer check; a caller with a
   * narrowed principal-role scope is authorized like any other caller.
   */
  private boolean hasFullPrincipalRoleScope() {
    return polarisPrincipal
        .getAttributes()
        .getOptional(PolarisPrincipalAttributes.PRINCIPAL_ROLE_ALL_ATTRIBUTE_KEY)
        .orElse(false);
  }

  private PolarisResolutionManifest authorizeBasicCatalogRoleOperationOrThrow(
      PolarisAuthorizableOperation op, String catalogName, String catalogRoleName) {
    PolarisResolutionManifest resolutionManifest = newResolutionManifest(catalogName);
    resolutionManifest.addPath(new ResolverPath(ResolvedPathKey.ofCatalogRole(catalogRoleName)));
    AuthorizationState authorizationState = new AuthorizationState(resolutionManifest);
    AuthorizationRequest authorizationRequest =
        new AuthorizationRequest(
            polarisPrincipal,
            List.of(
                new SingleTargetAuthorizationIntent(
                    op, PolarisSecurableMapper.catalogRole(catalogName, catalogRoleName))));
    authorizer.resolveAuthorizationInputs(authorizationState, authorizationRequest);
    PolarisResolvedPathWrapper target =
        resolutionManifest.getResolvedPath(ResolvedPathKey.ofCatalogRole(catalogRoleName), true);
    if (target == null) {
      throw new NotFoundException("CatalogRole does not exist: %s", catalogRoleName);
    }
    authorizer.authorize(authorizationState, authorizationRequest).throwIfDenied();
    return resolutionManifest;
  }

  private PolarisResolutionManifest authorizeGrantOnRootContainerToPrincipalRoleOperationOrThrow(
      PolarisAuthorizableOperation op, String principalRoleName) {
    PolarisResolutionManifest resolutionManifest = newResolutionManifest(null);
    resolutionManifest.addTopLevelName(
        principalRoleName, PolarisEntityType.PRINCIPAL_ROLE, false /* isOptional */);
    AuthorizationState authorizationState = new AuthorizationState(resolutionManifest);
    AuthorizationRequest authorizationRequest =
        new AuthorizationRequest(
            polarisPrincipal,
            List.of(
                new RootPrivilegeGrantAuthorizationIntent(
                    op,
                    PolarisSecurable.of(
                        new PathSegment(PolarisEntityType.PRINCIPAL_ROLE, principalRoleName)))));
    authorizer.resolveAuthorizationInputs(authorizationState, authorizationRequest);
    ResolverStatus status = resolutionManifest.getPrimaryResolverStatusOrThrow();

    if (status.getStatus() == ResolverStatus.StatusEnum.ENTITY_COULD_NOT_BE_RESOLVED) {
      throw new NotFoundException(
          "Entity %s not found when trying to grant on root to %s",
          status.getFailedToResolvedEntityName(), principalRoleName);
    }

    PolarisResolvedPathWrapper rootContainerWrapper =
        resolutionManifest.getResolvedRootContainerEntityAsPath();
    PolarisResolvedPathWrapper principalRoleWrapper =
        resolutionManifest.getResolvedTopLevelEntity(
            principalRoleName, PolarisEntityType.PRINCIPAL_ROLE);

    authorizer.authorize(authorizationState, authorizationRequest).throwIfDenied();
    return resolutionManifest;
  }

  private PolarisResolutionManifest authorizeGrantOnPrincipalRoleToPrincipalOperationOrThrow(
      PolarisAuthorizableOperation op, String principalRoleName, String principalName) {
    PolarisResolutionManifest resolutionManifest = newResolutionManifest(null);
    resolutionManifest.addTopLevelName(
        principalRoleName, PolarisEntityType.PRINCIPAL_ROLE, false /* isOptional */);
    resolutionManifest.addTopLevelName(
        principalName, PolarisEntityType.PRINCIPAL, false /* isOptional */);
    AuthorizationState authorizationState = new AuthorizationState(resolutionManifest);
    AuthorizationRequest authorizationRequest =
        new AuthorizationRequest(
            polarisPrincipal,
            List.of(
                new RoleAssignmentAuthorizationIntent(
                    op,
                    PolarisSecurable.of(
                        new PathSegment(PolarisEntityType.PRINCIPAL_ROLE, principalRoleName)),
                    PolarisSecurable.of(
                        new PathSegment(PolarisEntityType.PRINCIPAL, principalName)))));
    authorizer.resolveAuthorizationInputs(authorizationState, authorizationRequest);
    ResolverStatus status = resolutionManifest.getPrimaryResolverStatusOrThrow();

    if (status.getStatus() == ResolverStatus.StatusEnum.ENTITY_COULD_NOT_BE_RESOLVED) {
      throw new NotFoundException(
          "Entity %s not found when trying to assign %s to %s",
          status.getFailedToResolvedEntityName(), principalRoleName, principalName);
    }

    PolarisResolvedPathWrapper principalRoleWrapper =
        resolutionManifest.getResolvedTopLevelEntity(
            principalRoleName, PolarisEntityType.PRINCIPAL_ROLE);
    PolarisResolvedPathWrapper principalWrapper =
        resolutionManifest.getResolvedTopLevelEntity(principalName, PolarisEntityType.PRINCIPAL);

    authorizer.authorize(authorizationState, authorizationRequest).throwIfDenied();
    return resolutionManifest;
  }

  private PolarisResolutionManifest authorizeGrantOnCatalogRoleToPrincipalRoleOperationOrThrow(
      PolarisAuthorizableOperation op,
      String catalogName,
      String catalogRoleName,
      String principalRoleName) {
    PolarisResolutionManifest resolutionManifest = newResolutionManifest(catalogName);
    resolutionManifest.addPath(new ResolverPath(ResolvedPathKey.ofCatalogRole(catalogRoleName)));
    resolutionManifest.addTopLevelName(
        principalRoleName, PolarisEntityType.PRINCIPAL_ROLE, false /* isOptional */);
    AuthorizationState authorizationState = new AuthorizationState(resolutionManifest);
    AuthorizationRequest authorizationRequest =
        new AuthorizationRequest(
            polarisPrincipal,
            List.of(
                new RoleAssignmentAuthorizationIntent(
                    op,
                    PolarisSecurableMapper.catalogRole(catalogName, catalogRoleName),
                    PolarisSecurable.of(
                        new PathSegment(PolarisEntityType.PRINCIPAL_ROLE, principalRoleName)))));
    authorizer.resolveAuthorizationInputs(authorizationState, authorizationRequest);
    ResolverStatus status = resolutionManifest.getPrimaryResolverStatusOrThrow();

    if (status.getStatus() == ResolverStatus.StatusEnum.ENTITY_COULD_NOT_BE_RESOLVED) {
      throw new NotFoundException(
          "Entity %s not found when trying to assign %s.%s to %s",
          status.getFailedToResolvedEntityName(), catalogName, catalogRoleName, principalRoleName);
    } else if (status.getStatus() == ResolverStatus.StatusEnum.PATH_COULD_NOT_BE_FULLY_RESOLVED) {
      throw new NotFoundException(
          "Entity %s not found when trying to assign %s.%s to %s",
          status.getFailedToResolvePath(), catalogName, catalogRoleName, principalRoleName);
    }

    PolarisResolvedPathWrapper principalRoleWrapper =
        resolutionManifest.getResolvedTopLevelEntity(
            principalRoleName, PolarisEntityType.PRINCIPAL_ROLE);
    PolarisResolvedPathWrapper catalogRoleWrapper =
        resolutionManifest.getResolvedPath(ResolvedPathKey.ofCatalogRole(catalogRoleName), true);

    authorizer.authorize(authorizationState, authorizationRequest).throwIfDenied();
    return resolutionManifest;
  }

  private PolarisResolutionManifest authorizeGrantOnCatalogOperationOrThrow(
      PolarisAuthorizableOperation op, String catalogName, String catalogRoleName) {
    PolarisResolutionManifest resolutionManifest = newResolutionManifest(catalogName);
    resolutionManifest.addTopLevelName(
        catalogName, PolarisEntityType.CATALOG, false /* isOptional */);
    resolutionManifest.addPath(new ResolverPath(ResolvedPathKey.ofCatalogRole(catalogRoleName)));
    AuthorizationState authorizationState = new AuthorizationState(resolutionManifest);
    AuthorizationRequest authorizationRequest =
        new AuthorizationRequest(
            polarisPrincipal,
            List.of(
                new PrivilegeGrantAuthorizationIntent(
                    op,
                    PolarisSecurable.of(new PathSegment(PolarisEntityType.CATALOG, catalogName)),
                    PolarisSecurableMapper.catalogRole(catalogName, catalogRoleName))));
    authorizer.resolveAuthorizationInputs(authorizationState, authorizationRequest);
    ResolverStatus status = resolutionManifest.getPrimaryResolverStatusOrThrow();

    if (status.getStatus() == ResolverStatus.StatusEnum.ENTITY_COULD_NOT_BE_RESOLVED) {
      throw new NotFoundException("Catalog not found: %s", catalogName);
    } else if (status.getStatus() == ResolverStatus.StatusEnum.PATH_COULD_NOT_BE_FULLY_RESOLVED) {
      throw new NotFoundException("CatalogRole not found: %s.%s", catalogName, catalogRoleName);
    }

    PolarisResolvedPathWrapper catalogWrapper =
        resolutionManifest.getResolvedTopLevelEntity(catalogName, PolarisEntityType.CATALOG);
    PolarisResolvedPathWrapper catalogRoleWrapper =
        resolutionManifest.getResolvedPath(ResolvedPathKey.ofCatalogRole(catalogRoleName), true);
    authorizer.authorize(authorizationState, authorizationRequest).throwIfDenied();
    return resolutionManifest;
  }

  private PolarisResolutionManifest authorizeGrantOnNamespaceOperationOrThrow(
      PolarisAuthorizableOperation op,
      String catalogName,
      Namespace namespace,
      String catalogRoleName) {
    PolarisResolutionManifest resolutionManifest = newResolutionManifest(catalogName);
    resolutionManifest.addPassthroughPath(
        new ResolverPath(Arrays.asList(namespace.levels()), PolarisEntityType.NAMESPACE));
    resolutionManifest.addPath(new ResolverPath(ResolvedPathKey.ofCatalogRole(catalogRoleName)));
    AuthorizationState authorizationState = new AuthorizationState(resolutionManifest);
    AuthorizationRequest authorizationRequest =
        new AuthorizationRequest(
            polarisPrincipal,
            List.of(
                new PrivilegeGrantAuthorizationIntent(
                    op,
                    PolarisSecurableMapper.namespace(catalogName, namespace),
                    PolarisSecurableMapper.catalogRole(catalogName, catalogRoleName))));
    authorizer.resolveAuthorizationInputs(authorizationState, authorizationRequest);
    ResolverStatus status = resolutionManifest.getPrimaryResolverStatusOrThrow();

    if (status.getStatus() == ResolverStatus.StatusEnum.ENTITY_COULD_NOT_BE_RESOLVED) {
      throw new NotFoundException("Catalog not found: %s", catalogName);
    } else if (status.getStatus() == ResolverStatus.StatusEnum.PATH_COULD_NOT_BE_FULLY_RESOLVED) {
      if (status.getFailedToResolvePath().lastEntityType() == PolarisEntityType.NAMESPACE) {
        throw noSuchNamespaceException(
            Namespace.of(status.getFailedToResolvePath().entityNames().toArray(new String[0])));
      } else {
        throw new NotFoundException("CatalogRole not found: %s.%s", catalogName, catalogRoleName);
      }
    }

    PolarisResolvedPathWrapper namespaceWrapper =
        resolutionManifest.getResolvedPath(ResolvedPathKey.ofNamespace(namespace), true);
    PolarisResolvedPathWrapper catalogRoleWrapper =
        resolutionManifest.getResolvedPath(ResolvedPathKey.ofCatalogRole(catalogRoleName), true);

    authorizer.authorize(authorizationState, authorizationRequest).throwIfDenied();
    return resolutionManifest;
  }

  private PolarisResolutionManifest authorizeGrantOnTableLikeOperationOrThrow(
      PolarisAuthorizableOperation op,
      String catalogName,
      List<PolarisEntitySubType> subTypes,
      TableIdentifier identifier,
      String catalogRoleName) {
    PolarisResolutionManifest resolutionManifest = newResolutionManifest(catalogName);
    resolutionManifest.addPassthroughPath(
        new ResolverPath(
            Arrays.asList(identifier.namespace().levels()), PolarisEntityType.NAMESPACE));
    resolutionManifest.addPassthroughPath(
        new ResolverPath(
            PolarisCatalogHelpers.tableIdentifierToList(identifier), PolarisEntityType.TABLE_LIKE));
    resolutionManifest.addPath(new ResolverPath(ResolvedPathKey.ofCatalogRole(catalogRoleName)));
    AuthorizationState authorizationState = new AuthorizationState(resolutionManifest);
    AuthorizationRequest authorizationRequest =
        new AuthorizationRequest(
            polarisPrincipal,
            List.of(
                new PrivilegeGrantAuthorizationIntent(
                    op,
                    PolarisSecurableMapper.tableLike(catalogName, identifier),
                    PolarisSecurableMapper.catalogRole(catalogName, catalogRoleName))));
    authorizer.resolveAuthorizationInputs(authorizationState, authorizationRequest);
    ResolverStatus status = resolutionManifest.getPrimaryResolverStatusOrThrow();

    if (status.getStatus() == ResolverStatus.StatusEnum.ENTITY_COULD_NOT_BE_RESOLVED) {
      throw new NotFoundException("Catalog not found: %s", catalogName);
    } else if (status.getStatus() == ResolverStatus.StatusEnum.PATH_COULD_NOT_BE_FULLY_RESOLVED) {
      if (status.getFailedToResolvePath().lastEntityType() == PolarisEntityType.NAMESPACE) {
        throw noSuchNamespaceException(
            Namespace.of(status.getFailedToResolvePath().entityNames().toArray(new String[0])));
      } else if (status.getFailedToResolvePath().lastEntityType() == PolarisEntityType.TABLE_LIKE) {
        throw notFoundExceptionForTableLikeEntity(identifier, subTypes);
      } else {
        throw new NotFoundException("CatalogRole not found: %s.%s", catalogName, catalogRoleName);
      }
    }

    CatalogEntity catalogEntity = getCatalogByName(resolutionManifest, catalogName);
    PolarisResolvedPathWrapper tableLikeWrapper =
        resolutionManifest.getResolvedPath(
            ResolvedPathKey.ofTableLike(identifier), PolarisEntitySubType.ANY_SUBTYPE, true);
    boolean rbacForFederatedCatalogsEnabled =
        realmConfig.getConfig(
            FeatureConfiguration.ENABLE_SUB_CATALOG_RBAC_FOR_FEDERATED_CATALOGS, catalogEntity);
    if (!(resolutionManifest.getIsPassthroughFacade() && rbacForFederatedCatalogsEnabled)
        && !subTypes.contains(tableLikeWrapper.getRawLeafEntity().getSubType())) {
      throw notFoundExceptionForTableLikeEntity(identifier, subTypes);
    }

    PolarisResolvedPathWrapper catalogRoleWrapper =
        resolutionManifest.getResolvedPath(ResolvedPathKey.ofCatalogRole(catalogRoleName), true);

    authorizer.authorize(authorizationState, authorizationRequest).throwIfDenied();
    return resolutionManifest;
  }

  private PolarisResolutionManifest authorizeGrantOnPolicyOperationOrThrow(
      PolarisAuthorizableOperation op,
      String catalogName,
      PolicyIdentifier identifier,
      String catalogRoleName) {
    PolarisResolutionManifest resolutionManifest = newResolutionManifest(catalogName);
    resolutionManifest.addPath(
        new ResolverPath(
            PolarisCatalogHelpers.identifierToList(identifier.namespace(), identifier.name()),
            PolarisEntityType.POLICY));
    resolutionManifest.addPath(new ResolverPath(ResolvedPathKey.ofCatalogRole(catalogRoleName)));
    AuthorizationState authorizationState = new AuthorizationState(resolutionManifest);
    AuthorizationRequest authorizationRequest =
        new AuthorizationRequest(
            polarisPrincipal,
            List.of(
                new PrivilegeGrantAuthorizationIntent(
                    op,
                    PolarisSecurableMapper.policy(catalogName, identifier),
                    PolarisSecurableMapper.catalogRole(catalogName, catalogRoleName))));
    authorizer.resolveAuthorizationInputs(authorizationState, authorizationRequest);
    ResolverStatus status = resolutionManifest.getPrimaryResolverStatusOrThrow();
    if (status.getStatus() == ResolverStatus.StatusEnum.ENTITY_COULD_NOT_BE_RESOLVED) {
      throw new NotFoundException("Catalog not found: %s", catalogName);
    } else if (status.getStatus() == ResolverStatus.StatusEnum.PATH_COULD_NOT_BE_FULLY_RESOLVED) {
      if (status.getFailedToResolvePath().lastEntityType() == PolarisEntityType.POLICY) {
        throw new NoSuchPolicyException(String.format("Policy does not exist: %s", identifier));
      } else {
        throw new NotFoundException("CatalogRole not found: %s.%s", catalogName, catalogRoleName);
      }
    }

    PolarisResolvedPathWrapper policyWrapper =
        resolutionManifest.getResolvedPath(
            ResolvedPathKey.ofPolicy(identifier.namespace(), identifier.name()), true);
    PolarisResolvedPathWrapper catalogRoleWrapper =
        resolutionManifest.getResolvedPath(ResolvedPathKey.ofCatalogRole(catalogRoleName), true);

    authorizer.authorize(authorizationState, authorizationRequest).throwIfDenied();
    return resolutionManifest;
  }

  private PolarisResolutionManifest authorizeGrantOnSemanticModelOperationOrThrow(
      PolarisAuthorizableOperation op,
      String catalogName,
      TableIdentifier identifier,
      String catalogRoleName) {
    PolarisResolutionManifest resolutionManifest = newResolutionManifest(catalogName);
    resolutionManifest.addPath(
        new ResolverPath(
            PolarisCatalogHelpers.identifierToList(identifier.namespace(), identifier.name()),
            PolarisEntityType.SEMANTIC_MODEL));
    resolutionManifest.addPath(new ResolverPath(ResolvedPathKey.ofCatalogRole(catalogRoleName)));
    AuthorizationState authorizationState = new AuthorizationState(resolutionManifest);
    AuthorizationRequest authorizationRequest =
        new AuthorizationRequest(
            polarisPrincipal,
            List.of(
                new PrivilegeGrantAuthorizationIntent(
                    op,
                    PolarisSecurableMapper.semanticModel(
                        catalogName, identifier.namespace(), identifier.name()),
                    PolarisSecurableMapper.catalogRole(catalogName, catalogRoleName))));
    authorizer.resolveAuthorizationInputs(authorizationState, authorizationRequest);
    authorizer.authorize(authorizationState, authorizationRequest).throwIfDenied();

    ResolverStatus status = resolutionManifest.getPrimaryResolverStatusOrThrow();
    if (status.getStatus() == ResolverStatus.StatusEnum.ENTITY_COULD_NOT_BE_RESOLVED) {
      throw new NotFoundException("Catalog not found: %s", catalogName);
    } else if (status.getStatus() == ResolverStatus.StatusEnum.PATH_COULD_NOT_BE_FULLY_RESOLVED) {
      if (status.getFailedToResolvePath().lastEntityType() == PolarisEntityType.SEMANTIC_MODEL) {
        throw new NoSuchSemanticModelException(
            String.format("Semantic model does not exist: %s", identifier));
      } else {
        throw new NotFoundException("CatalogRole not found: %s.%s", catalogName, catalogRoleName);
      }
    }

    return resolutionManifest;
  }

  /** Get all locations where data for a `CatalogEntity` may be stored */
  private Set<String> getCatalogLocations(CatalogEntity catalogEntity) {
    HashSet<String> catalogLocations = new HashSet<>();
    catalogLocations.add(terminateWithSlash(catalogEntity.getBaseLocation()));
    if (catalogEntity.getStorageConfigurationInfo() != null) {
      catalogLocations.addAll(
          catalogEntity.getStorageConfigurationInfo().getAllowedLocations().stream()
              .map(this::terminateWithSlash)
              .toList());
    }
    return catalogLocations;
  }

  /** Ensure a path is terminated with a `/` */
  private String terminateWithSlash(String path) {
    if (path == null) {
      return null;
    } else if (path.endsWith("/")) {
      return path;
    }
    return path + "/";
  }

  /**
   * True if the `CatalogEntity` has a default base location or allowed location that overlaps with
   * that of any existing catalog. If `ALLOW_OVERLAPPING_CATALOG_URLS` is set to true, this check
   * will be skipped.
   */
  private boolean catalogOverlapsWithExistingCatalog(CatalogEntity catalogEntity) {
    boolean allowOverlappingCatalogUrls =
        realmConfig.getConfig(FeatureConfiguration.ALLOW_OVERLAPPING_CATALOG_URLS);
    if (allowOverlappingCatalogUrls) {
      return false;
    }

    Set<String> newCatalogLocations = getCatalogLocations(catalogEntity);
    return listCatalogsUnsafe()
        .anyMatch(existingCatalog -> {
          if (existingCatalog.getName().equals(catalogEntity.getName())) {
            return false;
          }
          return getCatalogLocations(existingCatalog).stream()
              .map(StorageLocation::of)
              .anyMatch(existingLocation -> {
                return newCatalogLocations.stream()
                    .anyMatch(newLocationString -> {
                      StorageLocation newLocation = StorageLocation.of(newLocationString);
                      return newLocation.isChildOf(existingLocation)
                          || existingLocation.isChildOf(newLocation);
                    });
              });
        });
  }

  /**
   * Secrets embedded *or* simply referenced through the API model will require separate processing
   * for normalizing into resolved/verified/offloaded SecretReference objects which are then placed
   * appropriately into persistence objects.
   *
   * <p>If secrets are already direct URIs/URNs to an external secret store, we may need to validate
   * the URI/URN and/or transform into a polaris-internal URN format along with type-information or
   * other secrets-manager metadata in the referencePayload.
   *
   * <p>If secrets reference first-class Polaris-stored secrets, we must resolve the associated
   * polaris persistence entities defining access to those secrets and perform authorization.
   *
   * <p>If secrets are provided inline as part of the request, we must explicitly offload the
   * secrets into a Polaris service-level secrets manager and return the associated internal
   * references to the stored secret.
   */
  private Map<String, SecretReference> extractSecretReferences(
      ExternalCatalog catalog, PolarisEntity forEntity) {
    Map<String, SecretReference> secretReferences = new HashMap<>();
    UserSecretsManager secretsManager = getUserSecretsManager();
    if (catalog.getConnectionConfigInfo() != null) {
      ConnectionConfigInfo connectionConfig = catalog.getConnectionConfigInfo();
      AuthenticationParameters authenticationParameters =
          connectionConfig.getAuthenticationParameters();

      switch (authenticationParameters.getAuthenticationType()) {
        case OAUTH:
          {
            OAuthClientCredentialsParameters oauthClientCredentialsModel =
                (OAuthClientCredentialsParameters) authenticationParameters;
            String inlineClientSecret = oauthClientCredentialsModel.getClientSecret();
            SecretReference secretReference =
                secretsManager.writeSecret(inlineClientSecret, forEntity);
            secretReferences.put(
                AuthenticationParametersDpo.INLINE_CLIENT_SECRET_REFERENCE_KEY, secretReference);
            break;
          }
        case BEARER:
          {
            BearerAuthenticationParameters bearerAuthenticationParametersModel =
                (BearerAuthenticationParameters) authenticationParameters;
            String inlineBearerToken = bearerAuthenticationParametersModel.getBearerToken();
            SecretReference secretReference =
                secretsManager.writeSecret(inlineBearerToken, forEntity);
            secretReferences.put(
                AuthenticationParametersDpo.INLINE_BEARER_TOKEN_REFERENCE_KEY, secretReference);
            break;
          }
        case SIGV4:
          {
            // SigV4 authentication is not based on users provided secrets but based on the
            // service identity managed by Polaris. Nothing to do here.
            break;
          }
        case GCP:
          break; // only contains user IDs, not credentials
        default:
          throw new IllegalStateException(
              "Unsupported authentication type: "
                  + authenticationParameters.getAuthenticationType());
      }
    }
    return secretReferences;
  }

  private void deleteSecretReferences(
      Collection<SecretReference> secretReferences, String context) {
    secretReferences.forEach(secretReference -> {
      try {
        getUserSecretsManager().deleteSecret(secretReference);
      } catch (RuntimeException e) {
        LOGGER
            .atWarn()
            .setCause(e)
            .addKeyValue(StructuredLogKeys.SECRET_REFERENCE, secretReference.urn())
            .log("Failed to clean up secret {} while {}", secretReference.urn(), context);
      }
    });
  }

  /**
   * @see #extractSecretReferences
   */
  private boolean requiresSecretReferenceExtraction(
      @NonNull ConnectionConfigInfo connectionConfigInfo) {
    return connectionConfigInfo.getAuthenticationParameters().getAuthenticationType()
        != AuthenticationParameters.AuthenticationTypeEnum.IMPLICIT;
  }

  public PolarisEntity createCatalog(CreateCatalogRequest catalogRequest) {
    authorizeBasicRootOperationOrThrow(PolarisAuthorizableOperation.CREATE_CATALOG);
    Catalog catalog = catalogRequest.getCatalog();
    if (catalog.getStorageConfigInfo() != null) {
      validateStorageConfig(catalog.getStorageConfigInfo());
    }
    validateExternalCatalog(catalog);
    validateCatalogProperties(catalog.getProperties());
    S3CredentialVendingMechanism mechanism =
        validateS3CredentialVendingMechanism(catalog.getStorageConfigInfo());

    CatalogEntity entity = CatalogEntity.fromCatalog(realmConfig, catalog);
    catalogConfigValidators.validate(catalog);
    if (mechanism != null) {
      // Safe: CatalogEntity.Builder.processStorageConfigurationInfo always converts an
      // AwsStorageConfigInfo request to an AwsStorageConfigurationInfo.
      mechanism.validate(null, (AwsStorageConfigurationInfo) entity.getStorageConfigurationInfo());
    }

    checkArgument(entity.getId() == -1, "Entity to be created must have no ID assigned");

    if (catalogOverlapsWithExistingCatalog(entity)) {
      throw new ValidationException(
          "Cannot create Catalog %s. One or more of its locations overlaps with an existing catalog",
          entity.getName());
    }

    // After basic validations, now populate id and creation timestamp.
    entity =
        new CatalogEntity.Builder(entity)
            .setId(metaStoreManager.generateNewEntityId(getCurrentPolarisContext()).getId())
            .setCreateTimestamp(System.currentTimeMillis())
            .setProperties(reservedProperties.removeReservedProperties(entity.getPropertiesAsMap()))
            .build();

    Map<String, SecretReference> processedSecretReferences = Map.of();
    boolean catalogCreated = false;
    try {
      if (catalog instanceof ExternalCatalog externalCatalog) {
        ConnectionConfigInfo connectionConfigInfo = externalCatalog.getConnectionConfigInfo();

        if (connectionConfigInfo != null) {
          LOGGER
              .atDebug()
              .addKeyValue(StructuredLogKeys.CATALOG_NAME, entity.getName())
              .log("Creating a federated catalog");
          FeatureConfiguration.enforceFeatureEnabledOrThrow(
              realmConfig, FeatureConfiguration.ENABLE_CATALOG_FEDERATION);
          List<String> supportedAuthenticationTypes =
              realmConfig
                  .getConfig(FeatureConfiguration.SUPPORTED_EXTERNAL_CATALOG_AUTHENTICATION_TYPES)
                  .stream()
                  .map(s -> s.toUpperCase(Locale.ROOT))
                  .toList();
          if (requiresSecretReferenceExtraction(connectionConfigInfo)) {
            // For fields that contain references to secrets, we'll separately process the secrets
            // from the original request first, and then populate those fields with the extracted
            // secret references as part of the construction of the internal persistence entity.
            checkState(
                supportedAuthenticationTypes.contains(
                    connectionConfigInfo
                        .getAuthenticationParameters()
                        .getAuthenticationType()
                        .name()),
                "Authentication type %s is not supported.",
                connectionConfigInfo.getAuthenticationParameters().getAuthenticationType());
            processedSecretReferences = extractSecretReferences(externalCatalog, entity);
          } else {
            // Support no-auth catalog federation only when the feature is enabled.
            checkState(
                supportedAuthenticationTypes.contains(
                    AuthenticationParameters.AuthenticationTypeEnum.IMPLICIT.name()),
                "Implicit authentication based catalog federation is not supported.");
          }

          // Allocate service identity if needed for the authentication type.
          // The provider will determine if a service identity is required based on the connection
          // config.
          Optional<ServiceIdentityInfoDpo> serviceIdentityInfoDpoOptional =
              serviceIdentityProvider.allocateServiceIdentity(connectionConfigInfo);

          entity =
              new CatalogEntity.Builder(entity)
                  .setConnectionConfigInfoDpoWithSecrets(
                      connectionConfigInfo,
                      processedSecretReferences,
                      serviceIdentityInfoDpoOptional.orElse(null))
                  .build();
        }
      }

      CreateCatalogResult catalogResult =
          metaStoreManager.createCatalog(getCurrentPolarisContext(), entity, List.of());
      if (catalogResult.alreadyExists()) {
        throw new AlreadyExistsException(
            "Cannot create Catalog %s. Catalog already exists or resolution failed",
            entity.getName());
      } else if (!catalogResult.isSuccess()) {
        throw new IllegalStateException(
            String.format(
                "Cannot create Catalog %s: %s with extraInfo %s",
                entity.getName(),
                catalogResult.getReturnStatus(),
                catalogResult.getExtraInformation()));
      }
      catalogCreated = true;
      return PolarisEntity.of(catalogResult.getCatalog());
    } finally {
      if (!catalogCreated) {
        deleteSecretReferences(
            processedSecretReferences.values(), "cleaning up after a failed catalog creation");
      }
    }
  }

  public void deleteCatalog(String name) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.DELETE_CATALOG;
    PolarisResolutionManifest resolutionManifest =
        authorizeBasicTopLevelEntityOperationOrThrow(op, name, PolarisEntityType.CATALOG);

    CatalogEntity entity = getCatalogByName(resolutionManifest, name);
    boolean cleanup = realmConfig.getConfig(FeatureConfiguration.CLEANUP_ON_CATALOG_DROP);
    DropEntityResult dropEntityResult =
        metaStoreManager.dropEntityIfExists(
            getCurrentPolarisContext(), null, entity, Map.of(), cleanup);

    DropEntityFailureMapper.throwIfFailed(
        dropEntityResult, () -> String.format("Catalog '%s'", entity.getName()), null);

    // The catalog entity is gone; release the inline connection secrets that were written to the
    // secrets manager when the catalog was created.
    deleteSecretReferences(
        connectionSecretReferences(entity.getConnectionConfigInfoDpo()),
        String.format("deleting catalog '%s'", entity.getName()));
  }

  /** Returns the secret references held by a federated catalog's connection configuration. */
  private static List<SecretReference> connectionSecretReferences(
      @Nullable ConnectionConfigInfoDpo connectionConfigInfoDpo) {
    if (connectionConfigInfoDpo == null
        || connectionConfigInfoDpo.getAuthenticationParameters() == null) {
      return List.of();
    }
    return connectionConfigInfoDpo.getAuthenticationParameters().getSecretReferences();
  }

  public @NonNull CatalogEntity getCatalog(String name) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.GET_CATALOG;
    PolarisResolutionManifest resolutionManifest =
        authorizeBasicTopLevelEntityOperationOrThrow(op, name, PolarisEntityType.CATALOG);

    return getCatalogByName(resolutionManifest, name);
  }

  // The checks below run after authorization, so an unauthorized caller learns nothing about the
  // realm's configuration.
  private void validateStorageConfig(StorageConfigInfo storageConfigInfo) {
    List<String> allowedStorageTypes =
        realmConfig.getConfig(FeatureConfiguration.SUPPORTED_CATALOG_STORAGE_TYPES);
    if (!allowedStorageTypes.contains(storageConfigInfo.getStorageType().name())) {
      LOGGER
          .atWarn()
          .addKeyValue(StructuredLogKeys.STORAGE_CONFIG, storageConfigInfo)
          .log("Disallowed storage type in catalog");
      throw new IllegalArgumentException(
          "Unsupported storage type: " + storageConfigInfo.getStorageType());
    }
  }

  private void validateExternalCatalog(Catalog catalog) {
    if (catalog.getType() == Catalog.TypeEnum.EXTERNAL) {
      if (catalog instanceof ExternalCatalog externalCatalog) {
        ConnectionConfigInfo connectionConfigInfo = externalCatalog.getConnectionConfigInfo();
        if (connectionConfigInfo != null) {
          validateConnectionConfigInfo(connectionConfigInfo);
          validateAuthenticationParameters(connectionConfigInfo.getAuthenticationParameters());
        }
      }
    }
  }

  private void validateCatalogProperties(Map<String, String> catalogProperties) {
    if (catalogProperties != null) {
      if (!realmConfig.getConfig(
              FeatureConfiguration.ALLOW_SETTING_SUB_CATALOG_RBAC_FOR_FEDERATED_CATALOGS)
          && catalogProperties.containsKey(
              FeatureConfiguration.ENABLE_SUB_CATALOG_RBAC_FOR_FEDERATED_CATALOGS
                  .catalogConfig())) {

        throw new IllegalArgumentException(
            String.format(
                "Explicitly setting %s is not allowed because %s is set to false.",
                FeatureConfiguration.ENABLE_SUB_CATALOG_RBAC_FOR_FEDERATED_CATALOGS.catalogConfig(),
                FeatureConfiguration.ALLOW_SETTING_SUB_CATALOG_RBAC_FOR_FEDERATED_CATALOGS.key()));
      }
    }
  }

  private void validateConnectionConfigInfo(ConnectionConfigInfo connectionConfigInfo) {

    String connectionType = connectionConfigInfo.getConnectionType().name();
    List<String> supportedConnectionTypes =
        realmConfig.getConfig(FeatureConfiguration.SUPPORTED_CATALOG_CONNECTION_TYPES).stream()
            .map(s -> s.toUpperCase(Locale.ROOT))
            .toList();
    if (!supportedConnectionTypes.contains(connectionType)) {
      throw new IllegalArgumentException("Unsupported connection type: " + connectionType);
    }
  }

  private void validateAuthenticationParameters(AuthenticationParameters authenticationParameters) {
    if (authenticationParameters == null) {
      throw new IllegalArgumentException(
          "authenticationParameters is required for an external catalog");
    }
    String authenticationType = authenticationParameters.getAuthenticationType().name();
    List<String> supportedAuthenticationTypes =
        realmConfig
            .getConfig(FeatureConfiguration.SUPPORTED_EXTERNAL_CATALOG_AUTHENTICATION_TYPES)
            .stream()
            .map(s -> s.toUpperCase(Locale.ROOT))
            .toList();
    if (!supportedAuthenticationTypes.contains(authenticationType)) {
      throw new IllegalArgumentException("Unsupported authentication type: " + authenticationType);
    }
  }

  /**
   * The mechanism checks that run after authorization, so an unauthorized caller learns nothing
   * about the realm's configuration: the realm allowlist for an explicit value, then availability
   * in this server. Returns the mechanism the catalog selects, or null for a storage config that is
   * not S3.
   */
  private @Nullable S3CredentialVendingMechanism validateS3CredentialVendingMechanism(
      @Nullable StorageConfigInfo storageConfigInfo) {
    if (!(storageConfigInfo instanceof AwsStorageConfigInfo s3Config)) {
      return null;
    }
    String requested = s3Config.getCredentialVendingMechanism();
    String explicit = AwsStorageConfigurationInfo.credentialVendingMechanismOf(requested);
    IcebergPropertiesValidation.validateS3CredentialVendingMechanismAllowed(realmConfig, explicit);
    return vendingMechanisms.require(
        explicit == null ? S3CredentialVendingMechanism.STS : explicit);
  }

  /**
   * Helper to validate business logic of what is allowed to be updated or throw a
   * BadRequestException.
   */
  private void validateUpdateCatalogDiffOrThrow(
      CatalogEntity currentEntity, CatalogEntity newEntity) {
    // TODO: Expand the set of validations if there are other fields for other cloud providers
    // that we can't successfully apply changes to.
    PolarisStorageConfigurationInfo currentStorageConfig =
        currentEntity.getStorageConfigurationInfo();
    PolarisStorageConfigurationInfo newStorageConfig = newEntity.getStorageConfigurationInfo();

    if (currentStorageConfig == null || newStorageConfig == null) {
      return;
    }

    if (!currentStorageConfig.getClass().equals(newStorageConfig.getClass())) {
      throw new BadRequestException(
          "Cannot modify storage type of storage config from %s to %s",
          currentStorageConfig, newStorageConfig);
    }

    boolean allowUnrestrictedRoleChanges =
        realmConfig.getConfig(FeatureConfiguration.ALLOW_UNRESTRICTED_STORAGE_CONFIG_ROLE_CHANGES);

    if (currentStorageConfig instanceof AwsStorageConfigurationInfo currentAwsConfig
        && newStorageConfig instanceof AwsStorageConfigurationInfo newAwsConfig) {

      if (!allowUnrestrictedRoleChanges) {
        if (!Objects.equals(currentAwsConfig.getAwsAccountId(), newAwsConfig.getAwsAccountId())) {
          throw new BadRequestException(
              "Cannot modify AWS account ID in storage config from %s to %s",
              currentStorageConfig, newStorageConfig);
        }

        if (!Objects.equals(currentAwsConfig.getExternalId(), newAwsConfig.getExternalId())) {
          throw new BadRequestException(
              "Cannot modify ExternalId in storage config from %s to %s",
              currentStorageConfig, newStorageConfig);
        }
      }
    } else if (currentStorageConfig instanceof AzureStorageConfigurationInfo currentAzureConfig
        && newStorageConfig instanceof AzureStorageConfigurationInfo newAzureConfig) {

      if (!allowUnrestrictedRoleChanges
          && !Objects.equals(currentAzureConfig.getTenantId(), newAzureConfig.getTenantId())) {
        throw new BadRequestException(
            "Cannot modify TenantId in storage config from %s to %s",
            currentStorageConfig, newStorageConfig);
      }
    }
  }

  public @NonNull CatalogEntity updateCatalog(String name, UpdateCatalogRequest updateRequest) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.UPDATE_CATALOG;
    PolarisResolutionManifest resolutionManifest =
        authorizeBasicTopLevelEntityOperationOrThrow(op, name, PolarisEntityType.CATALOG);
    if (updateRequest.getStorageConfigInfo() != null) {
      validateStorageConfig(updateRequest.getStorageConfigInfo());
    }
    validateCatalogProperties(updateRequest.getProperties());
    S3CredentialVendingMechanism mechanism =
        validateS3CredentialVendingMechanism(updateRequest.getStorageConfigInfo());

    CatalogEntity currentCatalogEntity = getCatalogByName(resolutionManifest, name);

    if (updateRequest.getCurrentEntityVersion() == null) {
      throw new BadRequestException("currentEntityVersion is required to update a catalog");
    }
    if (currentCatalogEntity.getEntityVersion() != updateRequest.getCurrentEntityVersion()) {
      throw new CommitConflictException(
          "Failed to update Catalog; currentEntityVersion '%s', expected '%s'",
          currentCatalogEntity.getEntityVersion(), updateRequest.getCurrentEntityVersion());
    }

    CatalogEntity.Builder updateBuilder = new CatalogEntity.Builder(currentCatalogEntity);
    String defaultBaseLocation = currentCatalogEntity.getBaseLocation();
    if (updateRequest.getProperties() != null) {
      Map<String, String> updateProperties =
          reservedProperties.removeReservedPropertiesFromUpdate(
              currentCatalogEntity.getPropertiesAsMap(), updateRequest.getProperties());
      updateBuilder.setProperties(updateProperties);
      // Treat absent or empty default-base-location as "no change intended": client libraries
      // often merge additionalProperties without echoing default-base-location.
      String requestedBaseLocation =
          updateRequest.getProperties().get(CatalogEntity.DEFAULT_BASE_LOCATION_KEY);
      boolean defaultBaseLocationChanged = !Strings.isNullOrEmpty(requestedBaseLocation);
      if (defaultBaseLocationChanged) {
        defaultBaseLocation = requestedBaseLocation;
      }
      // setProperties replaces all builder properties; restore defaultBaseLocation explicitly
      // so it is always set regardless of whether the client included it in the update.
      updateBuilder.setDefaultBaseLocation(defaultBaseLocation);
    }

    if (updateRequest.getStorageConfigInfo() != null) {
      updateBuilder.setStorageConfigurationInfo(realmConfig, updateRequest.getStorageConfigInfo());
    }
    CatalogEntity updatedEntity = updateBuilder.build();

    catalogConfigValidators.validate(updatedEntity.asCatalog(getServiceIdentityProvider()));
    validateUpdateCatalogDiffOrThrow(currentCatalogEntity, updatedEntity);

    if (mechanism != null) {
      PolarisStorageConfigurationInfo currentStorageConfig =
          currentCatalogEntity.getStorageConfigurationInfo();
      // Safe: CatalogEntity.Builder.processStorageConfigurationInfo always converts an
      // AwsStorageConfigInfo request to an AwsStorageConfigurationInfo, and the storage-type
      // freeze above has already refused a type change.
      mechanism.validate(
          currentStorageConfig instanceof AwsStorageConfigurationInfo currentAwsConfig
              ? currentAwsConfig
              : null,
          (AwsStorageConfigurationInfo) updatedEntity.getStorageConfigurationInfo());
    }

    if (catalogOverlapsWithExistingCatalog(updatedEntity)) {
      throw new ValidationException(
          "Cannot update Catalog %s. One or more of its new locations overlaps with an existing catalog",
          updatedEntity.getName());
    }

    CatalogEntity returnedEntity =
        Optional.ofNullable(
                CatalogEntity.of(
                    PolarisEntity.of(
                        metaStoreManager.updateEntityPropertiesIfNotChanged(
                            getCurrentPolarisContext(), null, updatedEntity))))
            .orElseThrow(() ->
                new CommitConflictException(
                    "Concurrent modification on Catalog '%s'; retry later", name));
    return returnedEntity;
  }

  /** List all catalogs after checking for permission. */
  public List<Catalog> listCatalogs() {
    authorizeBasicRootOperationOrThrow(PolarisAuthorizableOperation.LIST_CATALOGS);
    return listCatalogsUnsafe()
        .map(catalogEntity -> catalogEntity.asCatalog(getServiceIdentityProvider()))
        .toList();
  }

  /** List all catalogs without checking for permission. */
  private Stream<CatalogEntity> listCatalogsUnsafe() {
    return metaStoreManager
        .listFullEntitiesAll(
            getCurrentPolarisContext(),
            null,
            PolarisEntityType.CATALOG,
            PolarisEntitySubType.ANY_SUBTYPE)
        .stream()
        .map(CatalogEntity::of);
  }

  public PrincipalWithCredentials createPrincipal(PrincipalEntity entity) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.CREATE_PRINCIPAL;
    authorizeBasicRootOperationOrThrow(op);

    // the API should prevent this from happening
    if (FederatedEntities.isFederated(entity)) {
      throw new ValidationException("Cannot create a federated principal");
    }
    checkArgument(entity.getId() == -1, "Entity to be created must have no ID assigned");

    CreatePrincipalResult principalResult =
        metaStoreManager.createPrincipal(
            getCurrentPolarisContext(),
            new PrincipalEntity.Builder(entity)
                .setId(metaStoreManager.generateNewEntityId(getCurrentPolarisContext()).getId())
                .setCreateTimestamp(System.currentTimeMillis())
                .build());
    if (principalResult.alreadyExists()) {
      throw new AlreadyExistsException(
          "Cannot create Principal %s. Principal already exists or resolution failed",
          entity.getName());
    }
    return new PrincipalWithCredentials(
        principalResult.getPrincipal().asPrincipal(),
        new PrincipalWithCredentialsCredentials(
            principalResult.getPrincipalSecrets().getPrincipalClientId(),
            principalResult.getPrincipalSecrets().getMainSecret()));
  }

  public void deletePrincipal(String name) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.DELETE_PRINCIPAL;
    PolarisResolutionManifest resolutionManifest =
        authorizeBasicTopLevelEntityOperationOrThrow(op, name, PolarisEntityType.PRINCIPAL);

    PrincipalEntity entity = getPrincipalByName(resolutionManifest, name);
    DropEntityResult dropEntityResult =
        metaStoreManager.dropEntityIfExists(
            getCurrentPolarisContext(), null, entity, Map.of(), false);

    DropEntityFailureMapper.throwIfFailed(
        dropEntityResult,
        () -> String.format("Principal '%s'", entity.getName()),
        "Root principal cannot be dropped");
  }

  public @NonNull PrincipalEntity getPrincipal(String name) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.GET_PRINCIPAL;
    PolarisResolutionManifest resolutionManifest =
        authorizeBasicTopLevelEntityOperationOrThrow(op, name, PolarisEntityType.PRINCIPAL);

    return getPrincipalByName(resolutionManifest, name);
  }

  public @NonNull PrincipalEntity updatePrincipal(
      String name, UpdatePrincipalRequest updateRequest) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.UPDATE_PRINCIPAL;
    PolarisResolutionManifest resolutionManifest =
        authorizeBasicTopLevelEntityOperationOrThrow(op, name, PolarisEntityType.PRINCIPAL);

    PrincipalEntity currentPrincipalEntity = getPrincipalByName(resolutionManifest, name);

    if (FederatedEntities.isFederated(currentPrincipalEntity)) {
      throw new ValidationException(
          "Cannot update a federated principal: %s", currentPrincipalEntity.getName());
    }
    if (currentPrincipalEntity.getEntityVersion() != updateRequest.getCurrentEntityVersion()) {
      throw new CommitConflictException(
          "Failed to update Principal; currentEntityVersion '%s', expected '%s'",
          currentPrincipalEntity.getEntityVersion(), updateRequest.getCurrentEntityVersion());
    }

    PrincipalEntity.Builder updateBuilder = new PrincipalEntity.Builder(currentPrincipalEntity);
    if (updateRequest.getProperties() != null) {
      Map<String, String> updateProperties =
          reservedProperties.removeReservedPropertiesFromUpdate(
              currentPrincipalEntity.getPropertiesAsMap(), updateRequest.getProperties());
      updateBuilder.setProperties(updateProperties);
    }
    PrincipalEntity updatedEntity = updateBuilder.build();
    PrincipalEntity returnedEntity =
        Optional.ofNullable(
                PrincipalEntity.of(
                    PolarisEntity.of(
                        metaStoreManager.updateEntityPropertiesIfNotChanged(
                            getCurrentPolarisContext(), null, updatedEntity))))
            .orElseThrow(() ->
                new CommitConflictException(
                    "Concurrent modification on Principal '%s'; retry later", name));
    return returnedEntity;
  }

  private @NonNull PrincipalWithCredentials resetCredentialsHelper(
      PolarisResolutionManifest resolutionManifest,
      String principalName,
      String customClientId,
      String customClientSecret) {
    PrincipalEntity currentPrincipalEntity = getPrincipalByName(resolutionManifest, principalName);

    if (FederatedEntities.isFederated(currentPrincipalEntity)) {
      throw new ValidationException(
          "Cannot reset credentials for a federated principal: %s", principalName);
    }
    if (customClientId != null) {
      PolarisPrincipalSecrets collidingSecrets =
          metaStoreManager
              .loadPrincipalSecrets(getCurrentPolarisContext(), customClientId)
              .getPrincipalSecrets();
      if (collidingSecrets != null
          && collidingSecrets.getPrincipalId() != currentPrincipalEntity.getId()) {
        throw new AlreadyExistsException("Client ID already in use: %s", customClientId);
      }
    }
    PolarisPrincipalSecrets currentSecrets =
        metaStoreManager
            .loadPrincipalSecrets(getCurrentPolarisContext(), currentPrincipalEntity.getClientId())
            .getPrincipalSecrets();
    // delete the existing creds if present
    if (currentSecrets != null) {
      metaStoreManager.deletePrincipalSecrets(
          getCurrentPolarisContext(),
          currentPrincipalEntity.getClientId(),
          currentPrincipalEntity.getId());
    }
    PrincipalEntity newPrincipalEntity = currentPrincipalEntity;
    // update the clientId tied to the principal entity
    if (customClientId != null) {
      PrincipalEntity.Builder updateBuilder = new PrincipalEntity.Builder(newPrincipalEntity);
      updateBuilder.setClientId(customClientId);
      PrincipalEntity updatedNewPrincipalEntity = updateBuilder.build();
      newPrincipalEntity =
          Optional.ofNullable(
                  PrincipalEntity.of(
                      PolarisEntity.of(
                          metaStoreManager.updateEntityPropertiesIfNotChanged(
                              getCurrentPolarisContext(), null, updatedNewPrincipalEntity))))
              .orElseThrow(() ->
                  new CommitConflictException(
                      "Concurrent modification on Principal '%s'; retry later", principalName));
    }

    String resolvedClientId =
        (customClientId != null) ? customClientId : currentPrincipalEntity.getClientId();

    // generate new secrets
    PolarisPrincipalSecrets newSecrets =
        metaStoreManager
            .resetPrincipalSecrets(
                getCurrentPolarisContext(),
                currentPrincipalEntity.getId(),
                resolvedClientId,
                customClientSecret)
            .getPrincipalSecrets();

    if (newSecrets == null) {
      throw new IllegalStateException(
          String.format("Failed to %s secrets for principal '%s'", "reset", principalName));
    }

    return new PrincipalWithCredentials(
        newPrincipalEntity.asPrincipal(),
        new PrincipalWithCredentialsCredentials(
            newSecrets.getPrincipalClientId(), newSecrets.getMainSecret()));
  }

  private @NonNull PrincipalWithCredentials rotateCredentialsHelper(
      PolarisResolutionManifest resolutionManifest, String principalName) {
    PrincipalEntity currentPrincipalEntity = getPrincipalByName(resolutionManifest, principalName);

    if (FederatedEntities.isFederated(currentPrincipalEntity)) {
      throw new ValidationException(
          "Cannot rotate credentials for a federated principal: %s", principalName);
    }
    PolarisPrincipalSecrets currentSecrets =
        metaStoreManager
            .loadPrincipalSecrets(getCurrentPolarisContext(), currentPrincipalEntity.getClientId())
            .getPrincipalSecrets();
    if (currentSecrets == null) {
      throw new IllegalArgumentException(
          String.format("Failed to load current secrets for principal '%s'", principalName));
    }
    if (isSelfEntity(currentPrincipalEntity)) {
      checkCallerCredentialsVersion(currentSecrets, principalName);
    }
    PrincipalSecretsResult rotateResult =
        metaStoreManager.rotatePrincipalSecrets(
            getCurrentPolarisContext(),
            currentPrincipalEntity.getClientId(),
            currentPrincipalEntity.getId(),
            currentSecrets.getMainSecretHash());
    if (rotateResult.getReturnStatus()
        == BaseResult.ReturnStatus.TARGET_ENTITY_CONCURRENTLY_MODIFIED) {
      throw new CommitConflictException(
          "Failed to rotate secrets for principal '%s' due to concurrent modification",
          principalName);
    }
    PolarisPrincipalSecrets newSecrets = rotateResult.getPrincipalSecrets();
    if (newSecrets == null) {
      throw new IllegalStateException(
          String.format("Failed to rotate secrets for principal '%s'", principalName));
    }
    Optional<PrincipalEntity> updatedPrincipalEntity =
        metaStoreManager.findPrincipalById(
            getCurrentPolarisContext(), currentPrincipalEntity.getId());
    if (updatedPrincipalEntity.isEmpty()) {
      throw new IllegalStateException(
          String.format(
              "Failed to reload principal '%s' by id: %s",
              principalName, currentPrincipalEntity.getId()));
    }
    return new PrincipalWithCredentials(
        updatedPrincipalEntity.get().asPrincipal(),
        new PrincipalWithCredentialsCredentials(
            newSecrets.getPrincipalClientId(), newSecrets.getMainSecret()));
  }

  /**
   * Rejects a principal rotating its own credentials with a credential that is not bound to its
   * current secrets. Rotation issues a new client secret, so, as with token exchange, only a
   * credential issued with the principal's current secrets may obtain one.
   *
   * <p>This rejects tokens obtained before the principal's credentials were reset, and credentials
   * that carry no credentials version: tokens issued before credentials versions were tracked, and
   * credentials not issued by Polaris, such as tokens from an external identity provider with the
   * internal credential mode, or from a custom token broker. External principals never reach this
   * check, since they are not self entities.
   */
  private void checkCallerCredentialsVersion(
      PolarisPrincipalSecrets currentSecrets, String principalName) {
    boolean current =
        polarisPrincipal
            .getAttributes()
            .getOptional(PolarisPrincipalAttributes.CREDENTIALS_VERSION_ATTRIBUTE_KEY)
            .map(currentSecrets::matchesCredentialsVersion)
            .orElse(false);
    if (!current) {
      throw new ForbiddenException(
          "Principal '%s' cannot rotate its own credentials: the credential is not bound to the"
              + " principal's current secrets. Use a token obtained with the principal's current"
              + " client credentials, or ask an administrator to reset them.",
          principalName);
    }
  }

  /**
   * Rotates the credentials of a principal: generates a new main client secret and keeps the
   * previous main secret as the secondary secret, so that clients can switch over to the new
   * secret. The client ID does not change.
   *
   * <p>If the principal is marked as requiring a credential rotation (see {@link
   * PolarisEntityConstants#PRINCIPAL_CREDENTIAL_ROTATION_REQUIRED_STATE}), the previous secret is
   * dropped instead of being kept as the secondary secret, and the marker is cleared.
   *
   * <p>A principal may rotate its own credentials without any privilege, provided that it is
   * authenticated with a credential issued with its current secrets and with full principal-role
   * scope ({@code PRINCIPAL_ROLE:ALL}). A token with a narrowed {@code PRINCIPAL_ROLE:...} scope
   * does not take that shortcut and is authorized as {@link
   * PolarisAuthorizableOperation#ROTATE_CREDENTIALS}. Rotating the credentials of another principal
   * is authorized the same way; with the default authorizer, it requires the {@link
   * PolarisPrivilege#PRINCIPAL_ROTATE_CREDENTIALS} privilege on the target principal.
   *
   * @see #resetCredentials(String, ResetPrincipalRequest)
   */
  public @NonNull PrincipalWithCredentials rotateCredentials(String principalName) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.ROTATE_CREDENTIALS;
    PolarisResolutionManifest resolutionManifest =
        authorizeBasicTopLevelEntityOperationOrThrow(
            op, principalName, PolarisEntityType.PRINCIPAL);

    return rotateCredentialsHelper(resolutionManifest, principalName);
  }

  /**
   * Resets the credentials of a principal: deletes all of its client secrets, and replaces them
   * with new ones, either generated or provided in the request. The request may also provide a new
   * client ID. Unlike {@link #rotateCredentials(String)}, the previous secrets are not kept: they
   * stop being valid, unless the request provides one of them as the new secret.
   *
   * <p>Requires {@link FeatureConfiguration#ENABLE_CREDENTIAL_RESET} to be enabled. The operation
   * is authorized as {@link PolarisAuthorizableOperation#RESET_CREDENTIALS}, including for a
   * principal resetting its own credentials; the default authorizer only allows the root principal
   * to perform it.
   */
  public @NonNull PrincipalWithCredentials resetCredentials(
      String principalName, ResetPrincipalRequest resetPrincipalRequest) {
    FeatureConfiguration.enforceFeatureEnabledOrThrow(
        realmConfig, FeatureConfiguration.ENABLE_CREDENTIAL_RESET);
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.RESET_CREDENTIALS;
    PolarisResolutionManifest resolutionManifest =
        authorizeBasicTopLevelEntityOperationOrThrow(
            op, principalName, PolarisEntityType.PRINCIPAL);

    var customClientId = resetPrincipalRequest.getClientId();
    var customClientSecret = resetPrincipalRequest.getClientSecret();
    return resetCredentialsHelper(
        resolutionManifest, principalName, customClientId, customClientSecret);
  }

  public List<Principal> listPrincipals() {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.LIST_PRINCIPALS;
    authorizeBasicRootOperationOrThrow(op);

    return metaStoreManager
        .listFullEntitiesAll(
            getCurrentPolarisContext(),
            null,
            PolarisEntityType.PRINCIPAL,
            PolarisEntitySubType.NULL_SUBTYPE)
        .stream()
        .map(PrincipalEntity::of)
        .map(PrincipalEntity::asPrincipal)
        .toList();
  }

  public PolarisEntity createPrincipalRole(PolarisEntity entity) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.CREATE_PRINCIPAL_ROLE;
    authorizeBasicRootOperationOrThrow(op);

    checkArgument(entity.getId() == -1, "Entity to be created must have no ID assigned");

    PolarisEntity returnedEntity =
        PolarisEntity.of(
            metaStoreManager.createEntityIfNotExists(
                getCurrentPolarisContext(),
                null,
                new PolarisEntity.Builder(entity)
                    .setId(metaStoreManager.generateNewEntityId(getCurrentPolarisContext()).getId())
                    .setCreateTimestamp(System.currentTimeMillis())
                    .build()));
    if (returnedEntity == null) {
      throw new AlreadyExistsException(
          "Cannot create PrincipalRole %s. PrincipalRole already exists or resolution failed",
          entity.getName());
    }
    return returnedEntity;
  }

  public void deletePrincipalRole(String name) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.DELETE_PRINCIPAL_ROLE;
    PolarisResolutionManifest resolutionManifest =
        authorizeBasicTopLevelEntityOperationOrThrow(op, name, PolarisEntityType.PRINCIPAL_ROLE);

    PrincipalRoleEntity entity = getPrincipalRoleByName(resolutionManifest, name);
    DropEntityResult dropEntityResult =
        metaStoreManager.dropEntityIfExists(
            getCurrentPolarisContext(), null, entity, Map.of(), false);

    DropEntityFailureMapper.throwIfFailed(
        dropEntityResult,
        () -> String.format("Principal role '%s'", entity.getName()),
        "Polaris service admin principal role cannot be dropped");
  }

  public @NonNull PrincipalRoleEntity getPrincipalRole(String name) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.GET_PRINCIPAL_ROLE;
    PolarisResolutionManifest resolutionManifest =
        authorizeBasicTopLevelEntityOperationOrThrow(op, name, PolarisEntityType.PRINCIPAL_ROLE);

    return getPrincipalRoleByName(resolutionManifest, name);
  }

  public @NonNull PrincipalRoleEntity updatePrincipalRole(
      String name, UpdatePrincipalRoleRequest updateRequest) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.UPDATE_PRINCIPAL_ROLE;
    PolarisResolutionManifest resolutionManifest =
        authorizeBasicTopLevelEntityOperationOrThrow(op, name, PolarisEntityType.PRINCIPAL_ROLE);

    PrincipalRoleEntity currentPrincipalRoleEntity =
        getPrincipalRoleByName(resolutionManifest, name);

    if (currentPrincipalRoleEntity.getEntityVersion() != updateRequest.getCurrentEntityVersion()) {
      throw new CommitConflictException(
          "Failed to update PrincipalRole; currentEntityVersion '%s', expected '%s'",
          currentPrincipalRoleEntity.getEntityVersion(), updateRequest.getCurrentEntityVersion());
    }

    PrincipalRoleEntity.Builder updateBuilder =
        new PrincipalRoleEntity.Builder(currentPrincipalRoleEntity);
    if (updateRequest.getProperties() != null) {
      Map<String, String> updateProperties =
          reservedProperties.removeReservedPropertiesFromUpdate(
              currentPrincipalRoleEntity.getPropertiesAsMap(), updateRequest.getProperties());
      updateBuilder.setProperties(updateProperties);
    }
    PrincipalRoleEntity updatedEntity = updateBuilder.build();
    PrincipalRoleEntity returnedEntity =
        Optional.ofNullable(
                PrincipalRoleEntity.of(
                    PolarisEntity.of(
                        metaStoreManager.updateEntityPropertiesIfNotChanged(
                            getCurrentPolarisContext(), null, updatedEntity))))
            .orElseThrow(() ->
                new CommitConflictException(
                    "Concurrent modification on PrincipalRole '%s'; retry later", name));
    return returnedEntity;
  }

  public List<PrincipalRole> listPrincipalRoles() {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.LIST_PRINCIPAL_ROLES;
    authorizeBasicRootOperationOrThrow(op);

    return metaStoreManager
        .listFullEntitiesAll(
            getCurrentPolarisContext(),
            null,
            PolarisEntityType.PRINCIPAL_ROLE,
            PolarisEntitySubType.NULL_SUBTYPE)
        .stream()
        .map(PrincipalRoleEntity::of)
        .map(PrincipalRoleEntity::asPrincipalRole)
        .toList();
  }

  public PolarisEntity createCatalogRole(String catalogName, PolarisEntity entity) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.CREATE_CATALOG_ROLE;
    PolarisResolutionManifest resolutionManifest =
        authorizeBasicTopLevelEntityOperationOrThrow(op, catalogName, PolarisEntityType.CATALOG);

    checkArgument(entity.getId() == -1, "Entity to be created must have no ID assigned");

    CatalogEntity catalogEntity = getCatalogByName(resolutionManifest, catalogName);

    PolarisEntity returnedEntity =
        PolarisEntity.of(
            metaStoreManager.createEntityIfNotExists(
                getCurrentPolarisContext(),
                PolarisEntity.toCoreList(List.of(catalogEntity)),
                new PolarisEntity.Builder(entity)
                    .setId(metaStoreManager.generateNewEntityId(getCurrentPolarisContext()).getId())
                    .setCatalogId(catalogEntity.getId())
                    .setParentId(catalogEntity.getId())
                    .setCreateTimestamp(System.currentTimeMillis())
                    .build()));
    if (returnedEntity == null) {
      throw new AlreadyExistsException(
          "Cannot create CatalogRole %s in %s. CatalogRole already exists or resolution failed",
          entity.getName(), catalogName);
    }
    return returnedEntity;
  }

  public void deleteCatalogRole(String catalogName, String name) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.DELETE_CATALOG_ROLE;
    PolarisResolutionManifest resolutionManifest =
        authorizeBasicCatalogRoleOperationOrThrow(op, catalogName, name);

    PolarisResolvedPathWrapper resolvedCatalogRoleEntity =
        resolutionManifest.getResolvedPath(ResolvedPathKey.ofCatalogRole(name));
    if (resolvedCatalogRoleEntity == null) {
      throw new NotFoundException("CatalogRole %s not found in catalog %s", name, catalogName);
    }
    DropEntityResult dropEntityResult =
        metaStoreManager.dropEntityIfExists(
            getCurrentPolarisContext(),
            PolarisEntity.toCoreList(resolvedCatalogRoleEntity.getRawParentPath()),
            resolvedCatalogRoleEntity.getRawLeafEntity(),
            Map.of(),
            false);

    DropEntityFailureMapper.throwIfFailed(
        dropEntityResult,
        () -> String.format("Catalog role '%s' in catalog '%s'", name, catalogName),
        "Catalog admin role cannot be dropped");
  }

  public @NonNull CatalogRoleEntity getCatalogRole(String catalogName, String name) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.GET_CATALOG_ROLE;
    PolarisResolutionManifest resolutionManifest =
        authorizeBasicCatalogRoleOperationOrThrow(op, catalogName, name);

    return getCatalogRoleByName(resolutionManifest, name);
  }

  public @NonNull CatalogRoleEntity updateCatalogRole(
      String catalogName, String name, UpdateCatalogRoleRequest updateRequest) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.UPDATE_CATALOG_ROLE;
    PolarisResolutionManifest resolutionManifest =
        authorizeBasicCatalogRoleOperationOrThrow(op, catalogName, name);

    CatalogEntity catalogEntity = getCatalogByName(resolutionManifest, catalogName);
    CatalogRoleEntity currentCatalogRoleEntity = getCatalogRoleByName(resolutionManifest, name);

    if (currentCatalogRoleEntity.getEntityVersion() != updateRequest.getCurrentEntityVersion()) {
      throw new CommitConflictException(
          "Failed to update CatalogRole; currentEntityVersion '%s', expected '%s'",
          currentCatalogRoleEntity.getEntityVersion(), updateRequest.getCurrentEntityVersion());
    }

    CatalogRoleEntity.Builder updateBuilder =
        new CatalogRoleEntity.Builder(currentCatalogRoleEntity);
    if (updateRequest.getProperties() != null) {
      Map<String, String> updateProperties =
          reservedProperties.removeReservedPropertiesFromUpdate(
              currentCatalogRoleEntity.getPropertiesAsMap(), updateRequest.getProperties());
      updateBuilder.setProperties(updateProperties);
    }
    CatalogRoleEntity updatedEntity = updateBuilder.build();
    CatalogRoleEntity returnedEntity =
        Optional.ofNullable(
                CatalogRoleEntity.of(
                    PolarisEntity.of(
                        metaStoreManager.updateEntityPropertiesIfNotChanged(
                            getCurrentPolarisContext(),
                            PolarisEntity.toCoreList(List.of(catalogEntity)),
                            updatedEntity))))
            .orElseThrow(() ->
                new CommitConflictException(
                    "Concurrent modification on CatalogRole '%s'; retry later", name));
    return returnedEntity;
  }

  public List<CatalogRole> listCatalogRoles(String catalogName) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.LIST_CATALOG_ROLES;
    PolarisResolutionManifest resolutionManifest =
        authorizeBasicTopLevelEntityOperationOrThrow(op, catalogName, PolarisEntityType.CATALOG);

    CatalogEntity catalogEntity = getCatalogByName(resolutionManifest, catalogName);
    List<PolarisEntityCore> catalogPath = PolarisEntity.toCoreList(List.of(catalogEntity));
    return metaStoreManager
        .listFullEntitiesAll(
            getCurrentPolarisContext(),
            catalogPath,
            PolarisEntityType.CATALOG_ROLE,
            PolarisEntitySubType.NULL_SUBTYPE)
        .stream()
        .map(CatalogRoleEntity::of)
        .map(CatalogRoleEntity::asCatalogRole)
        .toList();
  }

  public PrivilegeResult assignPrincipalRole(String principalName, String principalRoleName) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.ASSIGN_PRINCIPAL_ROLE;
    PolarisResolutionManifest resolutionManifest =
        authorizeGrantOnPrincipalRoleToPrincipalOperationOrThrow(
            op, principalRoleName, principalName);

    PrincipalEntity principalEntity = getPrincipalByName(resolutionManifest, principalName);
    if (FederatedEntities.isFederated(principalEntity)) {
      throw new ValidationException("Cannot assign a role to a federated principal");
    }
    PrincipalRoleEntity principalRoleEntity =
        getPrincipalRoleByName(resolutionManifest, principalRoleName);
    if (FederatedEntities.isFederated(principalRoleEntity)) {
      throw new ValidationException("Cannot assign a federated role to a principal");
    }
    return metaStoreManager.grantUsageOnRoleToGrantee(
        getCurrentPolarisContext(), null, principalRoleEntity, principalEntity);
  }

  public PrivilegeResult revokePrincipalRole(String principalName, String principalRoleName) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.REVOKE_PRINCIPAL_ROLE;
    PolarisResolutionManifest resolutionManifest =
        authorizeGrantOnPrincipalRoleToPrincipalOperationOrThrow(
            op, principalRoleName, principalName);

    PrincipalEntity principalEntity = getPrincipalByName(resolutionManifest, principalName);
    if (FederatedEntities.isFederated(principalEntity)) {
      throw new ValidationException("Cannot revoke a role from a federated principal");
    }
    PrincipalRoleEntity principalRoleEntity =
        getPrincipalRoleByName(resolutionManifest, principalRoleName);
    if (FederatedEntities.isFederated(principalRoleEntity)) {
      throw new ValidationException("Cannot revoke a federated role from a principal");
    }
    return metaStoreManager.revokeUsageOnRoleFromGrantee(
        getCurrentPolarisContext(), null, principalRoleEntity, principalEntity);
  }

  public List<PolarisEntity> listPrincipalRolesAssigned(String principalName) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.LIST_PRINCIPAL_ROLES_ASSIGNED;

    PolarisResolutionManifest resolutionManifest =
        authorizeBasicTopLevelEntityOperationOrThrow(
            op, principalName, PolarisEntityType.PRINCIPAL);

    PrincipalEntity principalEntity = getPrincipalByName(resolutionManifest, principalName);
    LoadGrantsResult grantList =
        metaStoreManager.loadGrantsToGrantee(getCurrentPolarisContext(), principalEntity);
    return buildEntitiesFromGrantResults(grantList, false, PolarisEntityType.PRINCIPAL_ROLE, null);
  }

  public PrivilegeResult assignCatalogRoleToPrincipalRole(
      String principalRoleName, String catalogName, String catalogRoleName) {
    PolarisAuthorizableOperation op =
        PolarisAuthorizableOperation.ASSIGN_CATALOG_ROLE_TO_PRINCIPAL_ROLE;
    PolarisResolutionManifest resolutionManifest =
        authorizeGrantOnCatalogRoleToPrincipalRoleOperationOrThrow(
            op, catalogName, catalogRoleName, principalRoleName);

    PrincipalRoleEntity principalRoleEntity =
        getPrincipalRoleByName(resolutionManifest, principalRoleName);
    CatalogEntity catalogEntity = getCatalogByName(resolutionManifest, catalogName);
    CatalogRoleEntity catalogRoleEntity = getCatalogRoleByName(resolutionManifest, catalogRoleName);

    return metaStoreManager.grantUsageOnRoleToGrantee(
        getCurrentPolarisContext(), catalogEntity, catalogRoleEntity, principalRoleEntity);
  }

  public PrivilegeResult revokeCatalogRoleFromPrincipalRole(
      String principalRoleName, String catalogName, String catalogRoleName) {
    PolarisAuthorizableOperation op =
        PolarisAuthorizableOperation.REVOKE_CATALOG_ROLE_FROM_PRINCIPAL_ROLE;
    PolarisResolutionManifest resolutionManifest =
        authorizeGrantOnCatalogRoleToPrincipalRoleOperationOrThrow(
            op, catalogName, catalogRoleName, principalRoleName);

    PrincipalRoleEntity principalRoleEntity =
        getPrincipalRoleByName(resolutionManifest, principalRoleName);
    CatalogEntity catalogEntity = getCatalogByName(resolutionManifest, catalogName);
    CatalogRoleEntity catalogRoleEntity = getCatalogRoleByName(resolutionManifest, catalogRoleName);
    return metaStoreManager.revokeUsageOnRoleFromGrantee(
        getCurrentPolarisContext(), catalogEntity, catalogRoleEntity, principalRoleEntity);
  }

  public List<PolarisEntity> listAssigneePrincipalsForPrincipalRole(String principalRoleName) {
    PolarisAuthorizableOperation op =
        PolarisAuthorizableOperation.LIST_ASSIGNEE_PRINCIPALS_FOR_PRINCIPAL_ROLE;

    PolarisResolutionManifest resolutionManifest =
        authorizeBasicTopLevelEntityOperationOrThrow(
            op, principalRoleName, PolarisEntityType.PRINCIPAL_ROLE);

    PrincipalRoleEntity principalRoleEntity =
        getPrincipalRoleByName(resolutionManifest, principalRoleName);
    LoadGrantsResult grantList =
        metaStoreManager.loadGrantsOnSecurable(getCurrentPolarisContext(), principalRoleEntity);
    return buildEntitiesFromGrantResults(grantList, true, PolarisEntityType.PRINCIPAL, null);
  }

  /**
   * Build the list of entities matching the set of grant records returned by a grant lookup
   * request.
   *
   * @param grantList result of a load grants on a securable or to a grantee
   * @param grantees if true, return the list of grantee entities, else the list of securable
   *     entities
   * @param grantFilter filter on the grant records, use null for all
   * @return list of grantees or securables matching the filter
   */
  private List<PolarisEntity> buildEntitiesFromGrantResults(
      @NonNull LoadGrantsResult grantList,
      boolean grantees,
      PolarisEntityType entityType,
      @Nullable Function<PolarisGrantRecord, Boolean> grantFilter) {
    Map<Long, PolarisBaseEntity> granteeMap = grantList.getEntitiesAsMap();
    List<PolarisEntity> toReturn = new ArrayList<>(grantList.getGrantRecords().size());
    for (PolarisGrantRecord grantRecord : grantList.getGrantRecords()) {
      if (grantFilter == null || grantFilter.apply(grantRecord)) {
        long catalogId =
            grantees ? grantRecord.getGranteeCatalogId() : grantRecord.getSecurableCatalogId();
        long entityId = grantees ? grantRecord.getGranteeId() : grantRecord.getSecurableId();
        // get the entity associated with the grantee
        PolarisBaseEntity entity =
            this.getOrLoadEntity(granteeMap, catalogId, entityId, entityType);
        if (entity != null) {
          toReturn.add(PolarisEntity.of(entity));
        }
      }
    }
    return toReturn;
  }

  public List<PolarisEntity> listCatalogRolesForPrincipalRole(
      String principalRoleName, String catalogName) {
    PolarisAuthorizableOperation op =
        PolarisAuthorizableOperation.LIST_CATALOG_ROLES_FOR_PRINCIPAL_ROLE;
    PolarisResolutionManifest resolutionManifest =
        authorizeBasicTopLevelEntityOperationOrThrow(
            op, principalRoleName, PolarisEntityType.PRINCIPAL_ROLE, catalogName);

    CatalogEntity catalogEntity = getCatalogByName(resolutionManifest, catalogName);
    PrincipalRoleEntity principalRoleEntity =
        getPrincipalRoleByName(resolutionManifest, principalRoleName);
    LoadGrantsResult grantList =
        metaStoreManager.loadGrantsToGrantee(getCurrentPolarisContext(), principalRoleEntity);
    return buildEntitiesFromGrantResults(
        grantList,
        false,
        PolarisEntityType.CATALOG_ROLE,
        grantRec -> grantRec.getSecurableCatalogId() == catalogEntity.getId());
  }

  /** Adds a grant on the root container of this realm to {@code principalRoleName}. */
  public PrivilegeResult grantPrivilegeOnRootContainerToPrincipalRole(
      String principalRoleName, PolarisPrivilege privilege) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.ADD_ROOT_GRANT_TO_PRINCIPAL_ROLE;
    PolarisResolutionManifest resolutionManifest =
        authorizeGrantOnRootContainerToPrincipalRoleOperationOrThrow(op, principalRoleName);

    PolarisEntity rootContainerEntity =
        resolutionManifest.getResolvedRootContainerEntityAsPath().getRawLeafEntity();
    PrincipalRoleEntity principalRoleEntity =
        getPrincipalRoleByName(resolutionManifest, principalRoleName);

    return metaStoreManager.grantPrivilegeOnSecurableToRole(
        getCurrentPolarisContext(), principalRoleEntity, null, rootContainerEntity, privilege);
  }

  /** Revokes a grant on the root container of this realm from {@code principalRoleName}. */
  public PrivilegeResult revokePrivilegeOnRootContainerFromPrincipalRole(
      String principalRoleName, PolarisPrivilege privilege) {
    PolarisAuthorizableOperation op =
        PolarisAuthorizableOperation.REVOKE_ROOT_GRANT_FROM_PRINCIPAL_ROLE;
    PolarisResolutionManifest resolutionManifest =
        authorizeGrantOnRootContainerToPrincipalRoleOperationOrThrow(op, principalRoleName);

    PolarisEntity rootContainerEntity =
        resolutionManifest.getResolvedRootContainerEntityAsPath().getRawLeafEntity();
    PrincipalRoleEntity principalRoleEntity =
        getPrincipalRoleByName(resolutionManifest, principalRoleName);

    return metaStoreManager.revokePrivilegeOnSecurableFromRole(
        getCurrentPolarisContext(), principalRoleEntity, null, rootContainerEntity, privilege);
  }

  /**
   * Adds a catalog-level grant on {@code catalogName} to {@code catalogRoleName} which resides
   * within the same catalog on which it is being granted the privilege.
   */
  public PrivilegeResult grantPrivilegeOnCatalogToRole(
      String catalogName, String catalogRoleName, PolarisPrivilege privilege) {
    PolarisAuthorizableOperation op =
        PolarisAuthorizableOperation.ADD_CATALOG_GRANT_TO_CATALOG_ROLE;

    PolarisResolutionManifest resolutionManifest =
        authorizeGrantOnCatalogOperationOrThrow(op, catalogName, catalogRoleName);

    CatalogEntity catalogEntity = getCatalogByName(resolutionManifest, catalogName);
    CatalogRoleEntity catalogRoleEntity = getCatalogRoleByName(resolutionManifest, catalogRoleName);

    return metaStoreManager.grantPrivilegeOnSecurableToRole(
        getCurrentPolarisContext(),
        catalogRoleEntity,
        PolarisEntity.toCoreList(List.of(catalogEntity)),
        catalogEntity,
        privilege);
  }

  /** Removes a catalog-level grant on {@code catalogName} from {@code catalogRoleName}. */
  public PrivilegeResult revokePrivilegeOnCatalogFromRole(
      String catalogName, String catalogRoleName, PolarisPrivilege privilege) {
    PolarisAuthorizableOperation op =
        PolarisAuthorizableOperation.REVOKE_CATALOG_GRANT_FROM_CATALOG_ROLE;
    PolarisResolutionManifest resolutionManifest =
        authorizeGrantOnCatalogOperationOrThrow(op, catalogName, catalogRoleName);

    CatalogEntity catalogEntity = getCatalogByName(resolutionManifest, catalogName);
    CatalogRoleEntity catalogRoleEntity = getCatalogRoleByName(resolutionManifest, catalogRoleName);

    return metaStoreManager.revokePrivilegeOnSecurableFromRole(
        getCurrentPolarisContext(),
        catalogRoleEntity,
        PolarisEntity.toCoreList(List.of(catalogEntity)),
        catalogEntity,
        privilege);
  }

  /** Adds a namespace-level grant on {@code namespace} to {@code catalogRoleName}. */
  public PrivilegeResult grantPrivilegeOnNamespaceToRole(
      String catalogName, String catalogRoleName, Namespace namespace, PolarisPrivilege privilege) {
    PolarisAuthorizableOperation op =
        PolarisAuthorizableOperation.ADD_NAMESPACE_GRANT_TO_CATALOG_ROLE;
    PolarisResolutionManifest resolutionManifest =
        authorizeGrantOnNamespaceOperationOrThrow(op, catalogName, namespace, catalogRoleName);

    CatalogEntity catalogEntity = getCatalogByName(resolutionManifest, catalogName);
    CatalogRoleEntity catalogRoleEntity = getCatalogRoleByName(resolutionManifest, catalogRoleName);

    PolarisResolvedPathWrapper resolvedPathWrapper =
        resolutionManifest.getResolvedPath(ResolvedPathKey.ofNamespace(namespace));
    if (resolvedPathWrapper == null
        || !resolvedPathWrapper.isFullyResolvedNamespace(catalogName, namespace)) {
      boolean rbacForFederatedCatalogsEnabled =
          realmConfig.getConfig(
              FeatureConfiguration.ENABLE_SUB_CATALOG_RBAC_FOR_FEDERATED_CATALOGS, catalogEntity);
      if (resolutionManifest.getIsPassthroughFacade() && rbacForFederatedCatalogsEnabled) {
        resolvedPathWrapper =
            createSyntheticNamespaceEntities(
                resolutionManifest, catalogEntity, namespace, resolvedPathWrapper);
        if (resolvedPathWrapper == null
            || !resolvedPathWrapper.isFullyResolvedNamespace(catalogName, namespace)) {
          // TODO: update the exception thrown as we refine the possible retry scenarios
          throw new RuntimeException(
              String.format(
                  "Failed to create synthetic namespace entities for namespace %s in catalog %s",
                  namespace, catalogName));
        }
      } else {
        throw new NotFoundException("Namespace %s not found", namespace);
      }
    }
    List<PolarisEntity> catalogPath = resolvedPathWrapper.getRawParentPath();
    PolarisEntity namespaceEntity = resolvedPathWrapper.getRawLeafEntity();

    return metaStoreManager.grantPrivilegeOnSecurableToRole(
        getCurrentPolarisContext(),
        catalogRoleEntity,
        PolarisEntity.toCoreList(catalogPath),
        namespaceEntity,
        privilege);
  }

  /** Removes a namespace-level grant on {@code namespace} from {@code catalogRoleName}. */
  public PrivilegeResult revokePrivilegeOnNamespaceFromRole(
      String catalogName, String catalogRoleName, Namespace namespace, PolarisPrivilege privilege) {
    PolarisAuthorizableOperation op =
        PolarisAuthorizableOperation.REVOKE_NAMESPACE_GRANT_FROM_CATALOG_ROLE;
    PolarisResolutionManifest resolutionManifest =
        authorizeGrantOnNamespaceOperationOrThrow(op, catalogName, namespace, catalogRoleName);

    CatalogRoleEntity catalogRoleEntity = getCatalogRoleByName(resolutionManifest, catalogRoleName);

    PolarisResolvedPathWrapper resolvedPathWrapper =
        resolutionManifest.getResolvedPath(ResolvedPathKey.ofNamespace(namespace));
    if (resolvedPathWrapper == null
        || !resolvedPathWrapper.isFullyResolvedNamespace(catalogName, namespace)) {
      throw new NotFoundException("Namespace %s not found", namespace);
    }
    List<PolarisEntity> catalogPath = resolvedPathWrapper.getRawParentPath();
    PolarisEntity namespaceEntity = resolvedPathWrapper.getRawLeafEntity();

    return metaStoreManager.revokePrivilegeOnSecurableFromRole(
        getCurrentPolarisContext(),
        catalogRoleEntity,
        PolarisEntity.toCoreList(catalogPath),
        namespaceEntity,
        privilege);
  }

  /**
   * Creates and persists the missing synthetic namespace entities for external catalogs.
   *
   * @param catalogEntity the external passthrough facade catalog entity.
   * @param namespace the expected fully resolved namespace to be created.
   * @param existingPath the partially resolved path currently stored in the metastore.
   * @return the fully resolved path wrapper.
   */
  private PolarisResolvedPathWrapper createSyntheticNamespaceEntities(
      PolarisResolutionManifest resolutionManifest,
      CatalogEntity catalogEntity,
      Namespace namespace,
      PolarisResolvedPathWrapper existingPath) {

    if (existingPath == null) {
      throw new IllegalStateException(
          String.format("Catalog entity %s does not exist.", catalogEntity.getName()));
    }

    List<PolarisEntity> completePath = new ArrayList<>(existingPath.getRawFullPath());
    PolarisEntity currentParent = existingPath.getRawLeafEntity();

    String[] allNamespaceLevels = namespace.levels();
    int numMatchingLevels = 0;
    // Find parts of the complete path that match the namespace levels.
    // We skip index 0 because it is the CatalogEntity.
    for (PolarisEntity entity : completePath.subList(1, completePath.size())) {
      if (!entity.getName().equals(allNamespaceLevels[numMatchingLevels])) {
        break;
      }
      numMatchingLevels++;
    }

    for (int i = numMatchingLevels; i < allNamespaceLevels.length; i++) {
      String[] namespacePart = Arrays.copyOfRange(allNamespaceLevels, 0, i + 1);
      String leafNamespace = namespacePart[namespacePart.length - 1];
      Namespace currentNamespace = Namespace.of(namespacePart);

      // TODO: Instead of creating synthetic entitties, rely on external catalog mediated backfill.
      PolarisEntity syntheticNamespace =
          new NamespaceEntity.Builder(currentNamespace)
              .setId(metaStoreManager.generateNewEntityId(getCurrentPolarisContext()).getId())
              .setCatalogId(catalogEntity.getId())
              .setParentId(currentParent.getId())
              .setCreateTimestamp(System.currentTimeMillis())
              .build();

      EntityResult result =
          metaStoreManager.createEntityIfNotExists(
              getCurrentPolarisContext(),
              PolarisEntity.toCoreList(completePath),
              syntheticNamespace);

      if (result.isSuccess()) {
        syntheticNamespace = PolarisEntity.of(result.getEntity());
      } else if (result.getReturnStatus() == BaseResult.ReturnStatus.ENTITY_ALREADY_EXISTS) {
        PolarisResolvedPathWrapper partialPath =
            resolutionManifest.getPassthroughResolvedPath(ResolvedPathKey.ofNamespace(namespace));
        PolarisEntity partialLeafEntity =
            partialPath != null ? partialPath.getRawLeafEntity() : null;
        if (partialLeafEntity == null
            || !(partialLeafEntity.getName().equals(leafNamespace)
                && partialLeafEntity.getType() == PolarisEntityType.NAMESPACE)) {
          throw new RuntimeException(
              String.format(
                  "Failed to create or find namespace entity '%s' in federated catalog '%s'",
                  leafNamespace, catalogEntity.getName()));
        }
        syntheticNamespace = partialLeafEntity;
      } else {
        throw new RuntimeException(
            String.format(
                "Failed to create or find namespace entity '%s' in federated catalog '%s'",
                leafNamespace, catalogEntity.getName()));
      }
      completePath.add(syntheticNamespace);
      currentParent = syntheticNamespace;
    }
    PolarisResolvedPathWrapper resolvedPathWrapper =
        resolutionManifest.getPassthroughResolvedPath(ResolvedPathKey.ofNamespace(namespace));
    return resolvedPathWrapper;
  }

  public PrivilegeResult grantPrivilegeOnTableToRole(
      String catalogName,
      String catalogRoleName,
      TableIdentifier identifier,
      PolarisPrivilege privilege) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.ADD_TABLE_GRANT_TO_CATALOG_ROLE;

    PolarisResolutionManifest resolutionManifest =
        authorizeGrantOnTableLikeOperationOrThrow(
            op,
            catalogName,
            List.of(PolarisEntitySubType.GENERIC_TABLE, PolarisEntitySubType.ICEBERG_TABLE),
            identifier,
            catalogRoleName);

    return grantPrivilegeOnTableLikeToRole(
        resolutionManifest,
        catalogName,
        catalogRoleName,
        identifier,
        List.of(PolarisEntitySubType.GENERIC_TABLE, PolarisEntitySubType.ICEBERG_TABLE),
        privilege);
  }

  public PrivilegeResult revokePrivilegeOnTableFromRole(
      String catalogName,
      String catalogRoleName,
      TableIdentifier identifier,
      PolarisPrivilege privilege) {
    PolarisAuthorizableOperation op =
        PolarisAuthorizableOperation.REVOKE_TABLE_GRANT_FROM_CATALOG_ROLE;

    PolarisResolutionManifest resolutionManifest =
        authorizeGrantOnTableLikeOperationOrThrow(
            op,
            catalogName,
            List.of(PolarisEntitySubType.GENERIC_TABLE, PolarisEntitySubType.ICEBERG_TABLE),
            identifier,
            catalogRoleName);

    return revokePrivilegeOnTableLikeFromRole(
        resolutionManifest,
        catalogName,
        catalogRoleName,
        identifier,
        List.of(PolarisEntitySubType.GENERIC_TABLE, PolarisEntitySubType.ICEBERG_TABLE),
        privilege);
  }

  public PrivilegeResult grantPrivilegeOnViewToRole(
      String catalogName,
      String catalogRoleName,
      TableIdentifier identifier,
      PolarisPrivilege privilege) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.ADD_VIEW_GRANT_TO_CATALOG_ROLE;

    PolarisResolutionManifest resolutionManifest =
        authorizeGrantOnTableLikeOperationOrThrow(
            op,
            catalogName,
            List.of(PolarisEntitySubType.ICEBERG_VIEW),
            identifier,
            catalogRoleName);

    return grantPrivilegeOnTableLikeToRole(
        resolutionManifest,
        catalogName,
        catalogRoleName,
        identifier,
        List.of(PolarisEntitySubType.ICEBERG_VIEW),
        privilege);
  }

  public PrivilegeResult revokePrivilegeOnViewFromRole(
      String catalogName,
      String catalogRoleName,
      TableIdentifier identifier,
      PolarisPrivilege privilege) {
    PolarisAuthorizableOperation op =
        PolarisAuthorizableOperation.REVOKE_VIEW_GRANT_FROM_CATALOG_ROLE;

    PolarisResolutionManifest resolutionManifest =
        authorizeGrantOnTableLikeOperationOrThrow(
            op,
            catalogName,
            List.of(PolarisEntitySubType.ICEBERG_VIEW),
            identifier,
            catalogRoleName);

    return revokePrivilegeOnTableLikeFromRole(
        resolutionManifest,
        catalogName,
        catalogRoleName,
        identifier,
        List.of(PolarisEntitySubType.ICEBERG_VIEW),
        privilege);
  }

  public PrivilegeResult grantPrivilegeOnPolicyToRole(
      String catalogName,
      String catalogRoleName,
      PolicyIdentifier identifier,
      PolarisPrivilege privilege) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.ADD_POLICY_GRANT_TO_CATALOG_ROLE;

    PolarisResolutionManifest resolutionManifest =
        authorizeGrantOnPolicyOperationOrThrow(op, catalogName, identifier, catalogRoleName);

    return grantPrivilegeOnPolicyEntityToRole(
        resolutionManifest, catalogName, catalogRoleName, identifier, privilege);
  }

  public PrivilegeResult revokePrivilegeOnPolicyFromRole(
      String catalogName,
      String catalogRoleName,
      PolicyIdentifier identifier,
      PolarisPrivilege privilege) {
    PolarisAuthorizableOperation op =
        PolarisAuthorizableOperation.REVOKE_POLICY_GRANT_FROM_CATALOG_ROLE;

    PolarisResolutionManifest resolutionManifest =
        authorizeGrantOnPolicyOperationOrThrow(op, catalogName, identifier, catalogRoleName);

    return revokePrivilegeOnPolicyEntityFromRole(
        resolutionManifest, catalogName, catalogRoleName, identifier, privilege);
  }

  public PrivilegeResult grantPrivilegeOnSemanticModelToRole(
      String catalogName,
      String catalogRoleName,
      TableIdentifier identifier,
      PolarisPrivilege privilege) {
    PolarisResolutionManifest manifest =
        authorizeGrantOnSemanticModelOperationOrThrow(
            PolarisAuthorizableOperation.ADD_SEMANTIC_MODEL_GRANT_TO_CATALOG_ROLE,
            catalogName,
            identifier,
            catalogRoleName);
    PolarisResolvedPathWrapper model =
        manifest.getResolvedPath(
            ResolvedPathKey.ofSemanticModel(identifier.namespace(), identifier.name()));
    return metaStoreManager.grantPrivilegeOnSecurableToRole(
        getCurrentPolarisContext(),
        getCatalogRoleByName(manifest, catalogRoleName),
        PolarisEntity.toCoreList(model.getRawParentPath()),
        model.getRawLeafEntity(),
        privilege);
  }

  public PrivilegeResult revokePrivilegeOnSemanticModelFromRole(
      String catalogName,
      String catalogRoleName,
      TableIdentifier identifier,
      PolarisPrivilege privilege) {
    PolarisResolutionManifest manifest =
        authorizeGrantOnSemanticModelOperationOrThrow(
            PolarisAuthorizableOperation.REVOKE_SEMANTIC_MODEL_GRANT_FROM_CATALOG_ROLE,
            catalogName,
            identifier,
            catalogRoleName);
    PolarisResolvedPathWrapper model =
        manifest.getResolvedPath(
            ResolvedPathKey.ofSemanticModel(identifier.namespace(), identifier.name()));
    return metaStoreManager.revokePrivilegeOnSecurableFromRole(
        getCurrentPolarisContext(),
        getCatalogRoleByName(manifest, catalogRoleName),
        PolarisEntity.toCoreList(model.getRawParentPath()),
        model.getRawLeafEntity(),
        privilege);
  }

  public List<PolarisEntity> listAssigneePrincipalRolesForCatalogRole(
      String catalogName, String catalogRoleName) {
    PolarisAuthorizableOperation op =
        PolarisAuthorizableOperation.LIST_ASSIGNEE_PRINCIPAL_ROLES_FOR_CATALOG_ROLE;
    PolarisResolutionManifest resolutionManifest =
        authorizeBasicCatalogRoleOperationOrThrow(op, catalogName, catalogRoleName);

    CatalogRoleEntity catalogRoleEntity = getCatalogRoleByName(resolutionManifest, catalogRoleName);
    LoadGrantsResult grantList =
        metaStoreManager.loadGrantsOnSecurable(getCurrentPolarisContext(), catalogRoleEntity);
    return buildEntitiesFromGrantResults(grantList, true, PolarisEntityType.PRINCIPAL_ROLE, null);
  }

  /**
   * Lists all grants on Catalog-level resources (Catalog/Namespace/Table/View) granted to the
   * specified catalogRole.
   */
  public List<GrantResource> listGrantsForCatalogRole(String catalogName, String catalogRoleName) {
    PolarisAuthorizableOperation op = PolarisAuthorizableOperation.LIST_GRANTS_FOR_CATALOG_ROLE;
    PolarisResolutionManifest resolutionManifest =
        authorizeBasicCatalogRoleOperationOrThrow(op, catalogName, catalogRoleName);

    CatalogRoleEntity catalogRoleEntity = getCatalogRoleByName(resolutionManifest, catalogRoleName);
    LoadGrantsResult grantList =
        metaStoreManager.loadGrantsToGrantee(getCurrentPolarisContext(), catalogRoleEntity);
    List<CatalogGrant> catalogGrants = new ArrayList<>();
    List<NamespaceGrant> namespaceGrants = new ArrayList<>();
    List<TableGrant> tableGrants = new ArrayList<>();
    List<ViewGrant> viewGrants = new ArrayList<>();
    List<PolicyGrant> policyGrants = new ArrayList<>();
    List<SemanticModelGrant> semanticModelGrants = new ArrayList<>();
    Map<Long, PolarisBaseEntity> entityMap = grantList.getEntitiesAsMap();
    for (PolarisGrantRecord record : grantList.getGrantRecords()) {
      PolarisPrivilege privilege = PolarisPrivilege.fromCode(record.getPrivilegeCode());
      PolarisBaseEntity baseEntity = this.getOrLoadEntityForGrant(entityMap, record);
      if (baseEntity != null) {
        switch (baseEntity.getType()) {
          case CATALOG:
            {
              CatalogGrant grant =
                  new CatalogGrant(
                      CatalogPrivilege.valueOf(privilege.toString()),
                      GrantResource.TypeEnum.CATALOG);
              catalogGrants.add(grant);
              break;
            }
          case NAMESPACE:
            {
              NamespaceGrant grant =
                  new NamespaceGrant(
                      List.of(NamespaceEntity.of(baseEntity).asNamespace().levels()),
                      NamespacePrivilege.valueOf(privilege.toString()),
                      GrantResource.TypeEnum.NAMESPACE);
              namespaceGrants.add(grant);
              break;
            }
          case TABLE_LIKE:
            {
              if (baseEntity.getSubType() == PolarisEntitySubType.ICEBERG_TABLE
                  || baseEntity.getSubType() == PolarisEntitySubType.GENERIC_TABLE) {
                TableIdentifier identifier =
                    baseEntity.getSubType() == PolarisEntitySubType.GENERIC_TABLE
                        ? GenericTableEntity.of(baseEntity).getTableIdentifier()
                        : IcebergTableLikeEntity.of(baseEntity).getTableIdentifier();
                TableGrant grant =
                    new TableGrant(
                        List.of(identifier.namespace().levels()),
                        identifier.name(),
                        TablePrivilege.valueOf(privilege.toString()),
                        GrantResource.TypeEnum.TABLE);
                tableGrants.add(grant);
              } else if (baseEntity.getSubType() == PolarisEntitySubType.ICEBERG_VIEW) {
                TableIdentifier identifier =
                    IcebergTableLikeEntity.of(baseEntity).getTableIdentifier();
                ViewGrant grant =
                    new ViewGrant(
                        List.of(identifier.namespace().levels()),
                        identifier.name(),
                        ViewPrivilege.valueOf(privilege.toString()),
                        GrantResource.TypeEnum.VIEW);
                viewGrants.add(grant);
              } else {
                throw new IllegalStateException(
                    "Unrecognized entity subtype " + baseEntity.getSubType());
              }
              break;
            }
          case POLICY:
            {
              PolicyEntity policyEntity = PolicyEntity.of(baseEntity);
              PolicyGrant grant =
                  new PolicyGrant(
                      Arrays.asList(policyEntity.getParentNamespace().levels()),
                      policyEntity.getName(),
                      PolicyPrivilege.valueOf(privilege.toString()),
                      GrantResource.TypeEnum.POLICY);
              policyGrants.add(grant);
              break;
            }
          case SEMANTIC_MODEL:
            {
              SemanticModelEntity model = SemanticModelEntity.of(baseEntity);
              semanticModelGrants.add(
                  new SemanticModelGrant(
                      Arrays.asList(model.getParentNamespace().levels()),
                      model.getName(),
                      SemanticModelPrivilege.valueOf(privilege.toString()),
                      GrantResource.TypeEnum.SEMANTIC_MODEL));
              break;
            }
          default:
            throw new IllegalArgumentException(
                String.format(
                    "Unexpected entity type '%s' listing grants for catalogRole '%s' in catalog '%s'",
                    baseEntity.getType(), catalogRoleName, catalogName));
        }
      }
    }
    // Assemble these at the end so that they're grouped by type.
    List<GrantResource> allGrants = new ArrayList<>();
    allGrants.addAll(catalogGrants);
    allGrants.addAll(namespaceGrants);
    allGrants.addAll(tableGrants);
    allGrants.addAll(viewGrants);
    allGrants.addAll(policyGrants);
    allGrants.addAll(semanticModelGrants);
    return allGrants;
  }

  /**
   * Get the specified entity from the input map or load it from backend if the input map is null.
   * Normally the input map is not expected to be null, except for backward compatibility issue.
   *
   * @param entitiesMap map of entities
   * @param catalogId the id of the catalog of the entity we are looking for
   * @param id id of the entity we are looking for
   * @param entityType
   * @return null if the entity does not exist
   */
  private @Nullable PolarisBaseEntity getOrLoadEntity(
      @Nullable Map<Long, PolarisBaseEntity> entitiesMap,
      long catalogId,
      long id,
      PolarisEntityType entityType) {
    return (entitiesMap == null)
        ? metaStoreManager
            .loadEntity(getCurrentPolarisContext(), catalogId, id, entityType)
            .getEntity()
        : entitiesMap.get(id);
  }

  private @Nullable PolarisBaseEntity getOrLoadEntityForGrant(
      @Nullable Map<Long, PolarisBaseEntity> entitiesMap, PolarisGrantRecord record) {
    if (entitiesMap != null) {
      return entitiesMap.get(record.getSecurableId());
    }

    for (PolarisEntityType type : PolarisEntityType.values()) {
      EntityResult entityResult =
          metaStoreManager.loadEntity(
              getCurrentPolarisContext(),
              record.getSecurableCatalogId(),
              record.getSecurableId(),
              type);
      if (entityResult.isSuccess()) {
        return entityResult.getEntity();
      }
    }

    return null;
  }

  /** Adds a table-level or view-level grant on {@code identifier} to {@code catalogRoleName}. */
  private PrivilegeResult grantPrivilegeOnTableLikeToRole(
      PolarisResolutionManifest resolutionManifest,
      String catalogName,
      String catalogRoleName,
      TableIdentifier identifier,
      List<PolarisEntitySubType> subTypes,
      PolarisPrivilege privilege) {
    CatalogEntity catalogEntity = getCatalogByName(resolutionManifest, catalogName);
    CatalogRoleEntity catalogRoleEntity = getCatalogRoleByName(resolutionManifest, catalogRoleName);

    PolarisResolvedPathWrapper resolvedPathWrapper =
        resolutionManifest.getResolvedPath(
            ResolvedPathKey.ofTableLike(identifier), PolarisEntitySubType.ANY_SUBTYPE);
    if (resolvedPathWrapper == null
        || !subTypes.contains(resolvedPathWrapper.getRawLeafEntity().getSubType())) {
      boolean rbacForFederatedCatalogsEnabled =
          realmConfig.getConfig(
              FeatureConfiguration.ENABLE_SUB_CATALOG_RBAC_FOR_FEDERATED_CATALOGS, catalogEntity);
      if (resolutionManifest.getIsPassthroughFacade() && rbacForFederatedCatalogsEnabled) {
        resolvedPathWrapper =
            createSyntheticTableLikeEntities(
                resolutionManifest, catalogEntity, identifier, subTypes, resolvedPathWrapper);
        if (resolvedPathWrapper == null
            || !subTypes.contains(resolvedPathWrapper.getRawLeafEntity().getSubType())) {
          // TODO: update the exception thrown as we refine the possible retry scenarios
          throw new RuntimeException(
              String.format(
                  "Failed to create synthetic table-like entity for table %s in catalog %s",
                  identifier.name(), catalogEntity.getName()));
        }
      } else {
        throw notFoundExceptionForTableLikeEntity(identifier, subTypes);
      }
    }
    List<PolarisEntity> catalogPath = resolvedPathWrapper.getRawParentPath();
    PolarisEntity tableLikeEntity = resolvedPathWrapper.getRawLeafEntity();

    return metaStoreManager.grantPrivilegeOnSecurableToRole(
        getCurrentPolarisContext(),
        catalogRoleEntity,
        PolarisEntity.toCoreList(catalogPath),
        tableLikeEntity,
        privilege);
  }

  /**
   * Creates and persists the missing synthetic table-like entity and its parent namespace entities
   * for external catalogs.
   *
   * @param catalogEntity the external passthrough facade catalog entity.
   * @param identifier the path of the table-like entity(including the namespace).
   * @param subTypes the expected subtypes of the table-like entity
   * @param existingPathWrapper the partially resolved path currently stored in the metastore.
   * @return the resolved path wrapper
   */
  private PolarisResolvedPathWrapper createSyntheticTableLikeEntities(
      PolarisResolutionManifest resolutionManifest,
      CatalogEntity catalogEntity,
      TableIdentifier identifier,
      List<PolarisEntitySubType> subTypes,
      PolarisResolvedPathWrapper existingPathWrapper) {

    Namespace namespace = identifier.namespace();
    PolarisResolvedPathWrapper resolvedNamespacePathWrapper =
        !namespace.isEmpty()
            ? createSyntheticNamespaceEntities(
                resolutionManifest, catalogEntity, namespace, existingPathWrapper)
            : existingPathWrapper;

    if (resolvedNamespacePathWrapper == null
        || (!namespace.isEmpty()
            && !resolvedNamespacePathWrapper.isFullyResolvedNamespace(
                catalogEntity.getName(), namespace))) {
      throw new RuntimeException(
          String.format(
              "Failed to create synthetic namespace entities for namespace %s in catalog %s",
              namespace.toString(), catalogEntity.getName()));
    }

    PolarisEntity parentNamespaceEntity = resolvedNamespacePathWrapper.getRawLeafEntity();

    // TODO: Once we support GENERIC_TABLE federation, select the intended type depending on the
    // callsite; if it is instantiated via an Iceberg RESTCatalog factory or a different factory
    // for GenericCatalogs.
    PolarisEntitySubType syntheticEntitySubType = selectEntitySubType(subTypes);

    // TODO: Instead of creating a synthetic table-like entity, rely on external catalog mediated
    // backfill and use the metadata location from the external catalog.
    PolarisEntity syntheticTableEntity =
        new IcebergTableLikeEntity.Builder(syntheticEntitySubType, identifier, "")
            .setParentId(parentNamespaceEntity.getId())
            .setId(metaStoreManager.generateNewEntityId(getCurrentPolarisContext()).getId())
            .setCatalogId(parentNamespaceEntity.getCatalogId())
            .setCreateTimestamp(System.currentTimeMillis())
            .build();
    // We will re-resolve later anyway, so
    metaStoreManager.createEntityIfNotExists(
        getCurrentPolarisContext(),
        PolarisEntity.toCoreList(resolvedNamespacePathWrapper.getRawFullPath()),
        syntheticTableEntity);

    PolarisResolvedPathWrapper completePathWrapper =
        resolutionManifest.getPassthroughResolvedPath(ResolvedPathKey.ofTableLike(identifier));
    PolarisEntity leafEntity =
        completePathWrapper != null ? completePathWrapper.getRawLeafEntity() : null;
    if (completePathWrapper == null
        || leafEntity == null
        || !(leafEntity.getType() == PolarisEntityType.TABLE_LIKE
            && subTypes.contains(leafEntity.getSubType())
            && Objects.equals(leafEntity.getName(), identifier.name()))) {
      throw new RuntimeException(
          String.format(
              "Failed to create or find table entity '%s' in federated catalog '%s'",
              identifier.name(), catalogEntity.getName()));
    }
    return completePathWrapper;
  }

  /**
   * Removes a table-level or view-level grant on {@code identifier} from {@code catalogRoleName}.
   */
  private PrivilegeResult revokePrivilegeOnTableLikeFromRole(
      PolarisResolutionManifest resolutionManifest,
      String catalogName,
      String catalogRoleName,
      TableIdentifier identifier,
      List<PolarisEntitySubType> subTypes,
      PolarisPrivilege privilege) {
    CatalogEntity catalogEntity = getCatalogByName(resolutionManifest, catalogName);
    CatalogRoleEntity catalogRoleEntity = getCatalogRoleByName(resolutionManifest, catalogRoleName);

    PolarisResolvedPathWrapper resolvedPathWrapper =
        resolutionManifest.getResolvedPath(
            ResolvedPathKey.ofTableLike(identifier), PolarisEntitySubType.ANY_SUBTYPE);
    if (resolvedPathWrapper == null
        || !subTypes.contains(resolvedPathWrapper.getRawLeafEntity().getSubType())) {
      throw notFoundExceptionForTableLikeEntity(identifier, subTypes);
    }
    PolarisEntity tableLikeEntity = resolvedPathWrapper.getRawLeafEntity();

    return metaStoreManager.revokePrivilegeOnSecurableFromRole(
        getCurrentPolarisContext(),
        catalogRoleEntity,
        PolarisEntity.toCoreList(List.of(catalogEntity)),
        tableLikeEntity,
        privilege);
  }

  private PrivilegeResult grantPrivilegeOnPolicyEntityToRole(
      PolarisResolutionManifest resolutionManifest,
      String catalogName,
      String catalogRoleName,
      PolicyIdentifier identifier,
      PolarisPrivilege privilege) {
    CatalogEntity catalogEntity = getCatalogByName(resolutionManifest, catalogName);
    CatalogRoleEntity catalogRoleEntity = getCatalogRoleByName(resolutionManifest, catalogRoleName);

    PolarisResolvedPathWrapper resolvedPathWrapper =
        resolutionManifest.getResolvedPath(
            ResolvedPathKey.ofPolicy(identifier.namespace(), identifier.name()));
    if (resolvedPathWrapper == null) {
      throw new NoSuchPolicyException(String.format("Policy not exists: %s", identifier));
    }

    PolarisEntity policyEntity = resolvedPathWrapper.getRawLeafEntity();

    return metaStoreManager.grantPrivilegeOnSecurableToRole(
        getCurrentPolarisContext(),
        catalogRoleEntity,
        PolarisEntity.toCoreList(List.of(catalogEntity)),
        policyEntity,
        privilege);
  }

  private PrivilegeResult revokePrivilegeOnPolicyEntityFromRole(
      PolarisResolutionManifest resolutionManifest,
      String catalogName,
      String catalogRoleName,
      PolicyIdentifier identifier,
      PolarisPrivilege privilege) {
    CatalogEntity catalogEntity = getCatalogByName(resolutionManifest, catalogName);
    CatalogRoleEntity catalogRoleEntity = getCatalogRoleByName(resolutionManifest, catalogRoleName);

    PolarisResolvedPathWrapper resolvedPathWrapper =
        resolutionManifest.getResolvedPath(
            ResolvedPathKey.ofPolicy(identifier.namespace(), identifier.name()));
    if (resolvedPathWrapper == null) {
      throw new NoSuchPolicyException(String.format("Policy not exists: %s", identifier));
    }

    PolarisEntity policyEntity = resolvedPathWrapper.getRawLeafEntity();

    return metaStoreManager.revokePrivilegeOnSecurableFromRole(
        getCurrentPolarisContext(),
        catalogRoleEntity,
        PolarisEntity.toCoreList(List.of(catalogEntity)),
        policyEntity,
        privilege);
  }

  /**
   * Selects the appropriate entity subtype for synthetic entities in external catalogs.
   *
   * @param subTypes list of candidate subtypes
   * @return the selected subtype for the synthetic entity
   * @throws IllegalStateException if no supported subtype is found
   */
  private static PolarisEntitySubType selectEntitySubType(List<PolarisEntitySubType> subTypes) {
    if (subTypes.contains(PolarisEntitySubType.ICEBERG_TABLE)) {
      return PolarisEntitySubType.ICEBERG_TABLE;
    } else if (subTypes.contains(PolarisEntitySubType.ICEBERG_VIEW)) {
      return PolarisEntitySubType.ICEBERG_VIEW;
    } else {
      throw new IllegalStateException(
          String.format(
              "No supported subtype found in %s. Only ICEBERG_TABLE and ICEBERG_VIEW are"
                  + " supported for synthetic entities in external catalogs.",
              subTypes));
    }
  }
}
