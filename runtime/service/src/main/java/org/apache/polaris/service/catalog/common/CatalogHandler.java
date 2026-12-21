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
package org.apache.polaris.service.catalog.common;

import static com.google.common.base.Preconditions.checkArgument;
import static org.apache.polaris.service.catalog.common.ExceptionUtils.alreadyExistsExceptionWithSameNameForTableLikeEntity;
import static org.apache.polaris.service.catalog.common.ExceptionUtils.entityNameForSubType;
import static org.apache.polaris.service.catalog.common.ExceptionUtils.noSuchNamespaceException;
import static org.apache.polaris.service.catalog.common.ExceptionUtils.notFoundExceptionForTableLikeEntity;

import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.BadRequestException;
import org.apache.polaris.core.auth.AuthorizationDecision;
import org.apache.polaris.core.auth.AuthorizationIntent;
import org.apache.polaris.core.auth.AuthorizationRequest;
import org.apache.polaris.core.auth.AuthorizationState;
import org.apache.polaris.core.auth.PolarisAuthorizableOperation;
import org.apache.polaris.core.auth.PolarisAuthorizer;
import org.apache.polaris.core.auth.PolarisPrincipal;
import org.apache.polaris.core.auth.RenameAuthorizationIntent;
import org.apache.polaris.core.auth.SingleTargetAuthorizationIntent;
import org.apache.polaris.core.catalog.PolarisCatalogHelpers;
import org.apache.polaris.core.config.FeatureConfiguration;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.context.CallContext;
import org.apache.polaris.core.context.RealmContext;
import org.apache.polaris.core.entity.CatalogEntity;
import org.apache.polaris.core.entity.PolarisEntity;
import org.apache.polaris.core.entity.PolarisEntitySubType;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.persistence.PolarisMetaStoreManager;
import org.apache.polaris.core.persistence.PolarisResolvedPathWrapper;
import org.apache.polaris.core.persistence.resolver.PolarisResolutionManifest;
import org.apache.polaris.core.persistence.resolver.ResolutionManifestFactory;
import org.apache.polaris.core.persistence.resolver.ResolvedPathKey;
import org.apache.polaris.core.persistence.resolver.ResolverPath;
import org.apache.polaris.core.persistence.resolver.ResolverStatus;
import org.apache.polaris.service.types.PolicyIdentifier;
import org.immutables.value.Value;
import org.jspecify.annotations.Nullable;

/**
 * An ABC for catalog wrappers which provides authorize methods that should be called before a
 * request is actually forwarded to a catalog. Child types must implement `initializeCatalog` which
 * will be called after a successful authorization.
 */
public abstract class CatalogHandler {

  public abstract String catalogName();

  public abstract PolarisPrincipal polarisPrincipal();

  public abstract CallContext callContext();

  @Value.Derived
  public RealmConfig realmConfig() {
    return callContext().getRealmConfig();
  }

  @Value.Derived
  public RealmContext realmContext() {
    return callContext().getRealmContext();
  }

  public abstract PolarisMetaStoreManager metaStoreManager();

  public abstract ResolutionManifestFactory resolutionManifestFactory();

  public abstract PolarisAuthorizer authorizer();

  protected PolarisResolutionManifest newResolutionManifest() {
    return resolutionManifestFactory().createResolutionManifest(polarisPrincipal(), catalogName());
  }

  // Initialized in the authorize methods.
  @SuppressWarnings("immutables:incompat")
  protected PolarisResolutionManifest resolutionManifest = null;

  protected boolean shouldDecodeToken() {
    CatalogEntity catalogEntity = resolutionManifest.getResolvedCatalogEntity();
    return catalogEntity == null
        ? realmConfig().getConfig(FeatureConfiguration.LIST_PAGINATION_ENABLED)
        : realmConfig().getConfig(FeatureConfiguration.LIST_PAGINATION_ENABLED, catalogEntity);
  }

  /** The configured page size ceiling; zero or less means unlimited. */
  protected int maxPageSize() {
    CatalogEntity catalogEntity = resolutionManifest.getResolvedCatalogEntity();
    return catalogEntity == null
        ? realmConfig().getConfig(FeatureConfiguration.LIST_PAGINATION_MAX_PAGE_SIZE)
        : realmConfig()
            .getConfig(FeatureConfiguration.LIST_PAGINATION_MAX_PAGE_SIZE, catalogEntity);
  }

  /**
   * A request that supplies neither {@code pageToken} nor {@code pageSize} asks for the complete
   * listing, which the Iceberg REST specification answers with every result and a null
   * next-page-token. When a configured maximum prevents that, fail rather than return a page that
   * looks complete and is not. An empty {@code pageToken} starts a paginated listing, so it is
   * capped like any other paginated request.
   */
  protected void rejectIncompleteListing(
      @Nullable String pageToken, @Nullable Integer pageSize, @Nullable String nextPageToken) {
    if (pageToken == null && pageSize == null && nextPageToken != null) {
      throw new BadRequestException(
          "Listing does not fit the maximum page size of %s; supply a pageToken to paginate",
          maxPageSize());
    }
  }

  /** Initialize the catalog once authorized. Called after all `authorize...` methods. */
  protected abstract void initializeCatalog();

  protected void authorizeBasicNamespaceOperationOrThrow(
      PolarisAuthorizableOperation op, Namespace namespace) {
    authorizeBasicNamespaceOperationOrThrow(op, namespace, null, null, null);
  }

  protected void authorizeBasicNamespaceOperationOrThrow(
      PolarisAuthorizableOperation op,
      Namespace namespace,
      List<Namespace> extraPassthroughNamespaces,
      List<TableIdentifier> extraPassthroughTableLikes,
      List<PolicyIdentifier> extraPassThroughPolicies) {
    authorizeBasicNamespaceOperation(
            op,
            namespace,
            extraPassthroughNamespaces,
            extraPassthroughTableLikes,
            extraPassThroughPolicies)
        .throwIfDenied();
    requireResolvedNamespace(namespace);
    initializeCatalog();
  }

  /**
   * Reports {@code namespace} as missing if it could not be resolved. Call this only once the
   * caller is authorized.
   */
  protected void requireResolvedNamespace(Namespace namespace) {
    if (resolutionManifest.getResolvedPath(ResolvedPathKey.ofNamespace(namespace), true) == null) {
      throw noSuchNamespaceException(namespace);
    }
  }

  /**
   * Resolves {@code namespace} and returns the authorization decision for {@code op} on it, without
   * throwing on denial, without checking that the namespace exists and without initializing the
   * catalog. If the namespace does not exist, the decision is made from its existing parents;
   * callers must then call {@link #requireResolvedNamespace(Namespace)} once the caller is
   * authorized.
   */
  protected AuthorizationDecision authorizeBasicNamespaceOperation(
      PolarisAuthorizableOperation op, Namespace namespace) {
    return authorizeBasicNamespaceOperation(op, namespace, null, null, null);
  }

  private AuthorizationDecision authorizeBasicNamespaceOperation(
      PolarisAuthorizableOperation op,
      Namespace namespace,
      List<Namespace> extraPassthroughNamespaces,
      List<TableIdentifier> extraPassthroughTableLikes,
      List<PolicyIdentifier> extraPassThroughPolicies) {
    resolutionManifest = newResolutionManifest();
    resolutionManifest.addPath(
        new ResolverPath(Arrays.asList(namespace.levels()), PolarisEntityType.NAMESPACE));

    if (extraPassthroughNamespaces != null) {
      for (Namespace ns : extraPassthroughNamespaces) {
        resolutionManifest.addPassthroughPath(
            new ResolverPath(
                Arrays.asList(ns.levels()), PolarisEntityType.NAMESPACE, true /* optional */));
      }
    }
    if (extraPassthroughTableLikes != null) {
      for (TableIdentifier id : extraPassthroughTableLikes) {
        resolutionManifest.addPassthroughPath(
            new ResolverPath(
                PolarisCatalogHelpers.tableIdentifierToList(id),
                PolarisEntityType.TABLE_LIKE,
                true /* optional */));
      }
    }

    if (extraPassThroughPolicies != null) {
      for (PolicyIdentifier id : extraPassThroughPolicies) {
        resolutionManifest.addPassthroughPath(
            new ResolverPath(
                PolarisCatalogHelpers.identifierToList(id.namespace(), id.name()),
                PolarisEntityType.POLICY,
                true /* optional */));
      }
    }

    AuthorizationRequest authorizationRequest =
        new AuthorizationRequest(
            polarisPrincipal(),
            List.of(
                new SingleTargetAuthorizationIntent(
                    op,
                    namespace.isEmpty()
                        ? PolarisSecurableMapper.catalog(catalogName())
                        : PolarisSecurableMapper.namespace(catalogName(), namespace))));
    AuthorizationState authorizationState = new AuthorizationState(resolutionManifest);
    authorizer().resolveAuthorizationInputs(authorizationState, authorizationRequest);
    return authorizer().authorize(authorizationState, authorizationRequest);
  }

  protected void authorizeCreateNamespaceUnderNamespaceOperationOrThrow(
      PolarisAuthorizableOperation op, Namespace namespace) {
    resolutionManifest = newResolutionManifest();

    Namespace parentNamespace = PolarisCatalogHelpers.getParentNamespace(namespace);
    resolutionManifest.addPath(
        new ResolverPath(Arrays.asList(parentNamespace.levels()), PolarisEntityType.NAMESPACE));

    // When creating an entity under a namespace, the authz target is the parentNamespace, but we
    // must also add the actual path that will be created as an "optional" passthrough resolution
    // path to indicate that the underlying catalog is "allowed" to check the creation path for
    // a conflicting entity.
    resolutionManifest.addPassthroughPath(
        new ResolverPath(
            Arrays.asList(namespace.levels()), PolarisEntityType.NAMESPACE, true /* optional */));
    AuthorizationRequest authorizationRequest =
        new AuthorizationRequest(
            polarisPrincipal(),
            List.of(
                new SingleTargetAuthorizationIntent(
                    op,
                    parentNamespace.isEmpty()
                        ? PolarisSecurableMapper.catalog(catalogName())
                        : PolarisSecurableMapper.namespace(catalogName(), parentNamespace))));
    AuthorizationState authorizationState = new AuthorizationState(resolutionManifest);
    authorizer().resolveAuthorizationInputs(authorizationState, authorizationRequest);
    authorizer().authorize(authorizationState, authorizationRequest).throwIfDenied();
    requireResolvedNamespace(parentNamespace);

    initializeCatalog();
  }

  protected void authorizeCreateTableLikeUnderNamespaceOperationOrThrow(
      PolarisAuthorizableOperation op, TableIdentifier identifier) {
    Namespace namespace = identifier.namespace();

    resolutionManifest = newResolutionManifest();
    resolutionManifest.addPath(
        new ResolverPath(Arrays.asList(namespace.levels()), PolarisEntityType.NAMESPACE));

    // When creating an entity under a namespace, the authz target is the namespace, but we must
    // also add the actual path that will be created as an "optional" passthrough resolution path to
    // indicate that the underlying catalog is "allowed" to check for a conflicting entity at the
    // creation path.
    resolutionManifest.addPassthroughPath(
        new ResolverPath(
            PolarisCatalogHelpers.tableIdentifierToList(identifier),
            PolarisEntityType.TABLE_LIKE,
            true /* optional */));
    AuthorizationRequest authorizationRequest =
        new AuthorizationRequest(
            polarisPrincipal(),
            List.of(
                new SingleTargetAuthorizationIntent(
                    op, PolarisSecurableMapper.namespace(catalogName(), namespace))));
    AuthorizationState authorizationState = new AuthorizationState(resolutionManifest);
    authorizer().resolveAuthorizationInputs(authorizationState, authorizationRequest);
    authorizeResolvedCreateTableLikeUnderNamespaceOperationOrThrow(
        authorizationState, authorizationRequest, identifier);
  }

  protected void authorizeResolvedCreateTableLikeUnderNamespaceOperationOrThrow(
      AuthorizationState authorizationState,
      AuthorizationRequest authorizationRequest,
      TableIdentifier identifier) {
    if (resolutionManifest == null) {
      throw new IllegalStateException(
          "Resolved authorization requires resolveAuthorizationInputs to run first");
    }

    authorizer().authorize(authorizationState, authorizationRequest).throwIfDenied();
    requireResolvedNamespace(identifier.namespace());

    initializeCatalog();
  }

  /**
   * Authorizes a register-table-with-overwrite operation. If the table already exists, {@code
   * overwriteOp} is authorized against the table entity. If the table does not exist, {@code
   * fallbackOp} is authorized against the parent namespace.
   */
  protected void authorizeRegisterTableOverwriteOrThrow(
      PolarisAuthorizableOperation overwriteOp,
      PolarisAuthorizableOperation fallbackOp,
      TableIdentifier identifier) {
    Namespace namespace = identifier.namespace();
    resolutionManifest = newResolutionManifest();
    resolutionManifest.addPath(
        new ResolverPath(Arrays.asList(namespace.levels()), PolarisEntityType.NAMESPACE));
    resolutionManifest.addPassthroughPath(
        new ResolverPath(
            PolarisCatalogHelpers.tableIdentifierToList(identifier),
            PolarisEntityType.TABLE_LIKE,
            true /* optional */));
    AuthorizationRequest overwriteRequest =
        new AuthorizationRequest(
            polarisPrincipal(),
            List.of(
                new SingleTargetAuthorizationIntent(
                    overwriteOp, PolarisSecurableMapper.tableLike(catalogName(), identifier))));
    AuthorizationRequest fallbackRequest =
        new AuthorizationRequest(
            polarisPrincipal(),
            List.of(
                new SingleTargetAuthorizationIntent(
                    fallbackOp, PolarisSecurableMapper.namespace(catalogName(), namespace))));
    // Resolve every intent that may be authorized from this shared AuthorizationState. A
    // request-selective authorizer may use the operation, not just the target securable, to decide
    // what inputs to resolve.
    AuthorizationRequest resolutionRequest =
        new AuthorizationRequest(
            polarisPrincipal(),
            List.of(overwriteRequest.intents().getFirst(), fallbackRequest.intents().getFirst()));
    AuthorizationState authorizationState = new AuthorizationState(resolutionManifest);
    authorizer().resolveAuthorizationInputs(authorizationState, resolutionRequest);
    authorizeResolvedRegisterTableOverwriteOrThrow(
        authorizationState, overwriteRequest, fallbackRequest, identifier);
  }

  protected void authorizeResolvedRegisterTableOverwriteOrThrow(
      AuthorizationState authorizationState,
      AuthorizationRequest overwriteRequest,
      AuthorizationRequest fallbackRequest,
      TableIdentifier identifier) {
    if (resolutionManifest == null) {
      throw new IllegalStateException(
          "Resolved authorization requires resolveAuthorizationInputs to run first");
    }

    Namespace namespace = identifier.namespace();

    boolean viewExists =
        resolutionManifest.getLeafSubType(ResolvedPathKey.ofTableLike(identifier))
            == PolarisEntitySubType.ICEBERG_VIEW;
    PolarisResolvedPathWrapper tableTarget =
        resolutionManifest.getResolvedPath(
            ResolvedPathKey.ofTableLike(identifier), PolarisEntitySubType.ICEBERG_TABLE, true);

    // Authorize before reporting a conflicting view or a missing namespace.
    if (tableTarget != null) {
      authorizer().authorize(authorizationState, overwriteRequest).throwIfDenied();
    } else if (!viewExists
        || !authorizer().authorize(authorizationState, overwriteRequest).isAllowed()) {
      // A conflicting view is also reported to a caller that has table-level
      // REGISTER_TABLE_OVERWRITE but not namespace-level REGISTER_TABLE.
      authorizer().authorize(authorizationState, fallbackRequest).throwIfDenied();
    }

    if (viewExists) {
      throw alreadyExistsExceptionWithSameNameForTableLikeEntity(
          identifier, PolarisEntitySubType.ICEBERG_VIEW);
    }
    requireResolvedNamespace(namespace);

    initializeCatalog();
  }

  /**
   * Ensures resolution manifest is initialized for a table identifier. This allows checking
   * catalog-level feature flags or other resolved entities before authorization. If already
   * initialized, this is a no-op.
   */
  protected void ensureResolutionManifestForTable(TableIdentifier identifier) {
    if (resolutionManifest == null) {
      resolutionManifest = newResolutionManifest();

      // The underlying Catalog is also allowed to fetch "fresh" versions of the target entity.
      resolutionManifest.addPassthroughPath(
          new ResolverPath(
              PolarisCatalogHelpers.tableIdentifierToList(identifier),
              PolarisEntityType.TABLE_LIKE,
              true /* optional */));
    }
  }

  protected void resolveBasicTableLikeTargetOrThrow(
      AuthorizationState authorizationState,
      PolarisAuthorizableOperation op,
      TableIdentifier identifier) {
    ensureResolutionManifestForTable(identifier);

    AuthorizationRequest authorizationRequest =
        new AuthorizationRequest(
            polarisPrincipal(),
            List.of(
                new SingleTargetAuthorizationIntent(
                    op, PolarisSecurableMapper.tableLike(catalogName(), identifier))));
    authorizer().resolveAuthorizationInputs(authorizationState, authorizationRequest);
  }

  protected void authorizeResolvedBasicTableLikeOperationOrThrow(
      AuthorizationState authorizationState,
      PolarisAuthorizableOperation op,
      PolarisEntitySubType subType,
      TableIdentifier identifier) {
    authorizeTableLikeOperationOrThrow(authorizationState, op, subType, identifier);
    requireResolvedTableLike(identifier, subType);

    initializeCatalog();
  }

  protected void resolveAndAuthorizeBasicTableLikeOperationOrThrow(
      PolarisAuthorizableOperation op, PolarisEntitySubType subType, TableIdentifier identifier) {
    ensureResolutionManifestForTable(identifier);
    AuthorizationState authorizationState = new AuthorizationState(resolutionManifest);
    resolveBasicTableLikeTargetOrThrow(authorizationState, op, identifier);
    authorizeResolvedBasicTableLikeOperationOrThrow(authorizationState, op, subType, identifier);
  }

  protected void authorizeBasicTableLikeOperationsOrThrow(
      AuthorizationState authorizationState,
      EnumSet<PolarisAuthorizableOperation> ops,
      PolarisEntitySubType subType,
      TableIdentifier identifier) {
    ensureResolutionManifestForTable(identifier);
    checkArgument(!ops.isEmpty(), "No operations provided for table-like authorization");
    resolutionManifest.getPrimaryResolverStatusOrThrow();

    for (PolarisAuthorizableOperation op : ops) {
      authorizeTableLikeOperationOrThrow(authorizationState, op, subType, identifier);
    }
    requireResolvedTableLike(identifier, subType);

    initializeCatalog();
  }

  /**
   * Authorizes {@code op} on the table-like entity {@code identifier} as {@code subType}.
   *
   * <p>If the caller is denied, the entity is reported as missing instead in two cases, as clients
   * only move on to their next lookup on a not-found answer:
   *
   * <ul>
   *   <li>The entity exists as another subtype that the caller may see: clients look up a name as a
   *       view and as a table.
   *   <li>The namespace of {@code identifier} names a table that the caller may see: clients look
   *       up a metadata table or a branch of table {@code ns.tbl} as an entity in namespace {@code
   *       ns.tbl} first. Whether that namespace exists does not change the answer.
   * </ul>
   *
   * <p>A caller that may see that table or view learns nothing new from that answer.
   */
  private void authorizeTableLikeOperationOrThrow(
      AuthorizationState authorizationState,
      PolarisAuthorizableOperation op,
      PolarisEntitySubType subType,
      TableIdentifier identifier) {
    AuthorizationDecision decision =
        authorizer().authorize(authorizationState, tableLikeRequest(op, identifier));
    if (decision.isAllowed()) {
      return;
    }
    PolarisResolvedPathWrapper resolved =
        resolutionManifest.getResolvedPath(ResolvedPathKey.ofTableLike(identifier), true);
    PolarisEntity entity = resolved == null ? null : resolved.getRawLeafEntity();
    if (entity != null
        && entity.getType() == PolarisEntityType.TABLE_LIKE
        && entity.getSubType() != subType) {
      PolarisAuthorizableOperation existsOp =
          entity.getSubType() == PolarisEntitySubType.ICEBERG_VIEW
              ? PolarisAuthorizableOperation.VIEW_EXISTS
              : PolarisAuthorizableOperation.TABLE_EXISTS;
      if (authorizer()
          .authorize(authorizationState, tableLikeRequest(existsOp, identifier))
          .isAllowed()) {
        throw notFoundExceptionForTableLikeEntity(identifier, subType);
      }
    }
    TableIdentifier tableNamedByNamespace = tableNamedByNamespace(identifier);
    if (tableNamedByNamespace != null && isVisibleTable(tableNamedByNamespace)) {
      throw notFoundExceptionForTableLikeEntity(identifier, subType);
    }
    decision.throwIfDenied();
  }

  /**
   * The table that the namespace of {@code identifier} would name, if it has a parent namespace.
   * Clients load the metadata table {@code ns.tbl.snapshots} or the branch {@code
   * ns.tbl.branch_dev} of table {@code ns.tbl} as table {@code snapshots} or {@code branch_dev} in
   * namespace {@code ns.tbl} first.
   */
  private static @Nullable TableIdentifier tableNamedByNamespace(TableIdentifier identifier) {
    String[] levels = identifier.namespace().levels();
    if (levels.length < 2) {
      return null;
    }
    return TableIdentifier.of(
        Namespace.of(Arrays.copyOf(levels, levels.length - 1)), levels[levels.length - 1]);
  }

  /**
   * Whether {@code table} exists and the caller may check that it does, so that the answer tells
   * the caller nothing that it could not learn otherwise. The table is resolved separately, as it
   * is needed only once a request has been denied.
   */
  private boolean isVisibleTable(TableIdentifier table) {
    PolarisResolutionManifest manifest = newResolutionManifest();
    manifest.addPath(
        new ResolverPath(
            PolarisCatalogHelpers.tableIdentifierToList(table),
            PolarisEntityType.TABLE_LIKE,
            true /* optional */));
    AuthorizationState authorizationState = new AuthorizationState(manifest);
    AuthorizationRequest request =
        tableLikeRequest(PolarisAuthorizableOperation.TABLE_EXISTS, table);
    authorizer().resolveAuthorizationInputs(authorizationState, request);
    // In a passthrough facade catalog, the resolved path of a table that is missing locally stops
    // at its deepest local parent, so check the leaf entity itself.
    PolarisResolvedPathWrapper resolved =
        manifest.getResolvedPath(ResolvedPathKey.ofTableLike(table), true);
    PolarisEntity entity = resolved == null ? null : resolved.getRawLeafEntity();
    return entity != null
        && entity.getType() == PolarisEntityType.TABLE_LIKE
        && entity.getSubType() == PolarisEntitySubType.ICEBERG_TABLE
        && authorizer().authorize(authorizationState, request).isAllowed();
  }

  /**
   * Whether the caller is allowed {@code op} on the table-like entity {@code identifier}, without
   * reporting a denied request as not found.
   */
  protected boolean isTableLikeOperationAllowed(
      AuthorizationState authorizationState,
      PolarisAuthorizableOperation op,
      TableIdentifier identifier) {
    return authorizer().authorize(authorizationState, tableLikeRequest(op, identifier)).isAllowed();
  }

  private AuthorizationRequest tableLikeRequest(
      PolarisAuthorizableOperation op, TableIdentifier identifier) {
    return new AuthorizationRequest(
        polarisPrincipal(),
        List.of(
            new SingleTargetAuthorizationIntent(
                op, PolarisSecurableMapper.tableLike(catalogName(), identifier))));
  }

  /**
   * Reports the table-like entity as missing if it could not be resolved as {@code subType}. Call
   * this only once the caller is authorized.
   */
  protected void requireResolvedTableLike(
      TableIdentifier identifier, PolarisEntitySubType subType) {
    if (resolutionManifest.getResolvedPath(ResolvedPathKey.ofTableLike(identifier), subType, true)
        == null) {
      throw notFoundExceptionForTableLikeEntity(identifier, subType);
    }
  }

  protected void authorizeCollectionOfTableLikeOperationOrThrow(
      PolarisAuthorizableOperation op,
      final PolarisEntitySubType subType,
      List<TableIdentifier> ids) {
    resolutionManifest = newResolutionManifest();
    ids.forEach(identifier ->
        resolutionManifest.addPassthroughPath(
            new ResolverPath(
                PolarisCatalogHelpers.tableIdentifierToList(identifier),
                PolarisEntityType.TABLE_LIKE)));

    AuthorizationRequest authorizationRequest =
        new AuthorizationRequest(
            polarisPrincipal(),
            ids.stream()
                .map(identifier -> PolarisSecurableMapper.tableLike(catalogName(), identifier))
                .<AuthorizationIntent>map(target -> new SingleTargetAuthorizationIntent(op, target))
                .toList());
    AuthorizationState authorizationState = new AuthorizationState(resolutionManifest);
    authorizer().resolveAuthorizationInputs(authorizationState, authorizationRequest);
    // Authorize before checking that the entity exists.
    authorizer().authorize(authorizationState, authorizationRequest).throwIfDenied();
    ResolverStatus status = resolutionManifest.getPrimaryResolverStatusOrThrow();

    // If one of the paths failed to resolve, throw exception based on the one that
    // we first failed to resolve.
    if (status.getStatus() == ResolverStatus.StatusEnum.PATH_COULD_NOT_BE_FULLY_RESOLVED) {
      TableIdentifier identifier =
          PolarisCatalogHelpers.listToTableIdentifier(
              status.getFailedToResolvePath().entityNames());
      throw notFoundExceptionForTableLikeEntity(identifier, subType);
    }

    for (TableIdentifier identifier : ids) {
      requireResolvedTableLike(identifier, subType);
    }

    initializeCatalog();
  }

  protected void authorizeRenameTableLikeOperationOrThrow(
      PolarisAuthorizableOperation op,
      PolarisEntitySubType subType,
      TableIdentifier src,
      TableIdentifier dst) {
    resolutionManifest = newResolutionManifest();
    // Add src, dstParent, and dst(optional)
    resolutionManifest.addPath(
        new ResolverPath(
            PolarisCatalogHelpers.tableIdentifierToList(src), PolarisEntityType.TABLE_LIKE));
    resolutionManifest.addPath(
        new ResolverPath(Arrays.asList(dst.namespace().levels()), PolarisEntityType.NAMESPACE));
    resolutionManifest.addPath(
        new ResolverPath(
            PolarisCatalogHelpers.tableIdentifierToList(dst),
            PolarisEntityType.TABLE_LIKE,
            true /* optional */));
    AuthorizationRequest authorizationRequest =
        new AuthorizationRequest(
            polarisPrincipal(),
            List.of(
                new RenameAuthorizationIntent(
                    op,
                    PolarisSecurableMapper.tableLike(catalogName(), src),
                    PolarisSecurableMapper.namespace(catalogName(), dst.namespace()))));
    AuthorizationState authorizationState = new AuthorizationState(resolutionManifest);
    authorizer().resolveAuthorizationInputs(authorizationState, authorizationRequest);
    // Authorize before reporting a missing or conflicting entity.
    authorizer().authorize(authorizationState, authorizationRequest).throwIfDenied();
    ResolverStatus status = resolutionManifest.getPrimaryResolverStatusOrThrow();
    if (status.getStatus() == ResolverStatus.StatusEnum.PATH_COULD_NOT_BE_FULLY_RESOLVED
        && status.getFailedToResolvePath().lastEntityType() == PolarisEntityType.NAMESPACE) {
      throw noSuchNamespaceException(dst.namespace());
    } else if (resolutionManifest.getResolvedPath(ResolvedPathKey.ofTableLike(src), subType)
        == null) {
      throw notFoundExceptionForTableLikeEntity(src, subType);
    }

    // Normally, since we added the dst as an optional path, we'd expect it to only get resolved
    // up to its parent namespace, and for there to be no TABLE_LIKE already in the dst in which
    // case the leafSubType will be NULL_SUBTYPE.
    // If there is a conflicting TABLE or VIEW, this leafSubType will indicate that conflicting
    // type.
    PolarisEntitySubType dstLeafSubType =
        resolutionManifest.getLeafSubType(ResolvedPathKey.ofTableLike(dst));

    switch (dstLeafSubType) {
      case ICEBERG_TABLE:
      case PolarisEntitySubType.ICEBERG_VIEW:
      case PolarisEntitySubType.GENERIC_TABLE:
        throw new AlreadyExistsException(
            "Cannot rename %s to %s. %s already exists",
            src, dst, entityNameForSubType(dstLeafSubType));

      default:
        break;
    }

    initializeCatalog();
  }
}
