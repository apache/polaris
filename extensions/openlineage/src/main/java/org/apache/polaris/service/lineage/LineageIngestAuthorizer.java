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
package org.apache.polaris.service.lineage;

import io.openlineage.server.OpenLineage;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.polaris.core.auth.AuthorizationDecision;
import org.apache.polaris.core.auth.AuthorizationIntent;
import org.apache.polaris.core.auth.AuthorizationRequest;
import org.apache.polaris.core.auth.AuthorizationState;
import org.apache.polaris.core.auth.PolarisAuthorizableOperation;
import org.apache.polaris.core.auth.PolarisAuthorizer;
import org.apache.polaris.core.auth.PolarisPrincipal;
import org.apache.polaris.core.auth.PolarisSecurable;
import org.apache.polaris.core.auth.SingleTargetAuthorizationIntent;
import org.apache.polaris.core.entity.PolarisEntitySubType;
import org.apache.polaris.core.persistence.PolarisResolvedPathWrapper;
import org.apache.polaris.core.persistence.resolver.PolarisResolutionManifest;
import org.apache.polaris.core.persistence.resolver.ResolutionManifestFactory;
import org.apache.polaris.core.persistence.resolver.ResolvedPathKey;
import org.apache.polaris.core.persistence.resolver.ResolverPath;
import org.apache.polaris.core.persistence.resolver.ResolverStatus;
import org.apache.polaris.service.catalog.common.PolarisSecurableMapper;
import org.apache.polaris.service.lineage.LineageAuthorizationResult.Disposition;
import org.apache.polaris.service.lineage.LineageDatasetKey.Role;
import org.apache.polaris.service.lineage.PolarisDatasetIdentifier.Identification;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Decides, for each dataset an OpenLineage event references, whether the caller may record it.
 *
 * <p>A dataset is Polaris's when the catalog the event names exists in the realm. Each one is then:
 *
 * <ul>
 *   <li>authorized, if it resolves and the caller holds the privilege for its role: {@code
 *       REFERENCE_LINEAGE_INPUT_*} for an input, {@code INGEST_*_LINEAGE} for an output or a
 *       standalone dataset, with the table or view operation picked from what the name resolves to;
 *   <li>unauthorized, if it resolves but the caller lacks that privilege, which rejects the whole
 *       event;
 *   <li>omitted, if it does not resolve. An output table that does not exist yet (create table as
 *       select) is checked for {@code INGEST_TABLE_LINEAGE} on its parent namespace instead.
 * </ul>
 *
 * <p>A dataset whose catalog is not in the realm, or that names no catalog, is external and has no
 * check of its own.
 */
public final class LineageIngestAuthorizer {

  private static final Logger LOGGER = LoggerFactory.getLogger(LineageIngestAuthorizer.class);

  private final PolarisPrincipal principal;
  private final ResolutionManifestFactory resolutionManifestFactory;
  private final PolarisAuthorizer authorizer;

  public LineageIngestAuthorizer(
      PolarisPrincipal principal,
      ResolutionManifestFactory resolutionManifestFactory,
      PolarisAuthorizer authorizer) {
    this.principal = principal;
    this.resolutionManifestFactory = resolutionManifestFactory;
    this.authorizer = authorizer;
  }

  /** Classifies every dataset {@code event} references. */
  public LineageAuthorizationResult authorize(OpenLineage.BaseEvent event) {
    if (!LineageDatasetExtractor.isEnumerable(event)) {
      LOGGER.info(
          "Not ingesting lineage event of unenumerable shape {}: its dataset references cannot be"
              + " authorized",
          event == null ? "null" : event.getClass().getName());
      return LineageAuthorizationResult.notEnumerable();
    }

    List<LineageDatasetKey> datasets = LineageDatasetExtractor.extract(event);
    if (datasets.isEmpty()) {
      // Job-lifecycle traffic: it names no dataset, so there is nothing to authorize.
      return LineageAuthorizationResult.of(Map.of());
    }

    // Kept in encounter order so the result lists datasets in the order the event did.
    Map<LineageDatasetKey, Disposition> dispositions = new LinkedHashMap<>();
    Map<String, List<Claim>> claimsByCatalog = new LinkedHashMap<>();

    // Step 1: read from the event which catalog and table each dataset claims.
    for (LineageDatasetKey dataset : datasets) {
      Identification identification = PolarisDatasetIdentifier.identify(dataset);
      if (identification.kind() == Identification.Kind.EXTERNAL) {
        dispositions.put(dataset, Disposition.EXTERNAL);
      } else {
        // A null table marks a claim on the catalog that names no usable table.
        claimsByCatalog
            .computeIfAbsent(identification.catalog(), catalog -> new ArrayList<>())
            .add(new Claim(dataset, identification.table()));
      }
    }

    // Step 2: resolve and decide, one catalog at a time.
    claimsByCatalog.forEach((catalog, claims) -> classifyCatalog(catalog, claims, dispositions));

    return LineageAuthorizationResult.of(dispositions);
  }

  /** Resolves every claim on one catalog in a single pass, then decides each one. */
  private void classifyCatalog(
      String catalog, List<Claim> claims, Map<LineageDatasetKey, Disposition> dispositions) {
    // A manifest is bound to one catalog and resolves once, so claims are batched per catalog.
    PolarisResolutionManifest manifest =
        resolutionManifestFactory.createResolutionManifest(principal, catalog);

    // Register the paths to look up, and every operation that may be checked against them.
    Set<ResolvedPathKey> registered = new HashSet<>();
    List<AuthorizationIntent> candidateIntents = new ArrayList<>();
    for (Claim claim : claims) {
      if (claim.table() == null) {
        continue;
      }
      register(manifest, registered, tablePathKey(claim.table()));
      // The event does not say table or view, so both operations are candidates.
      for (PolarisAuthorizableOperation operation : tableOperations(claim.role())) {
        candidateIntents.add(
            new SingleTargetAuthorizationIntent(operation, tableSecurable(catalog, claim.table())));
      }
      if (claim.role() == Role.OUTPUT) {
        // Outputs may fall back to the parent namespace, so it is looked up too.
        register(manifest, registered, namespacePathKey(claim.table()));
        candidateIntents.add(
            new SingleTargetAuthorizationIntent(
                PolarisAuthorizableOperation.INGEST_TABLE_LINEAGE,
                namespaceSecurable(catalog, claim.table())));
      }
    }
    if (candidateIntents.isEmpty()) {
      // Only claims with no usable table: the catalog still has to be resolved, and a request
      // needs at least one intent, so target the catalog itself.
      candidateIntents.add(
          new SingleTargetAuthorizationIntent(
              PolarisAuthorizableOperation.INGEST_TABLE_LINEAGE,
              PolarisSecurableMapper.catalog(catalog)));
    }

    // Resolve through the authorizer, never resolveAll() directly: an authorizer may use the
    // operations to decide what to load, which is why the request carries all candidates.
    AuthorizationState authorizationState = new AuthorizationState(manifest);
    authorizer.resolveAuthorizationInputs(
        authorizationState, new AuthorizationRequest(principal, candidateIntents));

    // Every path is optional, so resolution fails only when the catalog is not in the realm:
    // these datasets are some other server's, not ours to authorize.
    if (manifest.getPrimaryResolverStatusOrThrow().getStatus()
        != ResolverStatus.StatusEnum.SUCCESS) {
      claims.forEach(claim -> dispositions.put(claim.dataset(), Disposition.EXTERNAL));
      return;
    }

    for (Claim claim : claims) {
      Disposition disposition = classify(authorizationState, manifest, catalog, claim);
      if (disposition != Disposition.AUTHORIZED) {
        // Details are logged here only; the caller gets a count or a rejection, never the table.
        LOGGER.info(
            "Lineage {} dataset {} in catalog {} for principal {}: {}",
            claim.role(),
            claim.table(),
            catalog,
            principal == null ? "unknown" : principal.getName(),
            disposition);
      }
      dispositions.put(claim.dataset(), disposition);
    }
  }

  /** Decides one claim. A privilege is only ever checked on something that resolved. */
  private Disposition classify(
      AuthorizationState state, PolarisResolutionManifest manifest, String catalog, Claim claim) {
    if (claim.table() == null) {
      // Our catalog, but no usable table: nothing to resolve or authorize.
      return Disposition.OMITTED;
    }

    // The entity exists: the caller must hold the privilege for it, picked by its subtype.
    PolarisResolvedPathWrapper table = resolved(manifest, tablePathKey(claim.table()));
    if (table != null) {
      PolarisEntitySubType subType = table.getRawLeafEntity().getSubType();
      return decide(
          state, tableOperation(claim.role(), subType), tableSecurable(catalog, claim.table()));
    }

    // The entity does not exist. Only an output may fall back to its parent namespace, for a
    // table that a create-table-as-select has not created yet.
    if (claim.role() != Role.OUTPUT
        || resolved(manifest, namespacePathKey(claim.table())) == null) {
      return Disposition.OMITTED;
    }
    return decide(
        state,
        PolarisAuthorizableOperation.INGEST_TABLE_LINEAGE,
        namespaceSecurable(catalog, claim.table()));
  }

  /**
   * The resolved path for {@code key}, or {@code null} if it did not resolve. Read with the root
   * container prepended, as the authorizer itself reads it.
   */
  private static PolarisResolvedPathWrapper resolved(
      PolarisResolutionManifest manifest, ResolvedPathKey key) {
    return manifest.getResolvedPath(key, true);
  }

  /**
   * Checks one operation on one target. Each check is its own request because a multi-intent
   * request is a single all-or-nothing decision.
   */
  private Disposition decide(
      AuthorizationState state, PolarisAuthorizableOperation operation, PolarisSecurable target) {
    AuthorizationRequest request =
        new AuthorizationRequest(
            principal, List.of(new SingleTargetAuthorizationIntent(operation, target)));
    AuthorizationDecision decision = authorizer.authorize(state, request);
    return decision.isAllowed() ? Disposition.AUTHORIZED : Disposition.UNAUTHORIZED;
  }

  /**
   * Registers {@code key} once, as an optional path. Optional matters: a missing required path
   * fails the whole resolution, turning one missing dataset into a failed request.
   */
  private static void register(
      PolarisResolutionManifest manifest, Set<ResolvedPathKey> registered, ResolvedPathKey key) {
    if (registered.add(key)) {
      manifest.addPath(new ResolverPath(key, true));
    }
  }

  private static ResolvedPathKey tablePathKey(TableIdentifier table) {
    return ResolvedPathKey.ofTableLike(table);
  }

  private static ResolvedPathKey namespacePathKey(TableIdentifier table) {
    return ResolvedPathKey.ofNamespace(table.namespace());
  }

  private static PolarisSecurable tableSecurable(String catalog, TableIdentifier table) {
    return PolarisSecurableMapper.tableLike(catalog, table);
  }

  private static PolarisSecurable namespaceSecurable(String catalog, TableIdentifier table) {
    return PolarisSecurableMapper.namespace(catalog, table.namespace());
  }

  /** Both the table and the view operation for {@code role}. */
  private static List<PolarisAuthorizableOperation> tableOperations(Role role) {
    return List.of(
        tableOperation(role, PolarisEntitySubType.ICEBERG_TABLE),
        tableOperation(role, PolarisEntitySubType.ICEBERG_VIEW));
  }

  /** Read access for an input, ingest for anything else; anything that is not a view is a table. */
  private static PolarisAuthorizableOperation tableOperation(
      Role role, PolarisEntitySubType subType) {
    boolean view = subType == PolarisEntitySubType.ICEBERG_VIEW;
    if (role == Role.INPUT) {
      return view
          ? PolarisAuthorizableOperation.REFERENCE_LINEAGE_INPUT_VIEW
          : PolarisAuthorizableOperation.REFERENCE_LINEAGE_INPUT_TABLE;
    }
    return view
        ? PolarisAuthorizableOperation.INGEST_VIEW_LINEAGE
        : PolarisAuthorizableOperation.INGEST_TABLE_LINEAGE;
  }

  /** A dataset that claimed a catalog, with the table it names, or {@code null} if none. */
  private record Claim(LineageDatasetKey dataset, TableIdentifier table) {
    Role role() {
      return dataset.role();
    }
  }
}
