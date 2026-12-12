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
package org.apache.polaris.core.storage;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

/**
 * SPI for a storage integration bound to a particular storage configuration. An integration vends
 * scoped storage credentials for requests against its configured backend.
 *
 * <p>Implementations are returned by {@link PolarisStorageIntegrationProvider} given a resolved
 * entity path; the provider decides how an integration instance is created and cached. The default
 * cloud integrations (AWS, GCP, Azure) extend {@link CachingStorageIntegration}, which adds
 * in-memory caching of vended credentials. Other implementations — e.g. persistence-backed
 * credential pools — may implement this interface directly without extending the caching base
 * class.
 */
public interface PolarisStorageIntegration {

  /**
   * Vend a scoped {@link StorageAccessConfig} for the given list of {@link LocationGrant}s.
   *
   * <p>The AWS and GCP implementations honor per-grant action separation: a grant of {@code (loc,
   * {WRITE})} does not cause {@code loc} to receive read or list permissions in the resulting
   * credentials. The Azure implementation cannot fully honor per-grant per-prefix separation
   * because a SAS token is monolithic at the container (or, for hierarchical ADLS, single-path)
   * level; its action flags reflect the union of requested actions across all grants.
   *
   * @param grants per-location action requests; each grant pairs a set of storage location URIs
   *     with the operations (READ, WRITE, LIST, DELETE, ALL) the credentials should permit on those
   *     locations
   * @param refreshEndpoint optional endpoint URL for clients to refresh credentials. Callers pass
   *     it whenever the request may lead to credential vending; implementations must include it in
   *     the returned configuration only when they actually vend credentials, so that clients are
   *     never told to refresh credentials they did not receive. {@link CachingStorageIntegration}
   *     enforces this for its subclasses; direct implementations have to do the same
   * @param context metadata (catalog, principal, roles, trace id, etc.) attached to the vending
   *     call — used for audit tagging and cache keying
   */
  StorageAccessConfig getStorageAccessConfig(
      @NonNull List<LocationGrant> grants,
      @NonNull Optional<String> refreshEndpoint,
      @NonNull CredentialVendingContext context);

  /** Vend credentials for a single staged path with a hard provider expiration bound. */
  default StorageAccessConfig getStagedStorageAccessConfig(
      LocationGrant grant,
      CredentialVendingContext context,
      StagedCredentialRequest request,
      Optional<String> refreshEndpoint,
      Clock clock) {
    throw new UnsupportedOperationException(
        "Storage integration does not support staged credentials");
  }

  record StagedCredentialRequest(UUID attemptId, List<String> actor, Instant deadline) {
    public StagedCredentialRequest {
      actor = List.copyOf(actor);
    }

    /** Whether the grant can be returned within this staged request's expiration bound. */
    public boolean hasUsableGrant(@Nullable StorageAccessConfig access, Instant now) {
      return access != null
          && !access.credentials().isEmpty()
          && access
              .expiresAt()
              .filter(expiration -> expiration.isAfter(now) && !expiration.isAfter(deadline))
              .isPresent();
    }
  }
}
