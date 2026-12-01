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

import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.entity.PolarisEntityConstants;
import org.apache.polaris.core.persistence.dao.entity.PrincipalSecretsResult;
import org.jspecify.annotations.NonNull;

/** Manages secrets for Polaris principals. */
public interface PolarisSecretsManager {
  /**
   * Load the principal secrets given the client_id.
   *
   * @param callCtx call context
   * @param clientId principal client id
   * @return the secrets associated to that principal, including the entity id of the principal
   */
  @NonNull PrincipalSecretsResult loadPrincipalSecrets(
      @NonNull PolarisCallContext callCtx, @NonNull String clientId);

  /**
   * Rotate the secrets of a principal: generate a new main secret, and keep the current main secret
   * as the secondary secret, dropping the previous secondary secret. The client ID does not change.
   *
   * <p>If the principal is marked as requiring a credential rotation (see {@link
   * PolarisEntityConstants#PRINCIPAL_CREDENTIAL_ROTATION_REQUIRED_STATE}), the current main secret
   * is not kept as the secondary secret, and the marker is cleared.
   *
   * <p>Not to be confused with {@link #resetPrincipalSecrets}, which replaces all the secrets of a
   * principal.
   *
   * @param callCtx call context
   * @param clientId principal client id
   * @param principalId id of the principal
   * @param reset if true, the current main secret is not kept as the secondary secret, and a
   *     principal that is not marked as requiring a credential rotation becomes marked. Polaris
   *     itself always passes false.
   * @param oldSecretHash main secret hash for the principal
   * @return the secrets associated to that principal and the id of the principal
   */
  @NonNull PrincipalSecretsResult rotatePrincipalSecrets(
      @NonNull PolarisCallContext callCtx,
      @NonNull String clientId,
      long principalId,
      boolean reset,
      @NonNull String oldSecretHash);

  /**
   * Reset the secrets of a principal entity.
   *
   * <p>This operation makes the specified secrets (either provided by the caller or newly
   * generated) the active credentials for the principal. It effectively overwrites any previous
   * secrets and sets the provided values as the new client id/secret for the principal. Unlike
   * {@link #rotatePrincipalSecrets}, the previous secrets are not kept: they stop being valid,
   * unless the caller provides one of them as the new secret.
   *
   * <p>Depending on the implementation, the existing secrets may have to be deleted first with
   * {@link #deletePrincipalSecrets}.
   *
   * @param callCtx call context
   * @param principalId id of the principal
   * @param resolvedClientId current principal client id
   * @param customClientSecret optional new client secret to assign (may be {@code null} if
   *     system-generated)
   * @return the secrets associated with the principal, including the updated client id and secret
   */
  @NonNull PrincipalSecretsResult resetPrincipalSecrets(
      @NonNull PolarisCallContext callCtx,
      long principalId,
      @NonNull String resolvedClientId,
      String customClientSecret);

  /**
   * Permanently delete the secrets of a principal.
   *
   * <p>This operation removes all stored secrets associated with the given principal
   *
   * @param callCtx call context
   * @param clientId principal client id
   * @param principalId id of the principal whose secrets should be deleted
   */
  void deletePrincipalSecrets(
      @NonNull PolarisCallContext callCtx, @NonNull String clientId, long principalId);
}
