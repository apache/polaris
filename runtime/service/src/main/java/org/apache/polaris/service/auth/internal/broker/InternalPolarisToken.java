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
package org.apache.polaris.service.auth.internal.broker;

import com.google.common.base.Splitter;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.polaris.immutables.PolarisImmutable;
import org.apache.polaris.service.auth.PolarisCredential;
import org.immutables.value.Value;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

/**
 * A specialized {@link PolarisCredential} produced by Polaris default internal token broker.
 *
 * <p>Such credentials are created by the Polaris service itself, from a JWT token previously issued
 * by Polaris itself.
 *
 * @see JWTBroker
 */
@PolarisImmutable
abstract class InternalPolarisToken implements PolarisCredential {

  private static final Splitter SCOPE_SPLITTER = Splitter.on(' ').omitEmptyStrings().trimResults();

  static InternalPolarisToken of(
      String principalName,
      Long principalId,
      String clientId,
      String scope,
      @Nullable String credentialsVersion) {
    return ImmutableInternalPolarisToken.builder()
        .principalName(principalName)
        .principalId(principalId)
        .clientId(clientId)
        .scope(scope)
        .credentialsVersion(credentialsVersion)
        .build();
  }

  @Override
  public final boolean isExternal() {
    return false;
  }

  @NonNull // switch from nullable to non-nullable
  @Override
  public abstract String getPrincipalName();

  @NonNull // switch from nullable to non-nullable
  @Override
  public abstract Long getPrincipalId();

  @Value.Lazy
  @Override
  public Set<String> getPrincipalRoles() {
    // Polaris stores roles in the scope claim
    return SCOPE_SPLITTER.splitToStream(getScope()).collect(Collectors.toSet());
  }

  abstract String getClientId();

  abstract String getScope();

  /**
   * The token's {@code polaris-cv} claim, or null for tokens issued before that claim was
   * introduced.
   */
  @Nullable
  @Override
  public abstract String getCredentialsVersion();
}
