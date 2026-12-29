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
package org.apache.polaris.token.signing;

import java.util.Optional;

/** Signing and verification keys for one purpose. Key IDs are opaque and local to the set. */
public interface SigningKeySet {
  /**
   * Resolve once per issuance. Use the same handle for the header and the signature, even if the
   * active key changes in the meantime. Providers must also expose the active key through {@link
   * #verificationKey(String)} using its key ID.
   *
   * <p>This lookup may block, for example when the provider first loads a key from a remote key
   * store. Do not call it on an I/O thread.
   *
   * @return the active key, or empty for a verification-only set
   * @throws SigningKeyUnavailableException if the provider is temporarily unavailable
   */
  Optional<SigningKey> activeKey();

  /**
   * Looks up the exact ID without falling back to the active key. Check that the token algorithm
   * matches {@link VerificationKey#algorithm()} before verifying the original signed bytes.
   *
   * <p>This lookup may block on a cache miss. Do not call it on an I/O thread. Providers must
   * support verification without a remote call per token, for example by caching keys locally.
   *
   * @return the verification key, or empty if {@code keyId} is {@code null} or has no verification
   *     key in this set
   * @throws SigningKeyUnavailableException if the provider is temporarily unavailable
   */
  Optional<VerificationKey> verificationKey(String keyId);
}
