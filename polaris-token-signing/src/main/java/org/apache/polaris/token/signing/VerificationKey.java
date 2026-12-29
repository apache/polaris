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

/** Thread-safe handle to one verification key. */
public interface VerificationKey {
  /** The opaque ID of this key within its set. */
  String keyId();

  /** The JWS algorithm bound to this key, independent of the token header. */
  String algorithm();

  /**
   * Locally verifies the original signed bytes against the raw JWS signature using this key's
   * algorithm.
   *
   * @return true for a valid signature, false for an invalid or malformed signature
   * @throws SigningKeyUnavailableException if the provider cannot perform the operation
   */
  boolean verify(byte[] message, byte[] signature);
}
