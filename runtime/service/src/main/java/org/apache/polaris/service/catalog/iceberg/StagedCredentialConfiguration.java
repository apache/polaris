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

package org.apache.polaris.service.catalog.iceberg;

import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;

@ConfigMapping(prefix = "polaris.staged-credential-refresh")
public interface StagedCredentialConfiguration {
  /** Maximum lifetime of a staged location token. */
  @WithDefault("PT24H")
  Duration maxTokenLifetime();

  /** Clock skew allowed when checking a token's issuance time, in seconds. */
  @WithDefault("5")
  long allowedClockSkewSeconds();

  /** ID of the key that signs new staged location tokens. */
  Optional<String> activeKeyId();

  /** Path to the PKCS#8 PEM file for the active RSA private key. */
  Optional<Path> privateKeyFile();

  /** Paths to PEM files for the RSA public keys, indexed by key ID. */
  Map<String, Path> publicKeyFiles();

  /** ID of the AES key that encrypts new staged location tokens. */
  Optional<String> activeEncryptionKeyId();

  /** Paths to files containing exactly 32 raw AES key bytes, indexed by key ID. */
  Map<String, Path> encryptionKeyFiles();
}
