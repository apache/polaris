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
package org.apache.polaris.service.token.signing;

import io.smallrye.config.ConfigMapping;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;
import org.apache.polaris.docs.ConfigDocs;

/** Cluster-wide token signing keys. Each feature selects a set by name. */
@ConfigMapping(prefix = "polaris.token-signing")
public interface TokenSigningConfiguration {

  @ConfigDocs.ConfigPropertyName("name")
  Map<String, KeySet> keySets();

  interface KeySet {
    /** Set to {@code pem} to load RSA keys from PEM files. */
    String type();

    Pem pem();
  }

  interface Pem {
    /** ID of the signing key. Omit together with the private key for verification only. */
    Optional<String> activeKeyId();

    /** Path to the unencrypted PKCS#8 RSA private key in PEM format. */
    Optional<Path> privateKeyFile();

    /** Paths to PEM-encoded RSA public keys (SubjectPublicKeyInfo), indexed by key ID. */
    @ConfigDocs.ConfigPropertyName("key-id")
    Map<String, Path> publicKeyFiles();
  }
}
