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

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.time.Duration;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import javax.crypto.KeyGenerator;

final class StagedCredentialTestKeys {
  private StagedCredentialTestKeys() {}

  static StagedCredentialConfiguration tokenConfiguration(Path tempDir) throws Exception {
    return tokenConfiguration(tempDir, "a", Map.of(), Map.of());
  }

  static StagedCredentialConfiguration tokenConfiguration(
      Path tempDir,
      String id,
      Map<String, Path> otherSigningKeys,
      Map<String, Path> otherEncryptionKeys)
      throws Exception {
    var generator = KeyPairGenerator.getInstance("RSA");
    generator.initialize(2048);
    var pair = generator.generateKeyPair();
    Path privateKey = tempDir.resolve(id + ".pk8");
    Path publicKey = tempDir.resolve(id + ".pub");
    writePem(privateKey, "PRIVATE KEY", pair.getPrivate().getEncoded());
    writePem(publicKey, "PUBLIC KEY", pair.getPublic().getEncoded());
    var keys = new HashMap<>(otherSigningKeys);
    keys.put(id, publicKey);
    var aes = KeyGenerator.getInstance("AES");
    aes.init(256);
    var encryptionKey = tempDir.resolve(id + ".aes");
    Files.write(encryptionKey, aes.generateKey().getEncoded());
    var encryptionKeys = new HashMap<>(otherEncryptionKeys);
    encryptionKeys.put(id, encryptionKey);
    return configuration(id, privateKey, Map.copyOf(keys), Map.copyOf(encryptionKeys));
  }

  static StagedCredentialConfiguration configuration(
      String id, Path privateKey, Map<String, Path> publicKeys, Map<String, Path> encryptionKeys) {
    StagedCredentialConfiguration config = mock(StagedCredentialConfiguration.class);
    when(config.activeKeyId()).thenReturn(Optional.of(id));
    when(config.privateKeyFile()).thenReturn(Optional.of(privateKey));
    when(config.publicKeyFiles()).thenReturn(publicKeys);
    when(config.activeEncryptionKeyId()).thenReturn(Optional.of(id));
    when(config.encryptionKeyFiles()).thenReturn(encryptionKeys);
    when(config.maxTokenLifetime()).thenReturn(Duration.ofHours(24));
    return config;
  }

  private static void writePem(Path file, String type, byte[] key) throws Exception {
    Files.writeString(
        file,
        "-----BEGIN "
            + type
            + "-----\n"
            + Base64.getMimeEncoder(64, new byte[] {'\n'}).encodeToString(key)
            + "\n-----END "
            + type
            + "-----\n");
  }
}
