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
package org.apache.polaris.token.signing.pem;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.security.NoSuchAlgorithmException;
import java.security.interfaces.RSAPublicKey;
import java.util.Base64;

/** A fresh RSA key pair in a test's temporary directory. */
public record PemTestKeys(Path privateKeyFile, Path publicKeyFile, RSAPublicKey publicKey) {

  public static PemTestKeys generate(Path directory, int bits)
      throws IOException, NoSuchAlgorithmException {
    KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
    generator.initialize(bits);
    var pair = generator.generateKeyPair();
    return new PemTestKeys(
        write(directory, "PRIVATE KEY", pair.getPrivate().getEncoded()),
        write(directory, "PUBLIC KEY", pair.getPublic().getEncoded()),
        (RSAPublicKey) pair.getPublic());
  }

  private static Path write(Path directory, String label, byte[] bytes) throws IOException {
    return Files.writeString(
        Files.createTempFile(directory, "key", ".pem"),
        "-----BEGIN "
            + label
            + "-----\n"
            + Base64.getMimeEncoder().encodeToString(bytes)
            + "\n-----END "
            + label
            + "-----\n");
  }
}
