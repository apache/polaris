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
package org.apache.polaris.admintool;

import static org.assertj.core.api.Assertions.assertThat;

import io.quarkus.test.junit.main.Launch;
import io.quarkus.test.junit.main.LaunchResult;
import io.quarkus.test.junit.main.QuarkusMainLauncher;
import io.quarkus.test.junit.main.QuarkusMainTest;
import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@QuarkusMainTest
public abstract class BootstrapCommandTestBase {

  private static Path json;
  private static Path yaml;
  private static Path tempDir;

  @BeforeAll
  static void prepareFiles(@TempDir Path temp) throws IOException {
    json = copyResource(temp, "credentials.json");
    yaml = copyResource(temp, "credentials.yaml");
    tempDir = temp;
  }

  @Test
  @Launch(
      value = {
        "bootstrap",
        "-r",
        "realm1",
        "-r",
        "realm2",
        "-c",
        "realm1,root,s3cr3t",
        "-c",
        "realm2,root,s3cr3t"
      })
  public void testBootstrapFromCommandLineArguments(LaunchResult result) {
    assertThat(result.getOutput())
        .contains("Realm 'realm1' successfully bootstrapped.")
        .contains("Realm 'realm2' successfully bootstrapped.")
        .contains("Bootstrap completed successfully.");
  }

  @Test
  public void testBootstrapFromValidJsonFile(QuarkusMainLauncher launcher) {
    LaunchResult result = launcher.launch("bootstrap", "-f", json.toString());
    assertThat(result.exitCode()).isEqualTo(0);
    assertThat(result.getOutput())
        .contains("Realm 'realm1' successfully bootstrapped.")
        .contains("Realm 'realm2' successfully bootstrapped.")
        .contains("Bootstrap completed successfully.");
  }

  @Test
  public void testBootstrapFromValidYamlFile(QuarkusMainLauncher launcher) {
    LaunchResult result = launcher.launch("bootstrap", "-f", yaml.toString());
    assertThat(result.exitCode()).isEqualTo(0);
    assertThat(result.getOutput())
        .contains("Realm 'realm1' successfully bootstrapped.")
        .contains("Realm 'realm2' successfully bootstrapped.")
        .contains("Bootstrap completed successfully.");
  }

  @Test
  @Launch(
      value = {"bootstrap", "-r", "realm1", "-c", "realm1,client1d,s3cr3t", "--print-credentials"})
  public void testPrintCredentials(LaunchResult result) {
    assertThat(result.getOutput()).contains("Bootstrap completed successfully.");
    assertThat(result.getOutput())
        .contains("realm: realm1 root principal credentials: client1d:s3cr3t");
  }

  @Test
  @Launch(value = {"bootstrap", "-r", "realm1", "--print-credentials"})
  public void testPrintCredentialsSystemGenerated(LaunchResult result) {
    assertThat(result.getOutput()).contains("Bootstrap completed successfully.");
    assertThat(result.getOutput())
        .containsPattern("realm: realm1 root principal credentials: [0-9a-f]+:[0-9a-f]+\\R");
  }

  @Test
  public void testRealmWithoutCredentialsIsRefused(QuarkusMainLauncher launcher) {
    LaunchResult result =
        launcher.launch(
            "bootstrap", "-r", "realm1", "-r", "realm2", "-c", "realm1,client1d,s3cr3t");
    assertThat(result.exitCode()).isNotEqualTo(0);
    assertThat(result.getErrorOutput()).contains("No credentials were supplied for realm(s)");
    assertThat(result.getErrorOutput()).contains("realm2");
    assertThat(result.getOutput()).doesNotContain("successfully bootstrapped");
  }

  @Test
  public void testMisspelledCredentialRealmIsRefused(QuarkusMainLauncher launcher) {
    LaunchResult result =
        launcher.launch("bootstrap", "-r", "realm1", "-c", "realm2,client1d,s3cr3t");
    assertThat(result.exitCode()).isNotEqualTo(0);
    assertThat(result.getErrorOutput())
        .contains("No credentials were supplied for realm(s)")
        .contains("realm1");
    assertThat(result.getOutput()).doesNotContain("successfully bootstrapped");
  }

  @ParameterizedTest
  @ValueSource(strings = {"{}", "", "   \n\n", "# only a comment\n"})
  public void testCredentialsFileWithoutRealmsIsRefused(
      String content, QuarkusMainLauncher launcher) throws IOException {
    Path file =
        Files.writeString(Files.createTempFile(tempDir, "no-credentials-", ".yaml"), content);

    LaunchResult result = launcher.launch("bootstrap", "-f", file.toString());

    assertThat(result.exitCode()).isNotEqualTo(0);
    assertThat(result.getErrorOutput()).contains("No root credentials found in");
    assertThat(result.getOutput()).doesNotContain("Bootstrap completed successfully.");
  }

  private static Path copyResource(Path temp, String resource) throws IOException {
    URL source = Objects.requireNonNull(BootstrapCommandTestBase.class.getResource(resource));
    Path dest = temp.resolve(resource);
    try (InputStream in = source.openStream()) {
      Files.copy(in, dest);
    }
    return dest;
  }
}
