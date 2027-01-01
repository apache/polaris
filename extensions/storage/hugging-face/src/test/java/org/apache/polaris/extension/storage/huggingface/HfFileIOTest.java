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
package org.apache.polaris.extension.storage.huggingface;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.io.StorageCredential;
import org.apache.opendal.Operator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Runs {@link HfFileIO} against OpenDAL's {@code memory} service, so the tests cover the location
 * to operator mapping, the credential selection and the whole read/write/delete surface without a
 * network call. Only the operator the service builds differs from production.
 */
class HfFileIOTest {

  private static final String BUCKET = "hf://buckets/my-org/my-bucket";

  /**
   * Records the configs it was asked for and builds a new memory operator per call, as the OpenDAL
   * {@code hf} service does for a new bucket. {@link HfFileIO} owns the operators it creates and
   * closes them, so this factory keeps no copy.
   */
  private static final class RecordingOperatorFactory implements HfOperatorFactory {
    private final List<Map<String, String>> configs = new ArrayList<>();

    @Override
    public Operator create(Map<String, String> config) {
      configs.add(new HashMap<>(config));
      return Operator.of("memory", Map.of());
    }
  }

  private final RecordingOperatorFactory factory = new RecordingOperatorFactory();
  private final HfFileIO fileIO = new HfFileIO(factory, Map.of());

  @AfterEach
  void close() {
    fileIO.close();
  }

  @Test
  void operatorIsConfiguredForOneBucket() {
    fileIO.newInputFile(BUCKET + "/db/table/metadata/v1.json").exists();

    assertThat(factory.configs).hasSize(1);
    assertThat(factory.configs.get(0))
        .containsEntry("repo_type", "bucket")
        .containsEntry("repo_id", "my-org/my-bucket");
  }

  @Test
  void oneOperatorPerBucket() {
    fileIO.newInputFile(BUCKET + "/a").exists();
    fileIO.newInputFile("hf://buckets/my-org/other-bucket/a").exists();
    fileIO.newInputFile(BUCKET + "/b").exists();

    assertThat(factory.configs)
        .extracting(config -> config.get("repo_id"))
        .containsExactly("my-org/my-bucket", "my-org/other-bucket");
  }

  @Test
  void endpointAndTokenComeFromTheProperties() {
    HfFileIO configured =
        new HfFileIO(
            factory,
            Map.of("hf.token", "hf_properties", "hf.endpoint", "https://hub.example.test"));

    configured.newInputFile(BUCKET + "/a").exists();

    assertThat(factory.configs.get(0))
        .containsEntry("token", "hf_properties")
        .containsEntry("endpoint", "https://hub.example.test");
    configured.close();
  }

  @Test
  void credentialWithTheLongestPrefixWins() {
    fileIO.setCredentials(
        List.of(
            credential("hf://buckets/my-org/", "hf_namespace"),
            credential(BUCKET + "/db/table", "hf_table")));

    fileIO.newInputFile(BUCKET + "/db/table/metadata/v1.json").exists();
    fileIO.newInputFile(BUCKET + "/db/other/metadata/v1.json").exists();

    assertThat(factory.configs)
        .extracting(config -> config.get("token"))
        .containsExactly("hf_table", "hf_namespace");
  }

  @Test
  void credentialsWithoutATokenAreIgnored() {
    fileIO.initialize(Map.of("hf.token", "hf_default"));
    fileIO.setCredentials(
        List.of(
            StorageCredential.create(
                BUCKET, Map.of("s3.access-key-id", "not-a-hugging-face-credential"))));

    fileIO.newInputFile(BUCKET + "/a").exists();

    assertThat(factory.configs.get(0)).containsEntry("token", "hf_default");
  }

  @Test
  void writeReadSeekAndDelete() throws IOException {
    String location = BUCKET + "/db/table/metadata/v1.json";
    byte[] content = "0123456789".getBytes(StandardCharsets.UTF_8);

    OutputFile outputFile = fileIO.newOutputFile(location);
    try (PositionOutputStream out = outputFile.create()) {
      out.write(content);
      assertThat(out.getPos()).isEqualTo(content.length);
    }

    InputFile inputFile = outputFile.toInputFile();
    assertThat(inputFile.location()).isEqualTo(location);
    assertThat(inputFile.exists()).isTrue();
    assertThat(inputFile.getLength()).isEqualTo(content.length);

    try (SeekableInputStream in = inputFile.newStream()) {
      assertThat(in.getPos()).isZero();
      assertThat(in.read()).isEqualTo('0');
      assertThat(in.getPos()).isEqualTo(1);
      in.seek(8);
      assertThat(in.getPos()).isEqualTo(8);
      byte[] tail = new byte[2];
      assertThat(in.read(tail, 0, 2)).isEqualTo(2);
      assertThat(new String(tail, StandardCharsets.UTF_8)).isEqualTo("89");
      assertThat(in.read()).isEqualTo(-1);
    }

    fileIO.deleteFile(location);

    assertThat(inputFile.exists()).isFalse();
    // Deleting a missing object is a no-op: the Hub, and therefore the OpenDAL service, does not
    // report the absence, so neither does this FileIO.
    fileIO.deleteFile(location);
  }

  @Test
  void createRefusesAnExistingFile() throws IOException {
    String location = BUCKET + "/db/table/metadata/v1.json";
    try (PositionOutputStream out = fileIO.newOutputFile(location).create()) {
      out.write(new byte[] {1});
    }

    assertThatThrownBy(() -> fileIO.newOutputFile(location).create())
        .isInstanceOf(AlreadyExistsException.class);

    // createOrOverwrite replaces the content.
    try (PositionOutputStream out = fileIO.newOutputFile(location).createOrOverwrite()) {
      out.write("22".getBytes(StandardCharsets.UTF_8));
    }
    assertThat(fileIO.newInputFile(location).getLength()).isEqualTo(2);
  }

  @Test
  void listsAndDeletesAPrefix() throws IOException {
    for (String name : List.of("a.json", "b.json", "nested/c.json")) {
      try (PositionOutputStream out =
          fileIO.newOutputFile(BUCKET + "/db/table/metadata/" + name).create()) {
        out.write(new byte[] {1, 2});
      }
    }

    List<String> locations = new ArrayList<>();
    for (FileInfo file : fileIO.listPrefix(BUCKET + "/db/table/metadata/")) {
      locations.add(file.location());
      assertThat(file.size()).isEqualTo(2);
    }
    assertThat(locations)
        .containsExactlyInAnyOrder(
            BUCKET + "/db/table/metadata/a.json",
            BUCKET + "/db/table/metadata/b.json",
            BUCKET + "/db/table/metadata/nested/c.json");

    fileIO.deletePrefix(BUCKET + "/db/table/metadata/");

    assertThat(fileIO.listPrefix(BUCKET + "/db/table/metadata/")).isEmpty();
  }

  @Test
  void refusesLocationsThatAreNotBuckets() {
    assertThatThrownBy(() -> fileIO.newInputFile("s3://bucket/key"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> fileIO.newInputFile("hf://buckets/my-org"))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> fileIO.newInputFile("hf://models/my-org/my-model"))
        .isInstanceOf(IllegalArgumentException.class);
  }

  private static StorageCredential credential(String prefix, String token) {
    return StorageCredential.create(prefix, Map.of("hf.token", token));
  }
}
