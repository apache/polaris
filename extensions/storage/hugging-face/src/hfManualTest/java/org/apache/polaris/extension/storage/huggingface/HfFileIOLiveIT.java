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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.io.StorageCredential;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

/**
 * The live suite: reads and writes a real Hugging Face bucket through OpenDAL, the way {@link
 * HfFileIO} does in production. It is the only test that proves the {@code hf} service, the bucket
 * addressing and the Xet path work against the Hub.
 *
 * <p>Run it with {@code HF_TOKEN} and {@code HF_BUCKET} ({@code <namespace>/<bucket>}) in the
 * environment, on demand only. Never pass the token through a system property, and never run the
 * suite with {@code --info}, {@code --debug} or {@code --scan}. {@code HF_ENDPOINT} overrides the
 * Hub, for a staging deployment.
 *
 * <p>Every file it writes lives under {@code polaris-live-test/<uuid>/} and is deleted at the end.
 */
@EnabledIfEnvironmentVariable(named = "HF_TOKEN", matches = ".+")
@EnabledIfEnvironmentVariable(named = "HF_BUCKET", matches = ".+/.+")
class HfFileIOLiveIT {

  private static final String RUN = "polaris-live-test/" + UUID.randomUUID() + "/";

  private static HfFileIO fileIO;
  private static String bucket;

  @BeforeAll
  static void setup() {
    bucket = "hf://buckets/" + System.getenv("HF_BUCKET");
    Map<String, String> properties = new HashMap<>();
    properties.put("hf.token", System.getenv("HF_TOKEN"));
    String endpoint = System.getenv("HF_ENDPOINT");
    if (endpoint != null && !endpoint.isBlank()) {
      properties.put("hf.endpoint", endpoint);
    }
    fileIO = new HfFileIO(HfOperatorFactory.opendal(), properties);
  }

  @AfterAll
  static void cleanup() {
    if (fileIO != null) {
      try {
        fileIO.deletePrefix(bucket + "/" + RUN);
      } finally {
        fileIO.close();
      }
    }
  }

  @Test
  void writesReadsSeeksListsAndDeletes() throws IOException {
    String location = bucket + "/" + RUN + "metadata/v1.json";
    byte[] content = "0123456789".getBytes(StandardCharsets.UTF_8);

    OutputFile outputFile = fileIO.newOutputFile(location);
    try (PositionOutputStream out = outputFile.create()) {
      out.write(content);
    }

    InputFile inputFile = outputFile.toInputFile();
    assertThat(inputFile.exists()).isTrue();
    assertThat(inputFile.getLength()).isEqualTo(content.length);

    try (SeekableInputStream in = inputFile.newStream()) {
      byte[] read = new byte[content.length];
      int offset = 0;
      while (offset < read.length) {
        int n = in.read(read, offset, read.length - offset);
        assertThat(n).as("read from %s", location).isNotNegative();
        offset += n;
      }
      assertThat(read).isEqualTo(content);

      in.seek(7);
      assertThat(in.read()).isEqualTo('7');
    }

    // A second file, so the listing has something to return besides the manifest.
    try (PositionOutputStream out =
        fileIO.newOutputFile(bucket + "/" + RUN + "data/a.parquet").create()) {
      out.write(new byte[] {1, 2, 3});
    }

    List<String> locations = new ArrayList<>();
    for (FileInfo file : fileIO.listPrefix(bucket + "/" + RUN)) {
      locations.add(file.location());
    }
    assertThat(locations)
        .containsExactlyInAnyOrder(
            bucket + "/" + RUN + "metadata/v1.json", bucket + "/" + RUN + "data/a.parquet");

    fileIO.deleteFile(location);
    assertThat(inputFile.exists()).isFalse();
  }

  @Test
  void credentialsFromAVendedPrefixAreUsed() throws IOException {
    // The production path on a client: the properties carry the FileIO, and the credential arrives
    // through setCredentials with the table location as its prefix.
    String location = bucket + "/" + RUN + "vended/v1.json";
    HfFileIO vended =
        new HfFileIO(HfOperatorFactory.opendal(), Map.of("hf.token", System.getenv("HF_TOKEN")));
    try {
      vended.setCredentials(
          List.of(
              StorageCredential.create(
                  bucket + "/" + RUN + "vended", Map.of("hf.token", System.getenv("HF_TOKEN")))));
      try (PositionOutputStream out = vended.newOutputFile(location).create()) {
        out.write("vended".getBytes(StandardCharsets.UTF_8));
      }
      assertThat(vended.newInputFile(location).getLength()).isEqualTo("vended".length());
    } finally {
      vended.close();
    }
  }
}
