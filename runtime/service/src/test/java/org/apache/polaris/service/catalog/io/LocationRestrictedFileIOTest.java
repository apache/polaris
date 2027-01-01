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
package org.apache.polaris.service.catalog.io;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Set;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class LocationRestrictedFileIOTest {

  private final InMemoryFileIO delegate = new InMemoryFileIO();
  private final LocationRestrictedFileIO fileIO =
      new LocationRestrictedFileIO(
          delegate,
          Set.of(
              "s3://bucket/ns/tbl",
              "s3://other-bucket/metadata/",
              "abfss://container@account.dfs.core.windows.net/ns/tbl",
              "file:///warehouse/ns/tbl"));

  @ParameterizedTest
  @ValueSource(
      strings = {
        "s3://bucket/ns/tbl/metadata/m1.avro",
        "s3://bucket/ns/tbl/data/a..b.avro",
        "s3://other-bucket/metadata/m1.avro",
        "s3a://bucket/ns/tbl/metadata/m1.avro",
        "abfss://container@account.dfs.core.windows.net/ns/tbl/metadata/m1.avro",
        "file:/warehouse/ns/tbl/metadata/m1.avro"
      })
  void readsFilesInLocations(String path) {
    delegate.addFile(path, new byte[] {1, 2});

    assertThat(fileIO.newInputFile(path).getLength()).isEqualTo(2);
    assertThat(fileIO.newInputFile(path, 2).getLength()).isEqualTo(2);
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "s3://bucket/ns/tbl2/metadata/m1.avro",
        "s3://bucket/ns/m1.avro",
        "s3://bucket2/ns/tbl/metadata/m1.avro",
        "s3://bucket/ns/tbl/../tbl2/m1.avro",
        "s3://bucket/ns/tbl/..",
        "gs://bucket/ns/tbl/metadata/m1.avro",
        "file:///bucket/ns/tbl/metadata/m1.avro",
        "abfss://container@account2.dfs.core.windows.net/ns/tbl/metadata/m1.avro",
        "abfss://container@account.example.org/ns/tbl/metadata/m1.avro"
      })
  void rejectsFilesOutsideOfLocations(String path) {
    delegate.addFile(path, new byte[] {1, 2});

    assertThatThrownBy(() -> fileIO.newInputFile(path))
        .isInstanceOf(ForbiddenException.class)
        .hasMessageContaining(path);
    assertThatThrownBy(() -> fileIO.newInputFile(path, 2)).isInstanceOf(ForbiddenException.class);
  }

  @Test
  void isReadOnly() {
    String path = "s3://bucket/ns/tbl/metadata/m1.avro";
    assertThatThrownBy(() -> fileIO.newOutputFile(path))
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> fileIO.deleteFile(path))
        .isInstanceOf(UnsupportedOperationException.class);
  }
}
