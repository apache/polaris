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
package org.apache.polaris.core.storage.hf;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.apache.polaris.core.storage.StorageLocation;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class HfLocationTest {

  @Test
  void parsesNamespaceBucketAndPath() {
    HfLocation location = new HfLocation("hf://buckets/my-org/my-bucket/db/table/metadata/v1.json");

    assertThat(location.namespace()).isEqualTo("my-org");
    assertThat(location.bucket()).isEqualTo("my-bucket");
    assertThat(location.repoId()).isEqualTo("my-org/my-bucket");
    assertThat(location.path()).isEqualTo("db/table/metadata/v1.json");
    assertThat(location.isBucketLocation()).isTrue();
    assertThat(location.withoutScheme())
        .isEqualTo("//buckets/my-org/my-bucket/db/table/metadata/v1.json");
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "hf://buckets/my-org/my-bucket",
        "hf://buckets/my-org/my-bucket/",
        "hf://buckets/my-org/my-bucket/db/",
      })
  void bucketRootsAreBucketLocations(String location) {
    assertThat(new HfLocation(location).isBucketLocation()).isTrue();
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "hf://buckets/my-org",
        "hf://buckets/my-org/",
        "hf://buckets//",
      })
  void aNamespaceIsNotABucket(String location) {
    HfLocation parsed = new HfLocation(location);

    assertThat(parsed.isBucketLocation()).isFalse();
    assertThat(parsed.repoId()).isNull();
  }

  /** The Hub serves models, datasets and spaces at these authorities; a catalog location is not. */
  @ParameterizedTest
  @ValueSource(
      strings = {
        "hf://models/my-org/my-model",
        "hf://datasets/my-org/my-dataset",
        "hf://spaces/my-org/my-space",
      })
  void otherAuthoritiesAreRefused(String location) {
    assertThatThrownBy(() -> new HfLocation(location))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("hf://buckets/<namespace>/<bucket>");
    assertThat(HfLocation.isHfBucketLocation(location)).isFalse();
  }

  @ParameterizedTest
  @ValueSource(strings = {"s3://bucket/key", "gs://bucket/key", "hf:/buckets/a/b", "buckets/a/b"})
  void nonHfLocationsAreNotHfLocations(String location) {
    assertThat(HfLocation.isHfLocation(location)).isFalse();
    assertThat(HfLocation.isHfBucketLocation(location)).isFalse();
  }

  @Test
  void dispatchThroughStorageLocation() {
    assertThat(StorageLocation.of("hf://buckets/a/b/key")).isInstanceOf(HfLocation.class);
    // A location this class refuses stays a plain StorageLocation, so an unrelated path is not
    // turned into an error.
    assertThat(StorageLocation.of("hf://models/a/b")).isNotInstanceOf(HfLocation.class);
  }

  @Test
  void containmentStopsAtSegmentBoundaries() {
    HfLocation bucket = new HfLocation("hf://buckets/my-org/my-bucket/");

    assertThat(new HfLocation("hf://buckets/my-org/my-bucket/db/t").isChildOf(bucket)).isTrue();
    assertThat(new HfLocation("hf://buckets/my-org/my-bucket").isChildOf(bucket)).isTrue();
    // A bucket name that merely starts with the same characters is a different bucket.
    assertThat(new HfLocation("hf://buckets/my-org/my-bucket2/db").isChildOf(bucket)).isFalse();
    // A namespace that merely starts with the same characters is a different namespace.
    assertThat(new HfLocation("hf://buckets/my-org2/my-bucket/db").isChildOf(bucket)).isFalse();
  }

  @Test
  void schemeCaseDoesNotMatter() {
    assertThat(new HfLocation("HF://buckets/a/b/k"))
        .isEqualTo(new HfLocation("hf://buckets/a/b/k"))
        .hasSameHashCodeAs(new HfLocation("hf://buckets/a/b/k"));
  }
}
