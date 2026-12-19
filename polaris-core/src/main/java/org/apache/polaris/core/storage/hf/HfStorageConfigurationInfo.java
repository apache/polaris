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

import com.fasterxml.jackson.annotation.JsonTypeName;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import org.apache.polaris.core.storage.PolarisStorageConfigurationInfo;
import org.apache.polaris.immutables.PolarisImmutable;

/**
 * Storage configuration for Hugging Face buckets ({@code hf://buckets/<namespace>/<bucket>/...}).
 *
 * <p>A Hugging Face bucket is addressed by the pair {@code <namespace>/<bucket>}, so a catalog
 * needs no endpoint, region or role: everything else comes from the server configuration of the
 * Hugging Face storage extension. This config therefore carries only the allowed locations and the
 * optional {@code storageName} inherited from {@link PolarisStorageConfigurationInfo}, and never a
 * secret.
 */
@PolarisImmutable
@JsonSerialize(as = ImmutableHfStorageConfigurationInfo.class)
@JsonDeserialize(as = ImmutableHfStorageConfigurationInfo.class)
@tools.jackson.databind.annotation.JsonSerialize(as = ImmutableHfStorageConfigurationInfo.class)
@tools.jackson.databind.annotation.JsonDeserialize(as = ImmutableHfStorageConfigurationInfo.class)
@JsonTypeName("HfStorageConfigurationInfo")
public abstract class HfStorageConfigurationInfo extends PolarisStorageConfigurationInfo {

  /** The {@link org.apache.iceberg.io.FileIO} the Hugging Face storage extension provides. */
  public static final String FILE_IO_IMPL_CLASS_NAME =
      "org.apache.polaris.extension.storage.huggingface.HfFileIO";

  public static ImmutableHfStorageConfigurationInfo.Builder builder() {
    return ImmutableHfStorageConfigurationInfo.builder();
  }

  @Override
  public String getFileIoImplClassName() {
    return FILE_IO_IMPL_CLASS_NAME;
  }

  @Override
  public StorageType getStorageType() {
    return StorageType.HF;
  }

  /**
   * Requires every allowed location to name a bucket: {@code hf://buckets/<namespace>/<bucket>},
   * with an optional path. A prefix check on {@code hf://} alone would accept {@code
   * hf://datasets/...} and {@code hf://models/...}, which are not buckets, and {@code
   * hf://buckets/<namespace>} alone, which names a namespace rather than a bucket.
   */
  @Override
  public void validatePrefixForStorageType(String loc) {
    if (!HfLocation.isHfLocation(loc)) {
      throw new IllegalArgumentException(
          String.format(
              "Location prefix not allowed: '%s', expected prefix: %s",
              loc, String.join(",", getStorageType().getPrefixes())));
    }
    HfLocation location;
    try {
      location = new HfLocation(loc);
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(
          String.format("Invalid Hugging Face bucket location '%s': %s", loc, e.getMessage()), e);
    }
    if (!location.isBucketLocation()) {
      throw new IllegalArgumentException(
          String.format(
              "Invalid Hugging Face bucket location '%s', expected hf://%s/<namespace>/<bucket>"
                  + "[/<path>]",
              loc, HfLocation.BUCKETS_AUTHORITY));
    }
  }
}
