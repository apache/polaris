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
package org.apache.polaris.core.storage;

import java.net.URI;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.polaris.core.storage.aws.S3Location;
import org.apache.polaris.core.storage.azure.AzureLocation;
import org.apache.polaris.core.storage.hf.HfLocation;
import org.jspecify.annotations.NonNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * An abstraction over a storage location. This type may be used for a generic string-based
 * location, but child classes might be used where behavior specific to a storage provider is
 * needed.
 */
public class StorageLocation {
  private static final Logger LOGGER = LoggerFactory.getLogger(StorageLocation.class);
  private static final Pattern SCHEME_PATTERN = Pattern.compile("^(.+?):(.+)");

  public static final String LOCAL_PATH_PREFIX = "file:///";

  private final String location;

  /** Create a StorageLocation of the appropriate type from a String path */
  public static StorageLocation of(String location) {
    // TODO implement StorageLocation for all supported file systems and add isValidLocation
    if (AzureLocation.isAzureLocation(location)) {
      return new AzureLocation(location);
    } else if (S3Location.isS3Location(location)) {
      return new S3Location(location);
    } else if (HfLocation.isHfBucketLocation(location)) {
      return new HfLocation(location);
    } else {
      return new StorageLocation(location);
    }
  }

  protected StorageLocation(@NonNull String location) {
    if (location == null) {
      this.location = null;
    } else if (location.startsWith("file:/")) {
      this.location = URI.create(location.replaceFirst("file:/+", LOCAL_PATH_PREFIX)).toString();
    } else if (location.startsWith("/")) {
      this.location = URI.create(location.replaceFirst("/+", LOCAL_PATH_PREFIX)).toString();
    } else {
      this.location = location;
    }
  }

  /** If a path doesn't end in `/`, this will add one */
  public static String ensureTrailingSlash(String location) {
    if (location == null || location.endsWith("/")) {
      return location;
    } else {
      return location + "/";
    }
  }

  /**
   * Strips a single leading slash from a path. A {@code null} path is treated as empty. Tolerating
   * an empty/absent path matters for bucket-root locations such as {@code gs://bucket}, whose raw
   * path is empty and would otherwise break an unguarded {@code substring(1)}.
   */
  public static String trimLeadingSlash(String path) {
    if (path == null) {
      return "";
    }
    return path.startsWith("/") ? path.substring(1) : path;
  }

  @Override
  public int hashCode() {
    return location.hashCode();
  }

  /**
   * Checks if two StorageLocations represent the same physical location.
   *
   * <p>Child classes should override this behavior if a check other than basic string-matching
   * should be done.
   */
  @Override
  public boolean equals(Object obj) {
    if (obj instanceof StorageLocation storageLocation) {
      return location.equals(storageLocation.location);
    } else {
      return false;
    }
  }

  @Override
  public String toString() {
    return location;
  }

  /**
   * Returns true if this StorageLocation's location string starts with the other StorageLocation's
   * location string.
   *
   * <p>Child classes should override this behavior if a check other than basic string-matching
   * should be done.
   */
  public boolean isChildOf(StorageLocation potentialParent) {
    if (this.location == null || potentialParent.location == null) {
      return false;
    } else {
      String slashTerminatedLocation = ensureTrailingSlash(this.location);
      String slashTerminatedParentLocation = ensureTrailingSlash(potentialParent.location);
      return slashTerminatedLocation.startsWith(slashTerminatedParentLocation);
    }
  }

  /**
   * Returns true if this StorageLocation and {@code other} represent the same physical location,
   * tolerating the same differences {@link #isChildOf} does, such as a trailing slash.
   *
   * <p>Unlike {@link #equals(Object)}, which compares the raw location strings, this relies on
   * {@link #isChildOf} in both directions, so provider-specific containment rules and
   * trailing-slash normalization apply. Two locations contain each other only when they are the
   * same location.
   */
  public boolean isSameLocation(StorageLocation other) {
    return this.isChildOf(other) && other.isChildOf(this);
  }

  /**
   * Returns the directory that directly contains this location, always ending with {@code /}, or an
   * empty {@code Optional} if this location is already at its root (for example a bucket,
   * container, or {@code file:///}).
   *
   * <p>The root is the {@code scheme://authority/} prefix of the location. A single trailing {@code
   * /} on this location is ignored, so the parent of {@code s3://bucket/a/b/} is {@code
   * s3://bucket/a/}. Only that one slash is ignored: empty path segments are kept, so the parent of
   * {@code s3://bucket/a//} is {@code s3://bucket/a/} and the parent of {@code s3://bucket//} is
   * the bucket root {@code s3://bucket/}.
   *
   * <p>Local paths such as {@code /tmp/a/file} are normalized to {@code file:///tmp/a/file} when
   * the location is created, so they have a parent. Other locations that do not have a {@code
   * scheme://} prefix have no parent.
   *
   * <p>This only uses string operations, so it also works for locations that are not valid {@link
   * URI}s, such as S3 object keys with spaces or other characters {@link URI} rejects.
   */
  public Optional<StorageLocation> parent() {
    if (location == null) {
      return Optional.empty();
    }
    int schemeSeparator = location.indexOf("://");
    if (schemeSeparator < 0) {
      return Optional.empty();
    }
    int rootEnd = location.indexOf('/', schemeSeparator + 3);
    if (rootEnd < 0) {
      return Optional.empty();
    }
    int end = location.endsWith("/") ? location.length() - 1 : location.length();
    int lastSlash = location.lastIndexOf('/', end - 1);
    if (lastSlash < rootEnd) {
      return Optional.empty();
    }
    return Optional.of(StorageLocation.of(location.substring(0, lastSlash + 1)));
  }

  /** Returns a string representation of the location but without a scheme */
  public String withoutScheme() {
    if (location == null) {
      return null;
    }
    Matcher matcher = SCHEME_PATTERN.matcher(location);
    if (matcher.matches()) {
      String locationWithoutScheme = matcher.group(2);
      LOGGER.debug("Extracted {} from location {}", locationWithoutScheme, location);
      return locationWithoutScheme;
    } else {
      LOGGER.debug("Found no scheme in location {}", location);
      return location;
    }
  }
}
