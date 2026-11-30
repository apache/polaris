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

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.polaris.core.storage.StorageLocation;
import org.apache.polaris.core.storage.StorageUri;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

/**
 * A Hugging Face bucket location of the form {@code hf://buckets/<namespace>/<bucket>/<path>}.
 *
 * <p>Unlike {@code s3://}, the two segments after the {@code buckets} authority identify the
 * bucket: the namespace (a user or an organization) and the bucket name. A Hugging Face backend
 * therefore needs both to address one bucket, which is why {@link #repoId()} returns {@code
 * <namespace>/<bucket>} and neither segment may be empty.
 */
public class HfLocation extends StorageLocation {

  /**
   * The only supported authority. {@code hf://models/...} and {@code hf://datasets/...} are not
   * catalog locations.
   */
  public static final String BUCKETS_AUTHORITY = "buckets";

  private static final Pattern URI_PATTERN =
      Pattern.compile("^(hf):(//.*)$", Pattern.CASE_INSENSITIVE);

  private final String scheme;
  private final String locationWithoutScheme;
  private final @Nullable String namespace;
  private final @Nullable String bucket;
  private final String path;

  public HfLocation(@NonNull String location) {
    super(location);
    Matcher matcher = URI_PATTERN.matcher(location);
    if (!matcher.matches()) {
      throw new IllegalArgumentException("Invalid Hugging Face location uri " + location);
    }
    this.scheme = matcher.group(1);
    this.locationWithoutScheme = matcher.group(2);

    StorageUri uri = StorageUri.parse(location);
    if (!BUCKETS_AUTHORITY.equalsIgnoreCase(uri.authority())) {
      throw new IllegalArgumentException(
          "Invalid Hugging Face location uri "
              + location
              + ", expected hf://"
              + BUCKETS_AUTHORITY
              + "/<namespace>/<bucket>[/<path>]");
    }
    List<String> segments = segments(uri.rawPath());
    this.namespace = segments.isEmpty() ? null : segments.get(0);
    this.bucket = segments.size() < 2 ? null : segments.get(1);
    this.path = segments.size() < 2 ? "" : String.join("/", segments.subList(2, segments.size()));
  }

  public static boolean isHfLocation(@Nullable String location) {
    if (location == null) {
      return false;
    }
    return URI_PATTERN.matcher(location).matches();
  }

  /**
   * Whether the location is a well-formed Hugging Face bucket location, that is {@code
   * hf://buckets/<namespace>/<bucket>[/<path>]}. This never throws, so callers that dispatch on an
   * arbitrary location can use it instead of catching an {@link IllegalArgumentException}.
   */
  public static boolean isHfBucketLocation(@Nullable String location) {
    if (!isHfLocation(location)) {
      return false;
    }
    try {
      return new HfLocation(location).isBucketLocation();
    } catch (IllegalArgumentException e) {
      return false;
    }
  }

  /** The path segments after the {@code buckets} authority, empty segments dropped. */
  private static List<String> segments(String rawPath) {
    List<String> segments = new ArrayList<>();
    for (String segment : rawPath.split("/")) {
      if (!segment.isEmpty()) {
        segments.add(segment);
      }
    }
    return List.copyOf(segments);
  }

  /** The namespace (user or organization) of the bucket, or {@code null} for a malformed uri. */
  public @Nullable String namespace() {
    return namespace;
  }

  /** The bucket name, or {@code null} for a malformed uri. */
  public @Nullable String bucket() {
    return bucket;
  }

  /** The {@code <namespace>/<bucket>} pair that addresses one Hugging Face bucket. */
  public @Nullable String repoId() {
    return namespace == null || bucket == null ? null : namespace + "/" + bucket;
  }

  /** The object path inside the bucket, without a leading or trailing slash. */
  public String path() {
    return path;
  }

  public String getScheme() {
    return scheme;
  }

  @Override
  public String withoutScheme() {
    return locationWithoutScheme;
  }

  @Override
  public int hashCode() {
    return withoutScheme().hashCode();
  }

  /**
   * Two Hugging Face locations are the same when their scheme-less part is the same, so a
   * differently cased scheme does not make a new location.
   */
  @Override
  public boolean equals(Object obj) {
    if (obj instanceof HfLocation that) {
      return withoutScheme().equals(that.withoutScheme());
    }
    return false;
  }

  @Override
  public boolean isChildOf(StorageLocation potentialParent) {
    if (potentialParent instanceof HfLocation that) {
      return ensureTrailingSlash(withoutScheme())
          .startsWith(ensureTrailingSlash(that.withoutScheme()));
    }
    return false;
  }

  /**
   * Whether this location addresses a bucket, that is whether it has a namespace and a bucket name.
   * A location such as {@code hf://buckets/<namespace>} addresses a namespace, not a bucket.
   */
  public boolean isBucketLocation() {
    return repoId() != null;
  }

  @Override
  public String toString() {
    return "hf://" + withoutScheme();
  }
}
