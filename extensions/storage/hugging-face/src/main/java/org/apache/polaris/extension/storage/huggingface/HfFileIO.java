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

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.io.StorageCredential;
import org.apache.iceberg.io.SupportsPrefixOperations;
import org.apache.iceberg.io.SupportsStorageCredentials;
import org.apache.opendal.Entry;
import org.apache.opendal.ListOptions;
import org.apache.opendal.Metadata;
import org.apache.opendal.OpenDALException;
import org.apache.opendal.Operator;
import org.apache.opendal.OperatorInputStream;
import org.apache.opendal.OperatorOutputStream;
import org.apache.opendal.ReadOptions;
import org.apache.polaris.core.storage.StorageAccessProperty;
import org.apache.polaris.core.storage.hf.HfLocation;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * An Iceberg {@link FileIO} for Hugging Face buckets, addressed as {@code
 * hf://buckets/<namespace>/<bucket>/<path>}.
 *
 * <p>Every read and write goes through the OpenDAL {@code hf} service, which speaks the Hub API and
 * uses Xet where the Hub offers it. The service is configured with {@code repo_type=bucket} and
 * {@code repo_id=<namespace>/<bucket>}, so one {@link Operator} serves one bucket; this class keeps
 * one per bucket and closes them in {@link #close()}.
 *
 * <p>Vanilla Iceberg has no {@code hf} scheme: {@code ResolvingFileIO} maps only the object-store
 * schemes it knows and falls back to {@code HadoopFileIO} otherwise, and {@code S3FileIO} treats
 * the URI authority as the bucket, which would make {@code buckets} the bucket. An engine therefore
 * needs this class, set through {@code io-impl}. Polaris vends that property with the table
 * configuration (see {@link HfCredentialsStorageIntegration}), and sets it for the FileIO it uses
 * itself.
 *
 * <p>The credential arrives from the two places Iceberg offers: {@link #initialize(Map) initialize}
 * for a FileIO the server configures from a {@code StorageAccessConfig} properties map, and {@link
 * #setCredentials(List)} for a FileIO a REST client builds from the credentials of a load-table
 * response. Both are honored; a credential carrying a prefix applies to the locations under it, and
 * the longest matching prefix wins.
 *
 * <p>The class is {@link java.io.Serializable}, as {@link FileIO} requires. Operators are not, so
 * they are transient and re-created on the first use after deserialization.
 */
public class HfFileIO implements FileIO, SupportsPrefixOperations, SupportsStorageCredentials {

  private static final Logger LOGGER = LoggerFactory.getLogger(HfFileIO.class);

  private static final String TOKEN_PROPERTY = StorageAccessProperty.HF_TOKEN.getPropertyName();
  private static final String ENDPOINT_PROPERTY =
      StorageAccessProperty.HF_ENDPOINT.getPropertyName();

  /**
   * OpenDAL {@code hf} configuration keys, as the service names them. {@code repo_type} is required
   * and must be explicit: the service refuses a config without it since it also serves repositories
   * of other types.
   */
  private static final String REPO_TYPE = "repo_type";

  private static final String REPO_ID = "repo_id";
  private static final String TOKEN = "token";
  private static final String ENDPOINT = "endpoint";

  /**
   * {@code xet} or {@code http}. Unset lets the service decide from the environment, which is the
   * behavior a deployment wants; the property exists so a test or an operator can force one path.
   */
  private static final String DOWNLOAD_MODE = "download_mode";

  /** {@code bucket} is the only {@code repo_type} an Iceberg catalog can use. */
  private static final String REPO_TYPE_BUCKET = "bucket";

  /** A credential's location prefix and the token that applies under it. */
  private record PrefixToken(String prefix, String token) {}

  /** An operator plus the token it was built with, so a rotated token replaces it. */
  private static final class Bucket implements Closeable {
    private final String token;
    private final Operator operator;

    private Bucket(@Nullable String token, Operator operator) {
      this.token = token;
      this.operator = operator;
    }

    private boolean matches(@Nullable String candidate) {
      return Objects.equals(token, candidate);
    }

    @Override
    public void close() {
      operator.close();
    }
  }

  private String token;
  private String endpoint;
  private String downloadMode;
  private List<PrefixToken> prefixTokens = List.of();

  private transient HfOperatorFactory operatorFactory;

  /** The operator that serves each bucket with the credential in use. */
  private transient Map<String, Bucket> buckets;

  /**
   * Operators a credential change replaced. They are closed with this FileIO and not before,
   * because a stream a caller still holds reads through the operator it opened.
   */
  private transient List<Bucket> retired;

  public HfFileIO() {}

  /**
   * For tests: run against an operator other than the Hub, for example OpenDAL's {@code memory}.
   */
  HfFileIO(HfOperatorFactory operatorFactory, Map<String, String> properties) {
    this.operatorFactory = operatorFactory;
    initialize(properties);
  }

  @Override
  public void initialize(Map<String, String> properties) {
    this.token = blankToNull(properties.get(TOKEN_PROPERTY));
    this.endpoint = blankToNull(properties.get(ENDPOINT_PROPERTY));
    this.downloadMode = blankToNull(properties.get(DOWNLOAD_MODE));
  }

  /**
   * Adopts the credentials of a load-table response. Each entry's config carries {@code hf.token},
   * and its prefix is the location the token applies to. A credential without a token, such as one
   * for another storage type, is ignored.
   */
  @Override
  public void setCredentials(@NonNull List<StorageCredential> credentials) {
    List<PrefixToken> resolved = new ArrayList<>(credentials.size());
    for (StorageCredential credential : credentials) {
      String credentialToken = blankToNull(credential.config().get(TOKEN_PROPERTY));
      if (credentialToken == null) {
        continue;
      }
      resolved.add(new PrefixToken(credential.prefix(), credentialToken));
      String credentialEndpoint = blankToNull(credential.config().get(ENDPOINT_PROPERTY));
      if (credentialEndpoint != null) {
        this.endpoint = credentialEndpoint;
      }
    }
    // Longest prefix first, so the most specific credential wins.
    resolved.sort(
        Comparator.comparingInt((PrefixToken entry) -> entry.prefix().length()).reversed());
    this.prefixTokens = List.copyOf(resolved);
    // A refreshed credential replaces every operator, and a stream a caller holds may still be
    // reading through one of them, so retire them rather than close them.
    retireBuckets();
  }

  /**
   * Moves every current operator to the retired list, so the next access builds one with the
   * credential in force. The retired ones are closed with this FileIO.
   */
  private synchronized void retireBuckets() {
    if (buckets == null || buckets.isEmpty()) {
      return;
    }
    if (retired == null) {
      retired = new ArrayList<>();
    }
    retired.addAll(buckets.values());
    buckets.clear();
  }

  @Override
  public List<StorageCredential> credentials() {
    return List.of();
  }

  @Override
  public InputFile newInputFile(String location) {
    return new HfInputFile(target(location));
  }

  @Override
  public OutputFile newOutputFile(String location) {
    return new HfOutputFile(target(location));
  }

  @Override
  public void deleteFile(String location) {
    Target target = target(location);
    try {
      target.operator().delete(target.path());
    } catch (OpenDALException e) {
      if (e.getCode() == OpenDALException.Code.NotFound) {
        throw new NotFoundException("Cannot delete file, does not exist: %s", location);
      }
      throw translate("delete " + location, e);
    }
  }

  @Override
  public void deletePrefix(String location) {
    Target target = target(location);
    try {
      target.operator().removeAll(target.path());
    } catch (OpenDALException e) {
      if (e.getCode() != OpenDALException.Code.NotFound) {
        throw translate("delete prefix " + location, e);
      }
    }
  }

  @Override
  public Iterable<FileInfo> listPrefix(String location) {
    Target target = target(location);
    List<Entry> entries;
    try {
      entries =
          target.operator().list(target.path(), ListOptions.builder().recursive(true).build());
    } catch (OpenDALException e) {
      if (e.getCode() == OpenDALException.Code.NotFound) {
        return List.of();
      }
      throw translate("list " + location, e);
    }
    List<FileInfo> files = new ArrayList<>(entries.size());
    for (Entry entry : entries) {
      if (!entry.metadata.isFile()) {
        continue;
      }
      String path = entry.path.startsWith("/") ? entry.path.substring(1) : entry.path;
      long lastModified =
          entry.metadata.lastModified == null ? 0L : entry.metadata.lastModified.toEpochMilli();
      files.add(
          new FileInfo(
              "hf://" + HfLocation.BUCKETS_AUTHORITY + "/" + target.repoId() + "/" + path,
              entry.metadata.contentLength,
              lastModified));
    }
    return files;
  }

  @Override
  public void close() {
    closeBuckets();
  }

  private synchronized void closeBuckets() {
    if (buckets == null) {
      return;
    }
    buckets.values().forEach(Bucket::close);
    buckets.clear();
    if (retired != null) {
      retired.forEach(Bucket::close);
      retired.clear();
    }
  }

  // ---------------------------------------------------------------- location handling

  /** A bucket location split into the operator that serves it and the path inside the bucket. */
  private record Target(String location, String repoId, Operator operator, String path) {}

  private Target target(String location) {
    HfLocation parsed = new HfLocation(location);
    String repoId = parsed.repoId();
    if (repoId == null) {
      throw new IllegalArgumentException(
          "Not a Hugging Face bucket location: "
              + location
              + ", expected hf://buckets/<namespace>/<bucket>[/<path>]");
    }
    String locationToken = tokenFor(location);
    return new Target(location, repoId, operator(repoId, locationToken), parsed.path());
  }

  /**
   * The token of the longest credential prefix that covers the location, else the default token.
   */
  private @Nullable String tokenFor(String location) {
    for (PrefixToken entry : prefixTokens) {
      if (covers(entry.prefix(), location)) {
        return entry.token();
      }
    }
    return token;
  }

  private static boolean covers(String prefix, String location) {
    if (location.equals(prefix)) {
      return true;
    }
    return location.startsWith(prefix.endsWith("/") ? prefix : prefix + "/");
  }

  private synchronized Operator operator(String repoId, @Nullable String locationToken) {
    if (buckets == null) {
      buckets = new HashMap<>();
    }
    Bucket existing = buckets.get(repoId);
    if (existing != null && existing.matches(locationToken)) {
      return existing.operator;
    }
    if (existing != null) {
      // The token was rotated or dropped, so the operator in use would keep sending the old one.
      // Retire it rather than close it: a stream opened through it may still be in flight.
      buckets.remove(repoId);
      if (retired == null) {
        retired = new ArrayList<>();
      }
      retired.add(existing);
    }
    Bucket created = new Bucket(locationToken, createOperator(repoId, locationToken));
    buckets.put(repoId, created);
    return created.operator;
  }

  private Operator createOperator(String repoId, @Nullable String locationToken) {
    Map<String, String> config = new HashMap<>();
    config.put(REPO_TYPE, REPO_TYPE_BUCKET);
    config.put(REPO_ID, repoId);
    if (locationToken != null) {
      config.put(TOKEN, locationToken);
    }
    if (endpoint != null) {
      config.put(ENDPOINT, endpoint);
    }
    if (downloadMode != null) {
      config.put(DOWNLOAD_MODE, downloadMode);
    }
    LOGGER.debug(
        "Creating OpenDAL operator: repoType={} repoId={} token={} endpoint={}",
        REPO_TYPE_BUCKET,
        repoId,
        locationToken == null ? "absent" : "present",
        endpoint == null ? "default" : endpoint);
    return factory().create(config);
  }

  private HfOperatorFactory factory() {
    if (operatorFactory == null) {
      operatorFactory = HfOperatorFactory.opendal();
    }
    return operatorFactory;
  }

  private static @Nullable String blankToNull(@Nullable String value) {
    return value == null || value.isBlank() ? null : value;
  }

  private static RuntimeException translate(String action, OpenDALException e) {
    if (e.getCode() == OpenDALException.Code.NotFound) {
      return new NotFoundException("Cannot %s: does not exist", action);
    }
    if (e.getCode() == OpenDALException.Code.PermissionDenied) {
      return new ForbiddenException("Cannot %s: forbidden", action);
    }
    return new RuntimeIOException(new IOException("Cannot " + action, e));
  }

  // ---------------------------------------------------------------- InputFile

  private static final class HfInputFile implements InputFile {
    private final Target target;

    private HfInputFile(Target target) {
      this.target = target;
    }

    @Override
    public long getLength() {
      try {
        return stat(target).contentLength;
      } catch (OpenDALException e) {
        throw translate("stat " + target.location(), e);
      }
    }

    @Override
    public SeekableInputStream newStream() {
      return new HfSeekableInputStream(target);
    }

    @Override
    public String location() {
      return target.location();
    }

    @Override
    public boolean exists() {
      try {
        stat(target);
        return true;
      } catch (OpenDALException e) {
        if (e.getCode() == OpenDALException.Code.NotFound) {
          return false;
        }
        throw translate("stat " + target.location(), e);
      }
    }

    @Override
    public String toString() {
      return target.location();
    }
  }

  private static Metadata stat(Target target) {
    return target.operator().stat(target.path());
  }

  /**
   * A seekable view of one object. The Hub serves ranged reads, so a seek closes the current stream
   * and opens a new one at the target offset instead of draining the skipped bytes.
   */
  private static final class HfSeekableInputStream extends SeekableInputStream {
    private final Target target;
    private @Nullable OperatorInputStream stream;
    private long position;

    private HfSeekableInputStream(Target target) {
      this.target = target;
    }

    @Override
    public long getPos() {
      return position;
    }

    @Override
    public void seek(long newPos) {
      if (newPos < 0) {
        throw new IllegalArgumentException("Cannot seek to a negative position: " + newPos);
      }
      closeStream();
      position = newPos;
    }

    private OperatorInputStream stream() {
      if (stream == null) {
        ReadOptions options = ReadOptions.builder().offset(position).build();
        stream = target.operator().createInputStream(target.path(), options);
      }
      return stream;
    }

    @Override
    public int read() throws IOException {
      int value = stream().read();
      if (value >= 0) {
        position++;
      }
      return value;
    }

    @Override
    public int read(byte[] bytes, int offset, int length) throws IOException {
      int read = stream().read(bytes, offset, length);
      if (read > 0) {
        position += read;
      }
      return read;
    }

    @Override
    public void close() throws IOException {
      closeStream();
    }

    private void closeStream() {
      if (stream != null) {
        stream.close();
        stream = null;
      }
    }
  }

  // ---------------------------------------------------------------- OutputFile

  private static final class HfOutputFile implements OutputFile {
    private final Target target;

    private HfOutputFile(Target target) {
      this.target = target;
    }

    @Override
    public PositionOutputStream create() {
      if (new HfInputFile(target).exists()) {
        throw new AlreadyExistsException("Already exists: %s", target.location());
      }
      // The existence check and the write are not atomic: the Hub offers no conditional write this
      // class could use. Iceberg writes each file at a fresh commit path, so a created file that is
      // already there means a retried commit, which the check catches.
      return new HfPositionOutputStream(target);
    }

    @Override
    public PositionOutputStream createOrOverwrite() {
      return new HfPositionOutputStream(target);
    }

    @Override
    public String location() {
      return target.location();
    }

    @Override
    public InputFile toInputFile() {
      return new HfInputFile(target);
    }

    @Override
    public String toString() {
      return target.location();
    }
  }

  /**
   * A counting wrapper around the OpenDAL writer. The writer publishes the object when it closes,
   * so a failure closes it without committing.
   */
  private static final class HfPositionOutputStream extends PositionOutputStream {
    private final OperatorOutputStream delegate;
    private long position;

    private HfPositionOutputStream(Target target) {
      this.delegate = target.operator().createOutputStream(target.path());
    }

    @Override
    public long getPos() {
      return position;
    }

    @Override
    public void write(int value) throws IOException {
      delegate.write(value);
      position++;
    }

    @Override
    public void write(byte[] bytes, int offset, int length) throws IOException {
      delegate.write(bytes, offset, length);
      position += length;
    }

    @Override
    public void flush() throws IOException {
      delegate.flush();
    }

    @Override
    public void close() throws IOException {
      delegate.close();
    }
  }
}
