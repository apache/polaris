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
package org.apache.polaris.storage.files.impl;

import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;
import java.util.function.Supplier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.apache.iceberg.io.BulkDeletionFailureException;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.io.SupportsBulkOperations;
import org.apache.iceberg.io.SupportsPrefixOperations;

/**
 * In-memory {@link org.apache.iceberg.io.FileIO} implementing prefix and bulk operations, for
 * deterministic tests of the file operations without an object store.
 *
 * <p>Object contents can be stored or generated on demand, the latter allows large synthetic tables
 * without keeping their contents on heap. Reads and deletes can be made to fail for specific
 * locations, all operations are counted.
 */
public class SyntheticFileIO implements SupportsPrefixOperations, SupportsBulkOperations {

  private record StoredObject(Supplier<byte[]> contents, long size, long createdAtMillis) {}

  private final ConcurrentSkipListMap<String, StoredObject> objects = new ConcurrentSkipListMap<>();
  private final Set<String> deleted = ConcurrentHashMap.newKeySet();
  private final List<Integer> bulkDeleteSizes = new ArrayList<>();

  private volatile Predicate<String> failReads = location -> false;
  private volatile Predicate<String> failDeletes = location -> false;
  private volatile long createdAtMillis = 1L;
  private volatile boolean relativeListings;

  private final AtomicLong inputStreamsOpened = new AtomicLong();
  private final AtomicLong readAttempts = new AtomicLong();
  private final AtomicLong existsChecks = new AtomicLong();
  private final AtomicLong listedFiles = new AtomicLong();

  /** Store an object with the given contents. */
  public void put(String location, byte[] contents) {
    objects.put(location, new StoredObject(() -> contents, contents.length, createdAtMillis));
  }

  /**
   * Store an object whose contents are generated on each read, the given size is only reported via
   * {@link #listPrefix(String)}.
   */
  public void putGenerated(String location, long size, Supplier<byte[]> contents) {
    objects.put(location, new StoredObject(contents, size, createdAtMillis));
  }

  /** Reads of locations matching the given predicate fail with a {@link RuntimeIOException}. */
  public void failReads(Predicate<String> failReads) {
    this.failReads = failReads;
  }

  /**
   * Deletes of locations matching the given predicate fail, bulk deletes report those via a {@link
   * BulkDeletionFailureException}.
   */
  public void failDeletes(Predicate<String> failDeletes) {
    this.failDeletes = failDeletes;
  }

  /**
   * Whether {@link #listPrefix(String)} returns locations relative to the root of the bucket or
   * container, like {@code ADLSFileIO}, instead of absolute locations.
   */
  public void relativeListings(boolean relativeListings) {
    this.relativeListings = relativeListings;
  }

  /** The created-at timestamp for objects stored after this call. */
  public void createdAtMillis(long createdAtMillis) {
    this.createdAtMillis = createdAtMillis;
  }

  public boolean exists(String location) {
    return objects.containsKey(location);
  }

  public Set<String> locations() {
    return Set.copyOf(objects.keySet());
  }

  /** All locations passed to a successful delete, including non-existing ones. */
  public Set<String> deletedLocations() {
    return Set.copyOf(deleted);
  }

  /** Sizes of the individual {@link #deleteFiles(Iterable)} invocations, in invocation order. */
  public synchronized List<Integer> bulkDeleteSizes() {
    return List.copyOf(bulkDeleteSizes);
  }

  public long inputStreamsOpened() {
    return inputStreamsOpened.get();
  }

  /** Number of {@link InputFile#newStream()} invocations, including failed ones. */
  public long readAttempts() {
    return readAttempts.get();
  }

  /** Number of {@link InputFile#exists()} invocations. */
  public long existsChecks() {
    return existsChecks.get();
  }

  /** Number of elements consumed from the iterables returned by {@link #listPrefix(String)}. */
  public long listedFiles() {
    return listedFiles.get();
  }

  @Override
  public InputFile newInputFile(String location) {
    return new SyntheticInputFile(location);
  }

  @Override
  public OutputFile newOutputFile(String location) {
    return new SyntheticOutputFile(location);
  }

  @Override
  public void deleteFile(String location) {
    if (failDeletes.test(location)) {
      throw new RuntimeIOException("Injected delete failure for %s", location);
    }
    objects.remove(location);
    deleted.add(location);
  }

  @Override
  public void deleteFiles(Iterable<String> pathsToDelete) throws BulkDeletionFailureException {
    var size = 0;
    var failed = 0;
    for (var location : pathsToDelete) {
      size++;
      try {
        deleteFile(location);
      } catch (RuntimeIOException e) {
        failed++;
      }
    }
    synchronized (this) {
      bulkDeleteSizes.add(size);
    }
    if (failed > 0) {
      throw new BulkDeletionFailureException(failed);
    }
  }

  @Override
  public Iterable<FileInfo> listPrefix(String prefix) {
    return () ->
        objects.tailMap(prefix, true).entrySet().stream()
            .takeWhile(e -> e.getKey().startsWith(prefix))
            .peek(e -> listedFiles.incrementAndGet())
            .map(e ->
                new FileInfo(
                    relativeListings ? URI.create(e.getKey()).getPath().substring(1) : e.getKey(),
                    e.getValue().size(),
                    e.getValue().createdAtMillis()))
            .iterator();
  }

  @Override
  public void deletePrefix(String prefix) {
    for (var fileInfo : listPrefix(prefix)) {
      deleteFile(fileInfo.location());
    }
  }

  @Override
  public Map<String, String> properties() {
    return Map.of();
  }

  private final class SyntheticInputFile implements InputFile {
    private final String location;

    SyntheticInputFile(String location) {
      this.location = location;
    }

    private InputFile delegate() {
      if (failReads.test(location)) {
        throw new RuntimeIOException("Injected read failure for %s", location);
      }
      var object = objects.get(location);
      if (object == null) {
        throw new NotFoundException("No such file: %s", location);
      }
      return new InMemoryInputFile(location, object.contents().get());
    }

    @Override
    public long getLength() {
      return delegate().getLength();
    }

    @Override
    public SeekableInputStream newStream() {
      readAttempts.incrementAndGet();
      var stream = delegate().newStream();
      inputStreamsOpened.incrementAndGet();
      return stream;
    }

    @Override
    public String location() {
      return location;
    }

    @Override
    public boolean exists() {
      existsChecks.incrementAndGet();
      if (failReads.test(location)) {
        throw new RuntimeIOException("Injected exists failure for %s", location);
      }
      return objects.containsKey(location);
    }
  }

  private final class SyntheticOutputFile implements OutputFile {
    private final String location;

    SyntheticOutputFile(String location) {
      this.location = location;
    }

    @Override
    public PositionOutputStream create() {
      if (objects.containsKey(location)) {
        throw new AlreadyExistsException("File already exists: %s", location);
      }
      return createOrOverwrite();
    }

    @Override
    public PositionOutputStream createOrOverwrite() {
      var output = new ByteArrayOutputStream();
      return new PositionOutputStream() {
        @Override
        public long getPos() {
          return output.size();
        }

        @Override
        public void write(int b) {
          output.write(b);
        }

        @Override
        public void write(byte[] b, int off, int len) {
          output.write(b, off, len);
        }

        @Override
        public void close() {
          put(location, output.toByteArray());
        }
      };
    }

    @Override
    public String location() {
      return location;
    }

    @Override
    public InputFile toInputFile() {
      return new SyntheticInputFile(location);
    }
  }
}
