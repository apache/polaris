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
package org.apache.polaris.persistence.nosql.impl.indexes;

import static java.util.concurrent.TimeUnit.MICROSECONDS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.apache.polaris.persistence.nosql.api.index.IndexKey.key;
import static org.apache.polaris.persistence.nosql.api.obj.ObjRef.OBJ_REF_SERIALIZER;
import static org.apache.polaris.persistence.nosql.api.obj.ObjRef.objRef;
import static org.apache.polaris.persistence.nosql.impl.indexes.IndexesInternal.deserializeStoreIndex;
import static org.apache.polaris.persistence.nosql.impl.indexes.IndexesInternal.indexElement;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Random;
import org.apache.polaris.persistence.nosql.api.index.IndexKey;
import org.apache.polaris.persistence.nosql.api.obj.ObjRef;
import org.apache.polaris.persistence.nosql.impl.indexes.IndexesInternal.IndexAccess;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

/**
 * Compares the index format versions and the read-only and mutable index views.
 *
 * <p>Each benchmark constructs a new view of the serialized index, like a request does. For reads,
 * the mutable view of a version 1 index ({@code V1} with {@code mutable=true}) is how all indexes
 * were read before read-only views were added.
 *
 * <p>Run with {@code ./gradlew :polaris-persistence-nosql-impl:jmhJar} and {@code java -jar
 * persistence/nosql/persistence/impl/build/libs/polaris-persistence-nosql-impl-*-jmh.jar
 * IndexFormatBench -prof gc}.
 */
@Warmup(iterations = 3, time = 1000, timeUnit = MILLISECONDS)
@Measurement(iterations = 5, time = 1000, timeUnit = MILLISECONDS)
@Fork(1)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(MICROSECONDS)
public class IndexFormatBench {
  private static final int OPERATIONS = 16;
  private static final int PAGE_SIZE = 100;

  public enum Format {
    V1,
    V2
  }

  @State(Scope.Benchmark)
  public abstract static class Data {
    @Param({"V1", "V2"})
    public Format format;

    /** With 2 namespace levels of 5 folders, the index has 25 times this number of entries. */
    @Param({"25", "100"})
    public int tablesPerNamespace;

    ByteBuffer serialized;
    IndexAccess access;
    IndexKey[] existing;
    IndexKey[] added;
    ObjRef value;

    @Setup
    public void setup() {
      var keys =
          ImmutableRealisticKeySet.builder()
              .namespaceLevels(2)
              .foldersPerLevel(5)
              .tablesPerNamespace(tablesPerNamespace)
              .deterministic(true)
              .build()
              .keys();
      var index = new IndexImpl<>(OBJ_REF_SERIALIZER);
      for (var i = 0; i < keys.size(); i++) {
        index.add(indexElement(keys.get(i), objRef("table", 1000L + i, 1)));
      }
      serialized =
          format == Format.V1 ? index.serialize() : V2IndexWriter.write(index, OBJ_REF_SERIALIZER);
      access = access();

      var random = new Random(42);
      var shuffled = new ArrayList<>(keys);
      Collections.shuffle(shuffled, random);
      existing = shuffled.toArray(new IndexKey[0]);
      added = new IndexKey[OPERATIONS];
      for (var i = 0; i < OPERATIONS; i++) {
        added[i] = key(existing[i].toString() + "-added");
      }
      value = objRef("table", 1, 1);
    }

    abstract IndexAccess access();

    IndexSpi<ObjRef> view() {
      return deserializeStoreIndex(serialized.duplicate(), OBJ_REF_SERIALIZER, access);
    }
  }

  @State(Scope.Benchmark)
  public static class ReadData extends Data {
    @Param({"false", "true"})
    public boolean mutable;

    @Override
    IndexAccess access() {
      return mutable ? IndexAccess.forWrite(IndexImpl.VERSION) : IndexAccess.READ_ONLY;
    }
  }

  @State(Scope.Benchmark)
  public static class WriteData extends Data {
    @Override
    IndexAccess access() {
      return IndexAccess.forWrite(IndexImpl.VERSION);
    }
  }

  @State(Scope.Thread)
  public static class Cursor {
    int next;

    IndexKey nextKey(Data data) {
      var keys = data.existing;
      return keys[next++ % keys.length];
    }
  }

  @Benchmark
  public Object load(ReadData data) {
    return data.view();
  }

  @Benchmark
  public void get1(ReadData data, Cursor cursor, Blackhole bh) {
    bh.consume(data.view().get(cursor.nextKey(data)));
  }

  @Benchmark
  public void get16(ReadData data, Cursor cursor, Blackhole bh) {
    var view = data.view();
    for (var i = 0; i < OPERATIONS; i++) {
      bh.consume(view.get(cursor.nextKey(data)));
    }
  }

  @Benchmark
  public void iterateAll(ReadData data, Blackhole bh) {
    for (var iter = data.view().elementIterator(); iter.hasNext(); ) {
      var element = iter.next();
      bh.consume(element.key());
      bh.consume(element.valueNullable());
    }
  }

  /** Iterates over a page of entries from a random key, like a listing. */
  @Benchmark
  public void iteratePage(ReadData data, Cursor cursor, Blackhole bh) {
    var iter = data.view().elementIterator(cursor.nextKey(data), null, false);
    for (var i = 0; i < PAGE_SIZE && iter.hasNext(); i++) {
      var element = iter.next();
      bh.consume(element.key());
      bh.consume(element.valueNullable());
    }
  }

  @Benchmark
  public Object update16Serialize(WriteData data, Cursor cursor) {
    var view = data.view();
    for (var i = 0; i < OPERATIONS; i++) {
      view.add(indexElement(cursor.nextKey(data), data.value));
    }
    return view.serialize();
  }

  /** Updates entries of an index for writing version 2, which converts a version 1 index. */
  @Benchmark
  public Object update16SerializeVersion2Write(WriteData data, Cursor cursor) {
    var view =
        deserializeStoreIndex(
            data.serialized.duplicate(),
            OBJ_REF_SERIALIZER,
            IndexAccess.forWrite(V2IndexFormat.VERSION));
    for (var i = 0; i < OPERATIONS; i++) {
      view.add(indexElement(cursor.nextKey(data), data.value));
    }
    return view.serialize();
  }

  @Benchmark
  public Object insert16Serialize(WriteData data) {
    var view = data.view();
    for (var key : data.added) {
      view.add(indexElement(key, data.value));
    }
    return view.serialize();
  }
}
