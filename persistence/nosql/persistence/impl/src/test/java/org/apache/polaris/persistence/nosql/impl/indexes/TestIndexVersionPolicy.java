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

import static java.util.Objects.requireNonNull;
import static org.apache.polaris.persistence.nosql.api.index.IndexKey.INDEX_KEY_SERIALIZER;
import static org.apache.polaris.persistence.nosql.api.index.IndexKey.key;
import static org.apache.polaris.persistence.nosql.api.obj.ObjRef.objRef;
import static org.apache.polaris.persistence.nosql.impl.indexes.IndexesInternal.newStoreIndex;
import static org.apache.polaris.persistence.nosql.impl.indexes.IndexesInternal.serializedIndexVersion;
import static org.apache.polaris.persistence.nosql.impl.indexes.ObjTestValue.OBJ_TEST_SERIALIZER;
import static org.apache.polaris.persistence.nosql.impl.indexes.ObjTestValue.objTestValueOfSize;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;
import org.apache.polaris.misc.types.memorysize.MemorySize;
import org.apache.polaris.persistence.nosql.api.Persistence;
import org.apache.polaris.persistence.nosql.api.PersistenceParams;
import org.apache.polaris.persistence.nosql.api.index.ImmutableIndexContainer;
import org.apache.polaris.persistence.nosql.api.index.IndexContainer;
import org.apache.polaris.persistence.nosql.api.index.IndexKey;
import org.apache.polaris.persistence.nosql.api.index.IndexStripe;
import org.apache.polaris.persistence.nosql.api.obj.ObjRef;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Verifies which index format version is written for new and existing indexes. */
class TestIndexVersionPolicy {
  private final Map<ObjRef, IndexStripeObj> stripes = new HashMap<>();
  private final AtomicLong ids = new AtomicLong(1000);

  private Persistence persistence(int preference, String maxEmbeddedIndexSize) {
    return persistence(preference, maxEmbeddedIndexSize, "128k");
  }

  private Persistence persistence(
      int preference, String maxEmbeddedIndexSize, String maxIndexStripeSize) {
    var params =
        PersistenceParams.BuildablePersistenceParams.builder()
            .preferredIndexWriteVersion(preference)
            .maxEmbeddedIndexSize(MemorySize.valueOf(maxEmbeddedIndexSize))
            .maxIndexStripeSize(MemorySize.valueOf(maxIndexStripeSize))
            .build();
    var persistence = mock(Persistence.class);
    when(persistence.params()).thenReturn(params);
    when(persistence.generateId()).thenAnswer(x -> ids.incrementAndGet());
    when(persistence.fetch(any(ObjRef.class), eq(IndexStripeObj.class)))
        .thenAnswer(x -> requireNonNull(stripes.get(x.<ObjRef>getArgument(0))));
    when(persistence.fetchMany(eq(IndexStripeObj.class), any(ObjRef[].class)))
        .thenAnswer(x -> {
          var refs = (ObjRef[]) x.getRawArguments()[1];
          var result = new IndexStripeObj[refs.length];
          for (var i = 0; i < refs.length; i++) {
            result[i] = refs[i] != null ? requireNonNull(stripes.get(refs[i])) : null;
          }
          return result;
        });
    return persistence;
  }

  private static ByteBuffer serialized(int version, String... keys) {
    var index = newStoreIndex(INDEX_KEY_SERIALIZER, version);
    for (var k : keys) {
      index.put(key(k), key("value-" + k));
    }
    return index.serialize();
  }

  private IndexStripe stripe(int version, String... keys) {
    var obj = IndexStripeObj.indexStripeObj(ids.incrementAndGet(), serialized(version, keys));
    stripes.put(objRef(obj), obj);
    return IndexStripe.indexStripe(key(keys[0]), key(keys[keys.length - 1]), objRef(obj));
  }

  private IndexContainer<IndexKey> write(
      Persistence persistence, IndexContainer<IndexKey> container, String... keys) {
    var index = IndexesProvider.buildWriteIndex(container, persistence, INDEX_KEY_SERIALIZER);
    for (var k : keys) {
      index.put(key(k), key("value-" + k));
    }
    return index.toIndexed(
        "idx-",
        (name, obj) -> {
          var stripe = (IndexStripeObj) obj;
          stripes.put(objRef(stripe), stripe);
        });
  }

  private int stripeVersion(IndexStripe stripe) {
    return serializedIndexVersion(stripes.get(stripe.segment()).index());
  }

  private static void assertContains(
      Persistence persistence, IndexContainer<IndexKey> container, String... keys) {
    var index = IndexesProvider.buildReadIndex(container, persistence, INDEX_KEY_SERIALIZER);
    for (var k : keys) {
      assertThat(index.get(key(k))).isEqualTo(key("value-" + k));
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2})
  void newIndexUsesPreferredVersion(int preference) {
    var persistence = persistence(preference, "32k");
    var container = write(persistence, null, "a", "b");
    assertThat(serializedIndexVersion(container.embedded())).isEqualTo(preference);
    assertContains(persistence, container, "a", "b");
  }

  @ParameterizedTest
  @CsvSource({"1, 1, 1", "1, 2, 2", "2, 1, 2", "2, 2, 2"})
  void modifiedEmbeddedIndexIsNeverDemoted(int stored, int preference, int expected) {
    var persistence = persistence(preference, "32k");
    var existing =
        ImmutableIndexContainer.<IndexKey>builder().embedded(serialized(stored, "a")).build();
    var container = write(persistence, existing, "b");
    assertThat(serializedIndexVersion(container.embedded())).isEqualTo(expected);
    assertContains(persistence, container, "a", "b");
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2})
  void unmodifiedIndexKeepsItsBytes(int stored) {
    var persistence = persistence(3 - stored, "32k");
    var existing =
        ImmutableIndexContainer.<IndexKey>builder()
            .embedded(serialized(stored, "a"))
            .addStripe(stripe(stored, "m", "n"))
            .build();
    var index = IndexesProvider.buildWriteIndex(existing, persistence, INDEX_KEY_SERIALIZER);
    assertThat(index.get(key("n"))).isEqualTo(key("value-n"));
    assertThat(index.toIndexed("idx-", (name, obj) -> {})).isSameAs(existing);
  }

  @ParameterizedTest
  @CsvSource({"1, 1, 1", "1, 2, 2", "2, 1, 2", "2, 2, 2"})
  void spillWritesModifiedStripesOnly(int stored, int preference, int expected) {
    var persistence = persistence(preference, "64");
    var untouched = stripe(1, "a", "b");
    var touched = stripe(1, "m", "n");
    var existing =
        ImmutableIndexContainer.<IndexKey>builder()
            .embedded(serialized(stored))
            .addStripes(untouched, touched)
            .build();

    // Exceeds the maximum size of the embedded index and is spilled into the stripes.
    var container = write(persistence, existing, "o", "p", "q");

    assertThat(serializedIndexVersion(container.embedded())).isEqualTo(expected);
    assertThat(container.stripes()).hasSize(2);
    assertThat(container.stripes().getFirst()).isEqualTo(untouched);
    assertThat(stripeVersion(container.stripes().getFirst())).isEqualTo(1);
    assertThat(stripeVersion(container.stripes().getLast())).isEqualTo(expected);
    assertContains(persistence, container, "a", "b", "m", "n", "o", "p", "q");
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2})
  void modifiedVersion2StripeIsNotDemoted(int preference) {
    var persistence = persistence(preference, "64");
    var existing =
        ImmutableIndexContainer.<IndexKey>builder()
            .embedded(serialized(1))
            .addStripe(stripe(2, "m", "n"))
            .build();
    var container = write(persistence, existing, "o", "p", "q");
    assertThat(container.stripes()).hasSize(1);
    assertThat(stripeVersion(container.stripes().getFirst())).isEqualTo(2);
    assertContains(persistence, container, "m", "n", "o", "p", "q");
  }

  /** {@code 0} as the stored version means that there is no index container yet. */
  @ParameterizedTest
  @CsvSource({"0, 1, 1", "0, 2, 2", "1, 1, 1", "1, 2, 2", "2, 1, 2", "2, 2, 2"})
  void firstSpillUsesTheWriteVersion(int stored, int preference, int expected) {
    var persistence = persistence(preference, "64");
    var existing =
        stored == 0
            ? null
            : ImmutableIndexContainer.<IndexKey>builder().embedded(serialized(stored)).build();

    // Exceeds the maximum size of the embedded index and creates the first stripe.
    var keys = IntStream.range(0, 10).mapToObj(i -> "o" + i).toArray(String[]::new);
    var container = write(persistence, existing, keys);

    assertThat(serializedIndexVersion(container.embedded())).isEqualTo(expected);
    assertThat(container.stripes()).isNotEmpty();
    for (var stripe : container.stripes()) {
      assertThat(stripeVersion(stripe)).isEqualTo(expected);
    }
    assertContains(persistence, container, keys);
  }

  @ParameterizedTest
  @CsvSource({
    // stored stripe, stored embedded index, preference, expected
    "1, 1, 1, 1",
    "1, 1, 2, 2",
    "1, 2, 1, 2",
    "2, 1, 1, 2",
  })
  void splitStripesUseTheWriteVersion(
      int storedStripe, int storedEmbedded, int preference, int expected) {
    var persistence = persistence(preference, "64", "128");
    var existing =
        ImmutableIndexContainer.<IndexKey>builder()
            .embedded(serialized(storedEmbedded))
            .addStripe(stripe(storedStripe, "m", "n"))
            .build();

    // Grows the stripe beyond its maximum size, so that it is split.
    var keys = IntStream.range(0, 20).mapToObj(i -> "m" + i).toArray(String[]::new);
    var container = write(persistence, existing, keys);

    assertThat(container.stripes()).hasSizeGreaterThan(1);
    for (var stripe : container.stripes()) {
      assertThat(stripeVersion(stripe)).isEqualTo(expected);
    }
    assertContains(persistence, container, keys);
    assertContains(persistence, container, "m", "n");
  }

  /**
   * An entry whose estimated serialized size, in the write version, exceeds a quarter of the
   * maximum embedded index size is spilled into a stripe, although the embedded index is small.
   */
  @ParameterizedTest
  @CsvSource({"1, 0, false", "1, 1, true", "2, 0, false", "2, 1, true"})
  void oversizedEntryForcesSpill(int preference, int sizeAboveLimit, boolean spilled) {
    var persistence = persistence(preference, "4k");
    var key = key("large");
    var maxEntrySize =
        persistence.params().maxEmbeddedIndexSize().asLong()
            / UpdatableIndexImpl.FORCE_SPILL_MAX_EMBEDDED_ENTRY_DIVISOR;
    var valueSize = 0;
    while (singleEntrySerializedSizeUpperBound(preference, key, valueSize + 1) <= maxEntrySize) {
      valueSize++;
    }
    var value = objTestValueOfSize(valueSize + sizeAboveLimit);

    var index = IndexesProvider.buildWriteIndex(null, persistence, OBJ_TEST_SERIALIZER);
    index.put(key, value);
    var container =
        index.toIndexed(
            "idx-",
            (name, obj) -> {
              var stripe = (IndexStripeObj) obj;
              stripes.put(objRef(stripe), stripe);
            });

    assertThat(container.stripes()).hasSize(spilled ? 1 : 0);
    for (var stripe : container.stripes()) {
      assertThat(stripeVersion(stripe)).isEqualTo(preference);
    }
    assertThat(IndexesProvider.buildReadIndex(container, persistence, OBJ_TEST_SERIALIZER).get(key))
        .isEqualTo(value);
  }

  @ParameterizedTest
  @CsvSource({
    "1, 1, 0", "1, 1, 255", "1, 1, 256", "1, 500, 65535", "1, 500, 65536", "1, 500, 100000",
    "2, 1, 0", "2, 1, 255", "2, 1, 256", "2, 500, 65535", "2, 500, 65536", "2, 500, 100000",
  })
  void singleEntrySerializedSizeUpperBoundIsNotExceeded(int version, int keyLength, int valueSize) {
    var key = key("k".repeat(keyLength));
    var index = newStoreIndex(OBJ_TEST_SERIALIZER, version);
    index.put(key, objTestValueOfSize(valueSize));
    var serialized = index.serialize();
    assertThat(serializedIndexVersion(serialized)).isEqualTo(version);
    assertThat((long) serialized.remaining())
        .isLessThanOrEqualTo(singleEntrySerializedSizeUpperBound(version, key, valueSize));
  }

  @ParameterizedTest
  @ValueSource(ints = {-1, 0, 3})
  void unknownWriteVersionIsRejected(int version) {
    assertThatThrownBy(() -> newStoreIndex(INDEX_KEY_SERIALIZER, version))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(String.valueOf(version));
    assertThatThrownBy(() -> IndexesInternal.IndexAccess.forWrite(version))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining(String.valueOf(version));
  }

  private static long singleEntrySerializedSizeUpperBound(
      int version, IndexKey key, int valueSize) {
    var valueSerializedSize = OBJ_TEST_SERIALIZER.serializedSize(objTestValueOfSize(valueSize));
    return version == V2IndexFormat.VERSION
        ? V2IndexFormat.singleEntrySerializedSizeUpperBound(key, valueSerializedSize)
        : IndexImpl.singleEntrySerializedSizeUpperBound(key, valueSerializedSize);
  }
}
