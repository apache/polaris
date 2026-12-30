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

import static org.apache.polaris.persistence.nosql.api.index.IndexKey.INDEX_KEY_SERIALIZER;
import static org.apache.polaris.persistence.nosql.api.index.IndexKey.key;
import static org.apache.polaris.persistence.nosql.impl.indexes.IndexesInternal.deserializeStoreIndex;
import static org.apache.polaris.persistence.nosql.impl.indexes.IndexesInternal.indexElement;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.List;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.apache.polaris.persistence.nosql.api.index.IndexKey;
import org.apache.polaris.persistence.nosql.impl.indexes.IndexesInternal.IndexAccess;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class TestReadOnlyV2IndexImpl {
  // Indexes with the entries a=x and ab=y, the blocks are on the second line.

  /** Values with the same length, as written by {@link V2IndexWriter}. */
  private static final String STRIDE =
      "02020000000f" + "300301620178017901" + "0000000100000006000000000000001f6101";

  /** Value-end table instead of equal value lengths. */
  private static final String ENDS =
      "020200000011" + "6003016201020478017901" + "000000010000000600000000000000216101";

  /**
   * Indexes with the entries a=x, ab=y and ac=z, with 4-byte key ends and 4-byte value ends, which
   * the writer only uses for large blocks.
   */
  private static final String WIDE =
      "020300000027"
          + "06"
          + "0000000300000006"
          + "016201016301"
          + "000000020000000400000006"
          + "780179017a01"
          + "00000001"
          + "000000060000000000000037"
          + "6101";

  /**
   * Written with blocks of up to 4 entries and a full key every second entry: a=x, ab without
   * value, abc=yy, b=z in the first block, c=zz in the second block.
   */
  private static final String MULTI_BLOCK =
      "020500000026"
          // Block 1: flags, key ends, key records (ab, abc as full key, b), value ends, values
          + "60"
          + "03080b"
          + "016201"
          + "0061626301"
          + "006201"
          + "02040709"
          + "7801"
          + "0205"
          + "797901"
          + "7a01"
          // Block 2: flags, the value of c
          + "30"
          + "7a7a01"
          // Directory: block count, descriptors, first keys a and c
          + "00000002"
          + "000000060000000000000042"
          + "000000220000000400000044"
          + "61016301";

  private static ByteBuffer hex(String hex) {
    return ByteBuffer.wrap(HexFormat.of().parseHex(hex));
  }

  private static IndexSpi<IndexKey> twoEntries() {
    var index = new IndexImpl<>(INDEX_KEY_SERIALIZER);
    index.put(key("a"), key("x"));
    index.put(key("ab"), key("y"));
    return index;
  }

  @Test
  void writesGolden() {
    assertThat(V2IndexWriter.write(twoEntries(), INDEX_KEY_SERIALIZER)).isEqualTo(hex(STRIDE));
  }

  @ParameterizedTest
  @ValueSource(strings = {STRIDE, ENDS})
  void readsGolden(String golden) {
    var bytes = hex(golden);
    var read = deserializeStoreIndex(bytes, INDEX_KEY_SERIALIZER, IndexAccess.READ_ONLY);
    assertThat(read).isExactlyInstanceOf(ReadOnlyV2IndexImpl.class);
    assertThat(read.asKeyList()).containsExactly(key("a"), key("ab"));
    assertThat(read.get(key("a"))).isEqualTo(key("x"));
    assertThat(read.get(key("ab"))).isEqualTo(key("y"));
    assertThat(read.get(key("0"))).isNull();
    assertThat(read.get(key("aa"))).isNull();
    assertThat(read.get(key("z"))).isNull();
    assertThat(read.serialize()).isEqualTo(bytes);
    assertThat(read.estimatedSerializedSize()).isEqualTo(bytes.remaining());
    assertThatThrownBy(() -> read.put(key("b"), key("z")))
        .isInstanceOf(UnsupportedOperationException.class);

    var mutable =
        deserializeStoreIndex(bytes, INDEX_KEY_SERIALIZER, IndexAccess.forWrite(IndexImpl.VERSION));
    assertThat(mutable).isExactlyInstanceOf(MutableV2IndexImpl.class);
    assertThat(mutable.serialize()).isEqualTo(bytes);
    mutable.put(key("ab"), key("updated"));
    mutable.remove(key("a"));
    mutable.put(key("ac"), key("added"));
    var reloaded =
        deserializeStoreIndex(mutable.serialize(), INDEX_KEY_SERIALIZER, IndexAccess.READ_ONLY);
    assertThat(reloaded.asKeyList()).containsExactly(key("ab"), key("ac"));
    assertThat(reloaded.get(key("ab"))).isEqualTo(key("updated"));
    assertThat(reloaded.get(key("ac"))).isEqualTo(key("added"));
    assertThat(read.get(key("a"))).isEqualTo(key("x"));
  }

  private static IndexSpi<IndexKey> multiBlock() {
    var index = new IndexImpl<>(INDEX_KEY_SERIALIZER);
    index.put(key("a"), key("x"));
    index.add(indexElement(key("ab"), null));
    index.put(key("abc"), key("yy"));
    index.put(key("b"), key("z"));
    index.put(key("c"), key("zz"));
    return index;
  }

  @Test
  void writesMultiBlockGolden() {
    var options = new V2IndexFormat.Options(4, 2);
    var bytes = V2IndexWriter.write(multiBlock(), INDEX_KEY_SERIALIZER, options);
    var array = new byte[bytes.remaining()];
    bytes.get(array);
    assertThat(HexFormat.of().formatHex(array)).isEqualTo(MULTI_BLOCK);
  }

  @Test
  void readsMultiBlockGolden() {
    var read = new ReadOnlyV2IndexImpl<>(hex(MULTI_BLOCK), INDEX_KEY_SERIALIZER);
    var expected = multiBlock();
    assertThat(read.blockCount()).isEqualTo(2);
    assertThat(read.asKeyList()).containsExactlyElementsOf(expected.asKeyList());
    for (var key : expected.asKeyList()) {
      assertThat(read.containsElement(key)).isTrue();
      assertThat(read.get(key)).isEqualTo(expected.get(key));
    }
    assertThat(keys(read.reverseElementIterator()))
        .containsExactlyElementsOf(expected.asKeyList().reversed());
  }

  @Test
  void readsWideOffsets() {
    var read = new ReadOnlyV2IndexImpl<>(hex(WIDE), INDEX_KEY_SERIALIZER);
    var block = read.block(0);
    assertThat(block.keyWidth()).isEqualTo(4);
    assertThat(block.valueWidth()).isEqualTo(4);
    assertThat(read.asKeyList()).containsExactly(key("a"), key("ab"), key("ac"));
    assertThat(read.get(key("ab"))).isEqualTo(key("y"));
    assertThat(read.get(key("ac"))).isEqualTo(key("z"));
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void readsPositionedInput(boolean mutable) {
    var golden = HexFormat.of().parseHex(STRIDE);
    var buffer = ByteBuffer.allocate(golden.length + 8);
    buffer.position(4).put(golden).flip().position(4);
    var read =
        deserializeStoreIndex(
            buffer,
            INDEX_KEY_SERIALIZER,
            mutable ? IndexAccess.forWrite(IndexImpl.VERSION) : IndexAccess.READ_ONLY);
    assertThat(buffer.position()).isEqualTo(4);
    assertThat(read.asKeyList()).containsExactly(key("a"), key("ab"));
    assertThat(read.serialize()).isEqualTo(ByteBuffer.wrap(golden));
  }

  @Test
  void empty() {
    var empty = V2IndexWriter.empty(INDEX_KEY_SERIALIZER);
    assertThat(empty.serialize()).isEqualTo(hex("020000000006" + "00000000"));
    assertThat(empty.hasElements()).isFalse();
    assertThat(empty.first()).isNull();
    assertThat(empty.get(key("a"))).isNull();
    assertThat(empty.elementIterator()).isExhausted();
    assertThat(empty.reverseElementIterator()).isExhausted();
  }

  @ParameterizedTest
  @CsvSource({
    "01, Unsupported block encoding",
    "08, Unsupported block encoding",
    "18, Unsupported block encoding",
    "80, Unsupported block encoding",
    "22, Conflicting width flags",
    "44, Conflicting width flags",
    "14, Value-width flags with STRIDE",
    "50, Value-width flags with STRIDE",
  })
  void rejectsUnsupportedBlockFlags(String flags, String message) {
    var bytes = hex(STRIDE).put(6, (byte) Integer.parseInt(flags, 16));
    assertThatThrownBy(() ->
            deserializeStoreIndex(bytes, INDEX_KEY_SERIALIZER, IndexAccess.READ_ONLY)
                .get(key("ab")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(message);
  }

  /** Corruptions of a valid index, each replacing bytes at a position. */
  @ParameterizedTest
  @CsvSource({
    // Entry count 2 with a non-minimal encoding
    "STRIDE, 1, 8200, Invalid var-int",
    "STRIDE, 2, 7fffffff, Invalid directory offset",
    "STRIDE, 15, 00000003, Invalid block count",
    // The first block must start after the header, with ordinal 0
    "STRIDE, 19, 00000007, Invalid first block descriptor",
    "STRIDE, 23, 00000001, Invalid first block descriptor",
    // Key record without a suffix, the key end is 1
    "STRIDE, 7, 01, Invalid key record",
    "WIDE, 7, 00000006, Invalid key end",
    "WIDE, 7, fffffff6, Invalid key end",
    "WIDE, 21, 00000005, Invalid value end",
    "WIDE, 21, fffffffc, Invalid value end",
    "WIDE, 29, 00000004, Invalid value size",
  })
  void rejectsCorruptIndexes(String golden, int position, String replacement, String message) {
    var bytes =
        hex(golden.equals("STRIDE") ? STRIDE : WIDE)
            .put(position, HexFormat.of().parseHex(replacement));
    assertThatThrownBy(
            () -> {
              var read = deserializeStoreIndex(bytes, INDEX_KEY_SERIALIZER, IndexAccess.READ_ONLY);
              read.elementIterator().forEachRemaining(e -> {});
            })
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage(message);
  }

  @Test
  void rejectsNonMonotonicBlockDescriptors() {
    var bytes = hex(MULTI_BLOCK);
    var directory = bytes.getInt(2);
    // The first ordinal of the second block
    bytes.putInt(directory + 4 + 12 + 4, 0);
    assertThatThrownBy(() -> new ReadOnlyV2IndexImpl<>(bytes, INDEX_KEY_SERIALIZER))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid block descriptor");
  }

  /** Every truncation of a valid index is rejected by validation, not by a buffer access. */
  @ParameterizedTest
  @ValueSource(strings = {STRIDE, ENDS, WIDE})
  void rejectsTruncatedIndexes(String golden) {
    var bytes = HexFormat.of().parseHex(golden);
    for (var length = 1; length < bytes.length; length++) {
      var truncated = ByteBuffer.wrap(bytes, 0, length);
      assertThatThrownBy(
              () -> {
                var read =
                    deserializeStoreIndex(truncated, INDEX_KEY_SERIALIZER, IndexAccess.READ_ONLY);
                read.elementIterator().forEachRemaining(InternalIndexElement::valueNullable);
              })
          .describedAs("length %d", length)
          .isInstanceOf(IllegalArgumentException.class);
    }
  }

  // Equivalence with IndexImpl

  static Stream<Arguments> layouts() {
    return Stream.of(
            new V2IndexFormat.Options(1, 1),
            new V2IndexFormat.Options(4, 2),
            V2IndexFormat.DEFAULT,
            new V2IndexFormat.Options(V2IndexFormat.MAX_BLOCK_ENTRIES, 100))
        .flatMap(options -> Stream.of(0, 1, 2, 63, 64, 65, 300).map(n -> Arguments.of(options, n)));
  }

  private static IndexKey entryKey(int i) {
    return key("namespace/shared-prefix/%03d".formatted(i));
  }

  private static IndexSpi<IndexKey> v1(int entries) {
    var index = new IndexImpl<>(INDEX_KEY_SERIALIZER);
    for (var i = 0; i < entries; i++) {
      index.add(indexElement(entryKey(i), i % 7 == 0 ? null : key("value-" + "x".repeat(i % 5))));
    }
    return index;
  }

  static ByteBuffer writeV2(IndexSpi<IndexKey> index, V2IndexFormat.Options options) {
    return V2IndexWriter.write(index, INDEX_KEY_SERIALIZER, options);
  }

  @ParameterizedTest
  @MethodSource("layouts")
  void matchesIndexImpl(V2IndexFormat.Options options, int entries) {
    var expected = v1(entries);
    var bytes = writeV2(expected, options);
    var read = new ReadOnlyV2IndexImpl<>(bytes, INDEX_KEY_SERIALIZER);

    assertThat(read.asKeyList()).containsExactlyElementsOf(expected.asKeyList());
    assertThat(read.first()).isEqualTo(expected.first());
    assertThat(read.last()).isEqualTo(expected.last());
    for (var i = -1; i <= entries; i++) {
      for (var key : List.of(entryKey(i), key(entryKey(i) + "x"))) {
        assertThat(read.get(key)).isEqualTo(expected.get(key));
        assertThat(read.contains(key)).isEqualTo(expected.contains(key));
        assertThat(read.containsElement(key)).isEqualTo(expected.containsElement(key));
      }
    }

    var bounds =
        Arrays.asList(
            null,
            key("a"),
            entryKey(0),
            key("namespace/shared-prefix/06"),
            key("namespace/shared-prefix/063x"),
            entryKey(64),
            entryKey(129),
            key("z"));
    for (var lower : bounds) {
      for (var higher : bounds) {
        assertSameResult(
            () -> keys(expected.elementIterator(lower, higher, false)),
            () -> keys(read.elementIterator(lower, higher, false)));
        assertSameResult(
            () -> keys(expected.reverseElementIterator(lower, higher, false)),
            () -> keys(read.reverseElementIterator(lower, higher, false)));
      }
    }
  }

  @Test
  void supportsWideOffsets() {
    var expected = new IndexImpl<>(INDEX_KEY_SERIALIZER);
    // About 60 KiB of key records without shared prefixes and 80 KiB of values in one block
    for (var i = 0; i < 200; i++) {
      expected.put(key("%03d".formatted(i) + "x".repeat(300)), key("v" + "y".repeat(390 + i % 3)));
    }
    var bytes = writeV2(expected, new V2IndexFormat.Options(V2IndexFormat.MAX_BLOCK_ENTRIES, 1));
    var read = new ReadOnlyV2IndexImpl<>(bytes, INDEX_KEY_SERIALIZER);
    var block = read.block(0);
    assertThat(block.keyWidth()).isEqualTo(2);
    assertThat(block.valueWidth()).isEqualTo(4);
    assertThat(keys(read.elementIterator())).containsExactlyElementsOf(expected.asKeyList());
    for (var key : expected.asKeyList()) {
      assertThat(read.get(key)).isEqualTo(expected.get(key));
    }
  }

  private static List<IndexKey> keys(Iterator<InternalIndexElement<IndexKey>> iterator) {
    var keys = new ArrayList<IndexKey>();
    iterator.forEachRemaining(element -> keys.add(element.key()));
    return keys;
  }

  private static void assertSameResult(
      Supplier<List<IndexKey>> expected, Supplier<List<IndexKey>> actual) {
    List<IndexKey> expectedKeys;
    try {
      expectedKeys = expected.get();
    } catch (IllegalArgumentException e) {
      assertThatThrownBy(actual::get).isInstanceOf(IllegalArgumentException.class);
      return;
    }
    assertThat(actual.get()).containsExactlyElementsOf(expectedKeys);
  }
}
