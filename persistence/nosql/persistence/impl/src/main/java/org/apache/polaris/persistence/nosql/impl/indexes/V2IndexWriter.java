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

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static java.util.Objects.requireNonNull;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.BLOCK_HEADER;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.DESCRIPTOR;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.DIRECTORY_HEADER;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.STRIDE_VALUES;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.commonPrefix;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.fileHeaderSize;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.putOffset;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.varIntAt;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.width;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.widthFlags;
import static org.apache.polaris.persistence.varint.VarInt.putVarInt;
import static org.apache.polaris.persistence.varint.VarInt.varIntLen;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import org.apache.polaris.persistence.nosql.api.index.IndexKey;
import org.apache.polaris.persistence.nosql.api.index.IndexValueSerializer;
import org.jspecify.annotations.Nullable;

/**
 * Writes version 2 indexes by applying changes to an existing version 2 index.
 *
 * <p>Blocks without changes are copied as they are. Blocks with changes are re-encoded, reusing the
 * key records and value bytes of unchanged entries where possible. Blocks that grow beyond {@link
 * V2IndexFormat.Options#blockEntries()} are split.
 */
final class V2IndexWriter {
  private V2IndexWriter() {}

  /**
   * A change to an index. A {@code null} element removes the entry with the key, an element with a
   * {@code null} value is a removal marker that is kept in the index.
   */
  record Change<V>(IndexKey key, @Nullable InternalIndexElement<V> element) {}

  /**
   * Entries of blocks to encode. Each entry is the entry with the ordinal {@link #original(int)} in
   * the base index, or a new {@link #element(int)}, or both, if the element replaces the value of
   * an existing entry. Uses arrays instead of an object per entry, because most entries of a block
   * are usually unchanged.
   */
  private static final class Rows<V> {
    private int[] originals;
    private Object[] elements;
    private final int offset;
    private int size;

    Rows(int capacity) {
      originals = new int[capacity];
      elements = new Object[capacity];
      offset = 0;
    }

    private Rows(Rows<V> rows, int from, int to) {
      originals = rows.originals;
      elements = rows.elements;
      offset = rows.offset + from;
      size = to - from;
    }

    void add(int original, @Nullable InternalIndexElement<V> element) {
      if (size == originals.length) {
        var capacity = Math.max(8, size * 2);
        originals = Arrays.copyOf(originals, capacity);
        elements = Arrays.copyOf(elements, capacity);
      }
      originals[size] = original;
      elements[size++] = element;
    }

    int size() {
      return size;
    }

    int original(int i) {
      return originals[offset + i];
    }

    @SuppressWarnings("unchecked")
    @Nullable InternalIndexElement<V> element(int i) {
      return (InternalIndexElement<V>) elements[offset + i];
    }

    /**
     * Returns a view of the given range of rows, which shares the arrays and must not be added to.
     */
    Rows<V> slice(int from, int to) {
      return new Rows<>(this, from, to);
    }
  }

  /**
   * A block of the output, either the unchanged block {@code baseBlock} of the base index, see
   * {@link #copied}, or the block that {@code writer} encodes from {@code rows}, see {@link
   * #encoded}.
   */
  private record Piece<V>(
      ByteBuffer firstKey,
      int count,
      int size,
      int baseBlock,
      @Nullable Writer writer,
      @Nullable Rows<V> rows) {

    static <V> Piece<V> copied(ByteBuffer firstKey, int count, int size, int baseBlock) {
      return new Piece<>(firstKey, count, size, baseBlock, null, null);
    }

    static <V> Piece<V> encoded(
        ByteBuffer firstKey, int count, int size, Writer writer, Rows<V> rows) {
      return new Piece<>(firstKey, count, size, -1, writer, rows);
    }

    /** The size this block adds to a serialized index, excluding the header. */
    int indexBytes() {
      return size + DESCRIPTOR + firstKey.remaining();
    }
  }

  /** A serialized index whose size is known before it is serialized. */
  record Prepared<V>(ReadOnlyV2IndexImpl<V> base, List<Piece<V>> pieces, int serializedSize) {
    ByteBuffer serialize() {
      return assemble(base, pieces, serializedSize);
    }
  }

  /** Writes the given index as a version 2 index. */
  static <V> ByteBuffer write(IndexSpi<V> index, IndexValueSerializer<V> serializer) {
    return write(index, serializer, V2IndexFormat.DEFAULT);
  }

  static <V> ByteBuffer write(
      IndexSpi<V> index, IndexValueSerializer<V> serializer, V2IndexFormat.Options options) {
    var base = empty(serializer);
    var rows = new Rows<V>(0);
    index.elementIterator().forEachRemaining(element -> rows.add(-1, element));
    var pieces = new ArrayList<Piece<V>>();
    encodeBlocks(base, rows, options, pieces);
    return assemble(base, pieces);
  }

  static <V> ReadOnlyV2IndexImpl<V> empty(IndexValueSerializer<V> serializer) {
    return new ReadOnlyV2IndexImpl<>(assemble(null, List.of()), serializer);
  }

  /** Prepares the serialization of {@code base} with the given changes, ordered by key. */
  static <V> Prepared<V> prepare(
      ReadOnlyV2IndexImpl<V> base, Collection<Change<V>> changes, V2IndexFormat.Options options) {
    var pieces = plan(base, changes, options);
    return new Prepared<>(base, pieces, serializedSize(pieces));
  }

  /**
   * Serializes a prepared index into indexes that each are not bigger than {@code target} bytes,
   * unless an index has only a single entry.
   */
  static <V> List<ByteBuffer> split(
      Prepared<V> prepared, V2IndexFormat.Options options, long target) {
    var base = prepared.base;
    var pieces = new ArrayList<Piece<V>>();
    for (var piece : prepared.pieces) {
      if (piece.count > 1 && serializedSize(List.of(piece)) > target) {
        splitBlock(base, rows(base, piece), options, target, pieces);
      } else {
        pieces.add(piece);
      }
    }

    var result = new ArrayList<ByteBuffer>();
    var from = 0;
    var count = 0;
    var bytes = 0L;
    for (var i = 0; i < pieces.size(); i++) {
      var piece = pieces.get(i);
      if (i > from
          && fileHeaderSize(count + piece.count) + DIRECTORY_HEADER + bytes + piece.indexBytes()
              > target) {
        result.add(assemble(base, pieces.subList(from, i)));
        from = i;
        count = 0;
        bytes = 0L;
      }
      count += piece.count;
      bytes += piece.indexBytes();
    }
    if (from < pieces.size()) {
      result.add(assemble(base, pieces.subList(from, pieces.size())));
    }
    return result;
  }

  /** Encodes the rows of a block that is too big as blocks that fit, halving them as needed. */
  private static <V> void splitBlock(
      ReadOnlyV2IndexImpl<V> base,
      Rows<V> rows,
      V2IndexFormat.Options options,
      long target,
      List<Piece<V>> pieces) {
    var piece = encode(base, rows, options);
    if (rows.size() == 1 || serializedSize(List.of(piece)) <= target) {
      pieces.add(piece);
      return;
    }
    var half = rows.size() / 2;
    splitBlock(base, rows.slice(0, half), options, target, pieces);
    splitBlock(base, rows.slice(half, rows.size()), options, target, pieces);
  }

  // Planning

  private static <V> List<Piece<V>> plan(
      ReadOnlyV2IndexImpl<V> base, Collection<Change<V>> changes, V2IndexFormat.Options options) {
    var pieces = new ArrayList<Piece<V>>();
    var blockChanges = new ArrayList<Change<V>>();
    var block = 0;
    IndexKey previous = null;
    for (var change : changes) {
      checkArgument(
          previous == null || previous.compareTo(change.key()) < 0,
          "Changes must be ordered by key");
      previous = change.key();
      var changeBlock = Math.max(0, base.blockForKey(change.key()));
      for (; block < changeBlock; block++) {
        planBlock(base, block, blockChanges, options, pieces);
        blockChanges.clear();
      }
      blockChanges.add(change);
    }
    for (; block < Math.max(1, base.blockCount()); block++) {
      planBlock(base, block, blockChanges, options, pieces);
      blockChanges.clear();
    }
    return pieces;
  }

  private static <V> void planBlock(
      ReadOnlyV2IndexImpl<V> base,
      int index,
      List<Change<V>> changes,
      V2IndexFormat.Options options,
      List<Piece<V>> pieces) {
    if (base.blockCount() == 0) {
      // Only inserts into an empty index
      var rows = new Rows<V>(changes.size());
      for (var change : changes) {
        if (change.element() != null) {
          rows.add(-1, change.element());
        }
      }
      encodeBlocks(base, rows, options, pieces);
      return;
    }

    var block = base.block(index);
    if (changes.isEmpty()) {
      pieces.add(
          Piece.copied(
              base.firstKeyBytes(index), block.count(), block.end() - block.start(), index));
      return;
    }

    var rows = new Rows<V>(block.count() + changes.size());
    var ordinal = block.first();
    for (var change : changes) {
      var found = base.search(change.key());
      var position = found >= 0 ? found : -found - 1;
      while (ordinal < position) {
        rows.add(ordinal++, null);
      }
      if (change.element() != null) {
        rows.add(found, change.element());
      }
      if (found >= 0) {
        ordinal++;
      }
    }
    for (var end = block.first() + block.count(); ordinal < end; ordinal++) {
      rows.add(ordinal, null);
    }
    encodeBlocks(base, rows, options, pieces);
  }

  private static <V> void encodeBlocks(
      ReadOnlyV2IndexImpl<V> base,
      Rows<V> rows,
      V2IndexFormat.Options options,
      List<Piece<V>> pieces) {
    for (var from = 0; from < rows.size(); from += options.blockEntries()) {
      var to = Math.min(rows.size(), from + options.blockEntries());
      pieces.add(encode(base, rows.slice(from, to), options));
    }
  }

  private static <V> Rows<V> rows(ReadOnlyV2IndexImpl<V> base, Piece<V> piece) {
    if (piece.rows != null) {
      return piece.rows;
    }
    var first = base.block(piece.baseBlock).first();
    var rows = new Rows<V>(piece.count);
    for (var i = 0; i < piece.count; i++) {
      rows.add(first + i, null);
    }
    return rows;
  }

  // Encoding

  /** Encodes a block, see {@code V2-FORMAT.md}. */
  private static <V> Piece<V> encode(
      ReadOnlyV2IndexImpl<V> base, Rows<V> rows, V2IndexFormat.Options options) {
    var block = sameKeys(base, rows);
    if (block == null) {
      return encodeKeys(base, rows, options);
    }
    var keySection = block.keyRecords() - block.keyEnds() + block.keyBytes();
    return encodeBlock(
        base,
        rows,
        block.keyWidth(),
        block.keyBytes(),
        base.firstKeyBytes(block.index()),
        output -> copy(output, base.source, block.keyEnds(), keySection));
  }

  /**
   * Returns the block of the base index if {@code rows} contain exactly the entries of that block,
   * in which case the key-end table and the key records can be copied as they are.
   */
  private static <V> ReadOnlyV2IndexImpl.@Nullable Block sameKeys(
      ReadOnlyV2IndexImpl<V> base, Rows<V> rows) {
    var first = rows.original(0);
    if (first < 0) {
      return null;
    }
    var block = base.blockOf(first);
    if (block.first() != first || block.count() != rows.size()) {
      return null;
    }
    for (var i = 1; i < rows.size(); i++) {
      if (rows.original(i) != first + i) {
        return null;
      }
    }
    return block;
  }

  /** Encodes a block whose key records cannot be copied as a whole from the base index. */
  private static <V> Piece<V> encodeKeys(
      ReadOnlyV2IndexImpl<V> base, Rows<V> rows, V2IndexFormat.Options options) {
    var count = rows.size();
    var source = base.source;
    var firstKey = encodedKey(base, rows, 0);

    // Key records of all entries but the first one, either copied from the base index, or encoded
    var copiedRecords = new int[count];
    var copiedRecordEnds = new int[count];
    var keys = new byte[count][];
    var retained = new int[count];
    var keyEnds = new int[count];
    var keyBytes = 0;
    var previousKey = firstKey;
    ReadOnlyV2IndexImpl.Block block = null;
    for (var i = 1; i < count; i++) {
      var original = rows.original(i);
      var restart = i % options.keyRestart() == 0;
      copiedRecords[i] = -1;
      if (original > 0 && rows.original(i - 1) == original - 1) {
        // The previous entry is the same as in the base index
        if (block == null || !contains(block, original)) {
          block = base.blockOf(original);
        }
        var slot = original - block.first();
        if (slot > 0) {
          var start = base.keyRecordStart(block, slot);
          if (!restart || varIntAt(source, start) == 0) {
            copiedRecords[i] = start;
            copiedRecordEnds[i] = base.keyRecordEnd(block, slot);
          }
        }
      }

      if (copiedRecords[i] >= 0) {
        keyBytes += copiedRecordEnds[i] - copiedRecords[i];
        previousKey = null;
      } else {
        var key = encodedKey(base, rows, i);
        if (!restart) {
          if (previousKey == null) {
            previousKey = encodedKey(base, rows, i - 1);
          }
          retained[i] = commonPrefix(previousKey, key);
          checkState(retained[i] < key.length, "Keys must be ordered");
        }
        keys[i] = key;
        keyBytes += varIntLen(retained[i]) + key.length - retained[i];
        previousKey = key;
      }
      keyEnds[i] = keyBytes;
    }

    var keyWidth = width(keyBytes);
    Writer keyWriter =
        output -> {
          for (var i = 1; i < count; i++) {
            putOffset(output, keyEnds[i], keyWidth);
          }
          for (var i = 1; i < count; i++) {
            if (copiedRecords[i] >= 0) {
              copy(output, source, copiedRecords[i], copiedRecordEnds[i] - copiedRecords[i]);
            } else {
              putVarInt(output, retained[i]);
              output.put(keys[i], retained[i], keys[i].length - retained[i]);
            }
          }
        };
    return encodeBlock(base, rows, keyWidth, keyBytes, ByteBuffer.wrap(firstKey), keyWriter);
  }

  /** Writes a part of a serialized index. */
  private interface Writer {
    void write(ByteBuffer output);
  }

  /** Encodes a block with the key-end table and key records written by {@code keyWriter}. */
  private static <V> Piece<V> encodeBlock(
      ReadOnlyV2IndexImpl<V> base,
      Rows<V> rows,
      int keyWidth,
      int keyBytes,
      ByteBuffer firstKey,
      Writer keyWriter) {
    var count = rows.size();
    var source = base.source;

    // Values of unchanged entries are copied from the base index
    var valueStarts = new int[count];
    var valueEnds = new int[count];
    var valueBytes = 0;
    var stride = true;
    ReadOnlyV2IndexImpl.Block block = null;
    for (var i = 0; i < count; i++) {
      var element = rows.element(i);
      int size;
      if (element != null) {
        size = element.contentSerializedSize(base.serializer);
      } else {
        var original = rows.original(i);
        if (block == null || !contains(block, original)) {
          block = base.blockOf(original);
        }
        var slot = original - block.first();
        valueStarts[i] = base.valueStart(block, slot);
        size = base.valueEnd(block, slot) - valueStarts[i];
      }
      stride &= i == 0 || size == valueEnds[0];
      valueBytes = Math.addExact(valueBytes, size);
      valueEnds[i] = valueBytes;
    }

    var valueWidth = stride ? 2 : width(valueBytes);
    var keySection = (count - 1) * keyWidth + keyBytes;
    var size = BLOCK_HEADER + keySection + (stride ? 0 : count * valueWidth) + valueBytes;
    var flags = widthFlags(keyWidth, valueWidth) | (stride ? STRIDE_VALUES : 0);
    var isStride = stride;
    Writer writer =
        output -> {
          var start = output.position();
          output.put((byte) flags);
          keyWriter.write(output);
          if (!isStride) {
            for (var end : valueEnds) {
              putOffset(output, end, valueWidth);
            }
          }
          for (var i = 0; i < count; i++) {
            var element = rows.element(i);
            if (element != null) {
              element.serializeContent(base.serializer, output);
            } else {
              var length = valueEnds[i] - (i == 0 ? 0 : valueEnds[i - 1]);
              copy(output, source, valueStarts[i], length);
            }
          }
          checkState(output.position() == start + size, "Block size mismatch");
        };
    return Piece.encoded(firstKey, count, size, writer, rows);
  }

  private static boolean contains(ReadOnlyV2IndexImpl.Block block, int ordinal) {
    return ordinal >= block.first() && ordinal < block.first() + block.count();
  }

  private static void copy(ByteBuffer output, ByteBuffer source, int start, int length) {
    output.put(output.position(), source, start, length);
    output.position(output.position() + length);
  }

  private static <V> byte[] encodedKey(ReadOnlyV2IndexImpl<V> base, Rows<V> rows, int i) {
    if (rows.original(i) >= 0) {
      return base.encodedKey(rows.original(i));
    }
    var key = requireNonNull(rows.element(i)).key();
    var size = key.serializedSize();
    checkArgument(size <= IndexImpl.MAX_KEY_BYTES, "Key too large");
    var bytes = new byte[size];
    key.serialize(ByteBuffer.wrap(bytes));
    return bytes;
  }

  // Assembly

  private static int serializedSize(List<? extends Piece<?>> pieces) {
    var count = 0;
    var size = 0;
    for (var piece : pieces) {
      count += piece.count;
      size = Math.addExact(size, piece.indexBytes());
    }
    return Math.addExact(fileHeaderSize(count) + DIRECTORY_HEADER, size);
  }

  private static <V> ByteBuffer assemble(
      @Nullable ReadOnlyV2IndexImpl<V> base, List<Piece<V>> pieces) {
    return assemble(base, pieces, serializedSize(pieces));
  }

  private static <V> ByteBuffer assemble(
      @Nullable ReadOnlyV2IndexImpl<V> base, List<Piece<V>> pieces, int size) {
    var count = 0;
    var blockBytes = 0;
    for (var piece : pieces) {
      count += piece.count;
      blockBytes += piece.size;
    }
    var blocks = fileHeaderSize(count);
    var directory = blocks + blockBytes;

    var output = ByteBuffer.allocate(size);
    output.put((byte) V2IndexFormat.VERSION);
    putVarInt(output, count);
    output.putInt(directory);
    for (var piece : pieces) {
      if (piece.writer != null) {
        piece.writer.write(output);
      } else {
        var start = requireNonNull(base).block(piece.baseBlock).start();
        output.put(output.position(), base.source, start, piece.size);
        output.position(output.position() + piece.size);
      }
    }

    output.putInt(pieces.size());
    var blockOffset = blocks;
    var ordinal = 0;
    var keyOffset = directory + DIRECTORY_HEADER + pieces.size() * DESCRIPTOR;
    for (var piece : pieces) {
      output.putInt(blockOffset).putInt(ordinal).putInt(keyOffset);
      blockOffset += piece.size;
      ordinal += piece.count;
      keyOffset += piece.firstKey.remaining();
    }
    for (var piece : pieces) {
      output.put(piece.firstKey.duplicate());
    }
    checkState(!output.hasRemaining(), "Index size mismatch");
    return output.flip();
  }
}
