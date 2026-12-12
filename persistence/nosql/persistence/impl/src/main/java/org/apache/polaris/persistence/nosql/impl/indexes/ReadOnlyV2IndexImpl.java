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
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.BLOCK_HEADER;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.DESCRIPTOR;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.DIRECTORY_HEADER;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.DIRECTORY_POINTER;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.KEY_END_WIDTH_1;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.KEY_END_WIDTH_4;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.MAX_BLOCK_ENTRIES;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.STRIDE_VALUES;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.UNSUPPORTED_BLOCK_FLAGS;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.VALUE_END_WIDTH_1;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.VALUE_END_WIDTH_4;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.offsetAt;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.varIntAt;
import static org.apache.polaris.persistence.nosql.impl.indexes.V2IndexFormat.widthFromFlags;
import static org.apache.polaris.persistence.varint.VarInt.varIntLen;

import com.google.common.collect.AbstractIterator;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.util.Iterator;
import org.apache.polaris.persistence.nosql.api.index.IndexKey;
import org.apache.polaris.persistence.nosql.api.index.IndexValueSerializer;

/**
 * Read-only view of a version 2 serialized index, see {@code V2-FORMAT.md}.
 *
 * <p>The constructor only validates the header and the block directory. Point lookups use a binary
 * search over the first keys of the blocks in the directory, followed by a binary search within one
 * block. Blocks are validated when they are accessed for the first time.
 */
final class ReadOnlyV2IndexImpl<V> extends AbstractReadOnlyIndex<V> {
  private static final VarHandle BLOCK = MethodHandles.arrayElementVarHandle(Block[].class);
  private static final VarHandle FIRST_KEY = MethodHandles.arrayElementVarHandle(IndexKey[].class);

  private final int directoryOffset;
  private final int blockCount;
  private final int descriptors;
  private final Block[] blocks;

  /** First keys of the blocks, decoded on first use, separate from the memoized keys of entries. */
  private final IndexKey[] firstKeys;

  /**
   * Validated layout of a block.
   *
   * @param index index of the block in the directory
   * @param first ordinal of the first entry
   * @param count number of entries
   * @param start position of the block flags
   * @param end position after the last value
   * @param keyEnds position of the key-end table
   * @param keyWidth width of the key-end offsets
   * @param keyRecords position of the first key record
   * @param keyBytes total size of the key records
   * @param valueEnds position of the value-end table, only used without {@code stride}
   * @param valueWidth width of the value-end offsets
   * @param values position of the first value
   * @param stride whether all values have the same size
   * @param valueSize the size of each value, only used with {@code stride}
   */
  record Block(
      int index,
      int first,
      int count,
      int start,
      int end,
      int keyEnds,
      int keyWidth,
      int keyRecords,
      int keyBytes,
      int valueEnds,
      int valueWidth,
      int values,
      boolean stride,
      int valueSize) {}

  ReadOnlyV2IndexImpl(ByteBuffer serialized, IndexValueSerializer<V> serializer) {
    this(serialized.slice(), serializer, entryCount(serialized));
  }

  private ReadOnlyV2IndexImpl(ByteBuffer source, IndexValueSerializer<V> serializer, int count) {
    super(source, serializer, count);
    var limit = source.limit();
    var body = V2IndexFormat.fileHeaderSize(count);
    checkArgument(limit >= body + DIRECTORY_HEADER, "Truncated V2 index");
    directoryOffset = source.getInt(body - DIRECTORY_POINTER);
    checkArgument(
        directoryOffset >= body && directoryOffset <= limit - DIRECTORY_HEADER,
        "Invalid directory offset");
    blockCount = source.getInt(directoryOffset);
    checkArgument(
        blockCount >= 0 && blockCount <= count && (blockCount == 0) == (count == 0),
        "Invalid block count");
    descriptors = directoryOffset + DIRECTORY_HEADER;
    var firstKeys = (long) descriptors + (long) blockCount * DESCRIPTOR;
    checkArgument(firstKeys <= limit, "Truncated directory");
    checkArgument(
        blockCount != 0 || (directoryOffset == body && firstKeys == limit), "Invalid empty index");

    var previousStart = 0;
    var previousOrdinal = 0;
    var previousKey = 0;
    for (var i = 0; i < blockCount; i++) {
      var start = blockStart(i);
      var ordinal = firstOrdinal(i);
      var key = firstKeyStart(i);
      if (i == 0) {
        checkArgument(
            start == body && ordinal == 0 && key == firstKeys, "Invalid first block descriptor");
      } else {
        checkArgument(
            start > previousStart && ordinal > previousOrdinal && key > previousKey,
            "Invalid block descriptor");
      }
      checkArgument(
          start < directoryOffset
              && ordinal < count
              && ordinal - previousOrdinal <= MAX_BLOCK_ENTRIES
              && key < limit,
          "Invalid block descriptor");
      previousStart = start;
      previousOrdinal = ordinal;
      previousKey = key;
    }
    checkArgument(count - previousOrdinal <= MAX_BLOCK_ENTRIES, "Invalid block descriptor");
    blocks = new Block[blockCount];
    this.firstKeys = new IndexKey[blockCount];
  }

  private static int entryCount(ByteBuffer serialized) {
    var position = serialized.position();
    checkArgument(
        serialized.hasRemaining() && serialized.get(position) == V2IndexFormat.VERSION,
        "Unexpected index version");
    var count = varIntAt(serialized, position + 1);
    checkArgument(count <= serialized.remaining(), "Invalid entry count");
    return count;
  }

  // Directory

  private int descriptor(int block, int field) {
    return source.getInt(descriptors + block * DESCRIPTOR + field * Integer.BYTES);
  }

  private int blockStart(int block) {
    return descriptor(block, 0);
  }

  private int firstOrdinal(int block) {
    return descriptor(block, 1);
  }

  private int firstKeyStart(int block) {
    return descriptor(block, 2);
  }

  private int firstKeyEnd(int block) {
    return block + 1 == blockCount ? source.limit() : firstKeyStart(block + 1);
  }

  int blockCount() {
    return blockCount;
  }

  /** Returns the encoded first key of the block. */
  ByteBuffer firstKeyBytes(int block) {
    return source.duplicate().limit(firstKeyEnd(block)).position(firstKeyStart(block)).slice();
  }

  /** Returns the first key of the block. */
  private IndexKey firstKey(int block) {
    var key = (IndexKey) FIRST_KEY.getVolatile(firstKeys, block);
    if (key == null) {
      var start = firstKeyStart(block);
      var end = firstKeyEnd(block);
      checkArgument(end - start <= IndexImpl.MAX_KEY_BYTES, "Invalid first key");
      key = deserializeKey(source.duplicate().limit(end).position(start), "Invalid first key");
      var existing = (IndexKey) FIRST_KEY.compareAndExchange(firstKeys, block, null, key);
      if (existing != null) {
        key = existing;
      }
    }
    return key;
  }

  /** Returns the last block whose first key is less than or equal to the given key, or -1. */
  int blockForKey(IndexKey key) {
    var low = 0;
    var high = blockCount - 1;
    while (low <= high) {
      var mid = (low + high) >>> 1;
      if (firstKey(mid).compareTo(key) <= 0) {
        low = mid + 1;
      } else {
        high = mid - 1;
      }
    }
    return high;
  }

  private int blockForOrdinal(int ordinal) {
    var low = 0;
    var high = blockCount - 1;
    while (low <= high) {
      var mid = (low + high) >>> 1;
      if (firstOrdinal(mid) <= ordinal) {
        low = mid + 1;
      } else {
        high = mid - 1;
      }
    }
    return high;
  }

  // Blocks

  Block block(int index) {
    var block = (Block) BLOCK.getVolatile(blocks, index);
    if (block == null) {
      block = parseBlock(index);
      var existing = (Block) BLOCK.compareAndExchange(blocks, index, null, block);
      if (existing != null) {
        block = existing;
      }
    }
    return block;
  }

  private Block parseBlock(int index) {
    var start = blockStart(index);
    var end = index + 1 == blockCount ? directoryOffset : blockStart(index + 1);
    var first = firstOrdinal(index);
    var count = (index + 1 == blockCount ? this.count : firstOrdinal(index + 1)) - first;

    var flags = Byte.toUnsignedInt(source.get(start));
    checkArgument((flags & UNSUPPORTED_BLOCK_FLAGS) == 0, "Unsupported block encoding");
    var stride = (flags & STRIDE_VALUES) != 0;
    checkArgument(
        !stride || (flags & (VALUE_END_WIDTH_4 | VALUE_END_WIDTH_1)) == 0,
        "Value-width flags with STRIDE");
    var keyWidth = widthFromFlags(flags, KEY_END_WIDTH_4, KEY_END_WIDTH_1);
    var valueWidth = widthFromFlags(flags, VALUE_END_WIDTH_4, VALUE_END_WIDTH_1);

    var keyEnds = start + BLOCK_HEADER;
    var keyRecords = keyEnds + (long) (count - 1) * keyWidth;
    checkArgument(keyRecords <= end, "Truncated block");
    var keyBytes = count == 1 ? 0 : offsetAt(source, (int) keyRecords - keyWidth, keyWidth);
    if (keyWidth == 4) {
      // Unlike narrower ends, 4-byte ends can be negative, which the checks when accessing a key
      // record do not detect. Key records are not empty, so the key ends must increase.
      var previous = 0;
      for (var slot = 1; slot < count; slot++) {
        var keyEnd = offsetAt(source, keyEnds + (slot - 1) * keyWidth, keyWidth);
        checkArgument(keyEnd > previous, "Invalid key end");
        previous = keyEnd;
      }
    }
    var valueEnds = keyRecords + keyBytes;
    checkArgument(keyBytes >= 0 && valueEnds <= end, "Truncated block");
    var values = stride ? valueEnds : valueEnds + (long) count * valueWidth;
    checkArgument(values <= end, "Truncated block");
    var valueBytes = end - (int) values;
    if (stride) {
      checkArgument(valueBytes % count == 0, "Invalid value size");
    } else {
      checkArgument(
          offsetAt(source, (int) values - valueWidth, valueWidth) == valueBytes,
          "Invalid value size");
      if (valueWidth == 4) {
        // Values can be empty, so the value ends must not decrease.
        var previous = 0;
        for (var slot = 0; slot < count; slot++) {
          var valueEnd = offsetAt(source, (int) valueEnds + slot * valueWidth, valueWidth);
          checkArgument(valueEnd >= previous, "Invalid value end");
          previous = valueEnd;
        }
      }
    }
    return new Block(
        index,
        first,
        count,
        start,
        end,
        keyEnds,
        keyWidth,
        (int) keyRecords,
        keyBytes,
        (int) valueEnds,
        valueWidth,
        (int) values,
        stride,
        stride ? valueBytes / count : 0);
  }

  Block blockOf(int ordinal) {
    return block(blockForOrdinal(ordinal));
  }

  /** Start of the key record of the entry in the given slot, which must be greater than 0. */
  int keyRecordStart(Block block, int slot) {
    return block.keyRecords
        + (slot == 1
            ? 0
            : offsetAt(source, block.keyEnds + (slot - 2) * block.keyWidth, block.keyWidth));
  }

  int keyRecordEnd(Block block, int slot) {
    var end = offsetAt(source, block.keyEnds + (slot - 1) * block.keyWidth, block.keyWidth);
    checkArgument(end <= block.keyBytes, "Invalid key record");
    return block.keyRecords + end;
  }

  int valueStart(Block block, int slot) {
    if (block.stride) {
      return block.values + slot * block.valueSize;
    }
    return block.values
        + (slot == 0
            ? 0
            : offsetAt(source, block.valueEnds + (slot - 1) * block.valueWidth, block.valueWidth));
  }

  int valueEnd(Block block, int slot) {
    if (block.stride) {
      return block.values + (slot + 1) * block.valueSize;
    }
    var end =
        block.values
            + offsetAt(source, block.valueEnds + slot * block.valueWidth, block.valueWidth);
    checkArgument(end <= block.end, "Invalid value end");
    return end;
  }

  // Keys

  /**
   * Writes the encoded key of the entry in the given slot to the start of {@code target}, and
   * returns its length. The capacity of {@code target} must be at least the length of the first key
   * of the block plus the size of its key records, or {@link IndexImpl#MAX_KEY_BYTES}.
   *
   * <p>Starts at the nearest preceding key record that does not retain a prefix, or at the first
   * key of the block, and applies the key records up to the requested one.
   */
  int encodedKey(Block block, int slot, ByteBuffer target) {
    target.clear();
    var restart = slot;
    while (restart > 0 && varIntAt(source, keyRecordStart(block, restart)) != 0) {
      restart--;
    }
    var length = 0;
    if (restart == 0) {
      var start = firstKeyStart(block.index);
      length = firstKeyEnd(block.index) - start;
      checkArgument(length <= IndexImpl.MAX_KEY_BYTES, "Invalid first key");
      target.put(0, source, start, length);
      restart = 1;
    }
    for (var i = restart; i <= slot; i++) {
      length = applyKeyRecord(block, i, target, length);
    }
    return length;
  }

  /**
   * Applies the key record of the entry in the given slot to the previous key in {@code target},
   * which has the given length, and returns the length of the resulting key.
   */
  int applyKeyRecord(Block block, int slot, ByteBuffer target, int previousLength) {
    var start = keyRecordStart(block, slot);
    var end = keyRecordEnd(block, slot);
    var retained = varIntAt(source, start);
    var suffixStart = start + varIntLen(retained);
    var suffixLength = end - suffixStart;
    checkArgument(
        retained <= previousLength
            && suffixLength > 0
            && retained + suffixLength <= IndexImpl.MAX_KEY_BYTES,
        "Invalid key record");
    target.clear().put(retained, source, suffixStart, suffixLength);
    return retained + suffixLength;
  }

  /** Deserializes a key that must use exactly the remaining bytes. */
  private static IndexKey deserializeKey(ByteBuffer bytes, String message) {
    IndexKey key;
    try {
      key = IndexKey.deserializeKey(bytes);
    } catch (BufferUnderflowException e) {
      throw new IllegalArgumentException(message, e);
    }
    checkArgument(key != null && !bytes.hasRemaining(), message);
    return key;
  }

  /** Returns the validated, encoded key at the given ordinal as a new array. */
  byte[] encodedKey(int ordinal) {
    var key = keyAt(ordinal);
    var bytes = new byte[key.serializedSize()];
    key.serialize(ByteBuffer.wrap(bytes));
    return bytes;
  }

  private IndexKey decodeKey(Block block, int slot, ByteBuffer scratch) {
    if (slot == 0) {
      return firstKey(block.index);
    }
    var length = encodedKey(block, slot, scratch);
    return deserializeKey(scratch.clear().limit(length), "Invalid key record");
  }

  @Override
  IndexKey decodeKey(int ordinal) {
    var block = blockOf(ordinal);
    var slot = ordinal - block.first;
    if (slot == 0) {
      return firstKey(block.index);
    }
    var scratch = IndexKeyBufferPool.acquire();
    try {
      return decodeKey(block, slot, scratch);
    } finally {
      IndexKeyBufferPool.release(scratch);
    }
  }

  @Override
  int search(IndexKey key) {
    if (count == 0) {
      return -1;
    }
    var block = block(Math.max(0, blockForKey(key)));
    var low = block.first;
    var high = block.first + block.count - 1;
    ByteBuffer scratch = null;
    try {
      while (low <= high) {
        var mid = (low + high) >>> 1;
        var slot = mid - block.first;
        var probe = slot == 0 ? firstKey(block.index) : cachedKey(mid);
        if (probe == null) {
          if (scratch == null) {
            scratch = IndexKeyBufferPool.acquire();
          }
          probe = memoizeKey(mid, decodeKey(block, slot, scratch));
        }
        var compare = probe.compareTo(key);
        if (compare < 0) {
          low = mid + 1;
        } else if (compare > 0) {
          high = mid - 1;
        } else {
          return mid;
        }
      }
      return -low - 1;
    } finally {
      if (scratch != null) {
        IndexKeyBufferPool.release(scratch);
      }
    }
  }

  @Override
  ByteBuffer valueBytes(int ordinal) {
    var block = blockOf(ordinal);
    var slot = ordinal - block.first;
    return source.duplicate().limit(valueEnd(block, slot)).position(valueStart(block, slot));
  }

  /**
   * Iterates sequentially. Within a block, each key only needs the previous key and its own key
   * record.
   */
  @Override
  Iterator<InternalIndexElement<V>> forward(int from, int to) {
    return new AbstractIterator<>() {
      private int next = from;
      private Block block;
      // Grows on demand, most keys are much shorter than the maximum key size
      private ByteBuffer keyBuffer = ByteBuffer.allocate(64);
      private int keyLength;

      @Override
      protected InternalIndexElement<V> computeNext() {
        if (next >= to) {
          return endOfData();
        }
        var ordinal = next++;
        if (block == null || ordinal >= block.first + block.count) {
          block = blockOf(ordinal);
        }
        var slot = ordinal - block.first;
        if (ordinal == from || slot == 0) {
          // No key of the block is longer than its first key with all key records
          var firstKeyLength = firstKeyEnd(block.index) - firstKeyStart(block.index);
          ensureCapacity(Math.min(IndexImpl.MAX_KEY_BYTES, firstKeyLength + block.keyBytes));
          keyLength = encodedKey(block, slot, keyBuffer);
        } else {
          keyLength = applyKeyRecord(block, slot, keyBuffer, keyLength);
        }
        var key = cachedKey(ordinal);
        if (key == null) {
          key = deserializeKey(keyBuffer.clear().limit(keyLength), "Invalid key record");
        }
        return element(key, ordinal);
      }

      // Grows the key buffer, keeping the current key, up to the maximum key size
      private void ensureCapacity(int capacity) {
        if (capacity > keyBuffer.capacity()) {
          var grown =
              ByteBuffer.allocate(
                  Math.min(IndexImpl.MAX_KEY_BYTES, Math.max(capacity, 2 * keyBuffer.capacity())));
          grown.put(0, keyBuffer, 0, keyLength);
          keyBuffer = grown;
        }
      }
    };
  }

  /**
   * Iterates backwards. The keys of a block are decoded forwards, from the first requested entry of
   * the block, because each key record depends on the previous key.
   */
  @Override
  Iterator<InternalIndexElement<V>> reverse(int from, int to) {
    return new AbstractIterator<>() {
      private int next = to - 1;
      private IndexKey[] keys;
      private int keysFirst;

      @Override
      protected InternalIndexElement<V> computeNext() {
        if (next < from) {
          return endOfData();
        }
        var ordinal = next--;
        if (keys == null || ordinal < keysFirst) {
          var block = blockOf(ordinal);
          keysFirst = Math.max(from, block.first);
          keys = decodeKeys(block, keysFirst - block.first, ordinal - block.first);
        }
        var key = cachedKey(ordinal);
        return element(key != null ? key : keys[ordinal - keysFirst], ordinal);
      }
    };
  }

  /** Decodes the keys of the slots {@code [fromSlot, toSlot]} of the given block. */
  private IndexKey[] decodeKeys(Block block, int fromSlot, int toSlot) {
    var keys = new IndexKey[toSlot - fromSlot + 1];
    var scratch = IndexKeyBufferPool.acquire();
    try {
      var length = encodedKey(block, fromSlot, scratch);
      for (var slot = fromSlot; slot <= toSlot; slot++) {
        if (slot > fromSlot) {
          length = applyKeyRecord(block, slot, scratch, length);
        }
        keys[slot - fromSlot] = deserializeKey(scratch.clear().limit(length), "Invalid key record");
      }
      return keys;
    } finally {
      IndexKeyBufferPool.release(scratch);
    }
  }
}
