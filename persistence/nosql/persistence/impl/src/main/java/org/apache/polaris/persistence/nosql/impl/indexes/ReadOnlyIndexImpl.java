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
import static java.util.Objects.requireNonNull;
import static org.apache.polaris.persistence.varint.VarInt.readVarInt;

import com.google.common.collect.AbstractIterator;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Iterator;
import org.apache.polaris.persistence.nosql.api.index.IndexKey;
import org.apache.polaris.persistence.nosql.api.index.IndexValueSerializer;
import org.jspecify.annotations.Nullable;

/**
 * Read-only view of a version 1 serialized index, see {@code V1-FORMAT.md} in this module for the
 * format.
 *
 * <p>Unlike {@link IndexImpl}, this class does not create an object per entry. The constructor
 * scans the serialized index once and records three {@code int}s per entry in {@link #entries}:
 *
 * <ol>
 *   <li>The lengths of the entry's key: bits 19-31 hold the number of key bytes shared with the
 *       previous key (the prefix), bits 13-18 the number of bytes of the var-int that precedes the
 *       key, and bits 0-12 the number of key bytes stored for this entry (the suffix). {@link
 *       IndexImpl#MAX_KEY_BYTES} fits into 13 bits.
 *   <li>The offset of the entry's value, which is also the end of its key suffix.
 *   <li>The ordinal of the nearest preceding entry that stores a part of this entry's prefix, or
 *       {@code -1} if the prefix is empty. Following these ordinals reconstructs the full key with
 *       few steps, as in {@code IndexImpl.cutPredecessor()}.
 * </ol>
 *
 * <p>The end of a value is the start of the next entry's var-int, or the end of the index.
 *
 * <p>Keys and values are decoded on demand. Keys decoded by searches and all decoded values are
 * memoized by {@link AbstractReadOnlyIndex}.
 */
final class ReadOnlyIndexImpl<V> extends AbstractReadOnlyIndex<V> {
  private static final int STRIDE = 3;
  private static final int LENGTHS = 0;
  private static final int VALUE_OFFSET = 1;
  private static final int PREDECESSOR = 2;

  private static final int SUFFIX_BITS = 13;
  private static final int SUFFIX_MASK = (1 << SUFFIX_BITS) - 1;
  private static final int VAR_INT_BITS = 6;
  private static final int VAR_INT_MASK = (1 << VAR_INT_BITS) - 1;
  private static final int PREFIX_SHIFT = SUFFIX_BITS + VAR_INT_BITS;

  private final int[] entries;

  ReadOnlyIndexImpl(ByteBuffer serialized, IndexValueSerializer<V> serializer) {
    this(serialized.slice(), serializer, entryCount(serialized));
  }

  private ReadOnlyIndexImpl(ByteBuffer source, IndexValueSerializer<V> serializer, int count) {
    super(source, serializer, count);
    entries = new int[Math.multiplyExact(count, STRIDE)];

    var scan = source.duplicate();
    scan.get();
    readVarInt(scan);
    var previousKeyLength = 0;
    var predecessor = -1;
    for (var i = 0; i < count; i++) {
      var varIntOffset = scan.position();
      var strip = i == 0 ? 0 : readVarInt(scan);
      checkArgument(strip >= 0 && strip <= previousKeyLength, "Invalid prefix length");
      var prefix = previousKeyLength - strip;
      var keyOffset = scan.position();
      var varIntLength = keyOffset - varIntOffset;
      checkArgument(varIntLength <= VAR_INT_MASK, "Invalid var-int length");
      IndexKey.skip(scan);
      var valueOffset = scan.position();
      serializer.skip(scan);
      checkArgument(scan.position() >= valueOffset, "Invalid value length");
      var suffix = valueOffset - keyOffset;
      checkArgument(suffix <= IndexImpl.MAX_KEY_BYTES - prefix, "Key too large");

      if (prefix != 0 && predecessor >= 0) {
        if (prefixAt(predecessor) < prefix) {
          predecessor = i - 1;
        } else {
          while (predecessorAt(predecessor) >= 0
              && prefixAt(predecessorAt(predecessor)) >= prefix) {
            predecessor = predecessorAt(predecessor);
          }
        }
      }

      var offset = i * STRIDE;
      entries[offset + LENGTHS] = (prefix << PREFIX_SHIFT) | (varIntLength << SUFFIX_BITS) | suffix;
      entries[offset + VALUE_OFFSET] = valueOffset;
      entries[offset + PREDECESSOR] = prefix == 0 ? -1 : predecessor;

      if (prefix == 0 || prefixAt(predecessor) > prefix) {
        predecessor = i;
      }
      previousKeyLength = prefix + suffix;
    }
    checkArgument(!scan.hasRemaining(), "Entry count does not match payload");
  }

  private static int entryCount(ByteBuffer serialized) {
    var scan = serialized.duplicate();
    checkArgument(
        scan.get() == IndexImpl.VERSION,
        "Unsupported serialized representation of KeyIndexSegment");
    var count = readVarInt(scan);
    checkArgument(count >= 0 && count <= scan.remaining(), "Invalid entry count");
    return count;
  }

  private int prefixAt(int ordinal) {
    return entries[ordinal * STRIDE + LENGTHS] >>> PREFIX_SHIFT;
  }

  private int suffixAt(int ordinal) {
    return entries[ordinal * STRIDE + LENGTHS] & SUFFIX_MASK;
  }

  private int valueOffsetAt(int ordinal) {
    return entries[ordinal * STRIDE + VALUE_OFFSET];
  }

  private int keyOffsetAt(int ordinal) {
    return valueOffsetAt(ordinal) - suffixAt(ordinal);
  }

  private int valueEndAt(int ordinal) {
    var next = ordinal + 1;
    if (next == count) {
      return source.limit();
    }
    var varIntLength = (entries[next * STRIDE + LENGTHS] >>> SUFFIX_BITS) & VAR_INT_MASK;
    return keyOffsetAt(next) - varIntLength;
  }

  private int predecessorAt(int ordinal) {
    return entries[ordinal * STRIDE + PREDECESSOR];
  }

  private int keyLengthAt(int ordinal) {
    return prefixAt(ordinal) + suffixAt(ordinal);
  }

  /** Writes the full serialized key of the given entry to the beginning of {@code target}. */
  private void reconstructKey(int ordinal, byte[] target) {
    var prefix = prefixAt(ordinal);
    var remaining = prefix;
    for (var p = predecessorAt(ordinal); p >= 0 && remaining > 0; p = predecessorAt(p)) {
      var predecessorPrefix = prefixAt(p);
      var take = remaining - predecessorPrefix;
      if (take > 0) {
        source.get(keyOffsetAt(p), target, predecessorPrefix, take);
        remaining = predecessorPrefix;
      }
    }
    checkArgument(remaining == 0, "Incomplete predecessor chain");
    source.get(keyOffsetAt(ordinal), target, prefix, suffixAt(ordinal));
  }

  /**
   * Decodes the key of the given entry. Keys with a prefix are reconstructed in {@code scratch},
   * which must be a buffer from {@link IndexKeyBufferPool} and may only be {@code null} for keys
   * without a prefix.
   */
  private IndexKey decodeKey(int ordinal, @Nullable ByteBuffer scratch) {
    ByteBuffer serializedKey;
    if (prefixAt(ordinal) == 0) {
      serializedKey =
          source.duplicate().limit(valueOffsetAt(ordinal)).position(keyOffsetAt(ordinal));
    } else {
      reconstructKey(ordinal, requireNonNull(scratch).array());
      serializedKey = scratch.clear().limit(keyLengthAt(ordinal));
    }
    return requireNonNull(IndexKey.deserializeKey(serializedKey));
  }

  @Override
  IndexKey decodeKey(int ordinal) {
    if (prefixAt(ordinal) == 0) {
      return decodeKey(ordinal, null);
    }
    var scratch = IndexKeyBufferPool.acquire();
    try {
      return decodeKey(ordinal, scratch);
    } finally {
      IndexKeyBufferPool.release(scratch);
    }
  }

  @Override
  int search(IndexKey key) {
    var low = 0;
    var high = count - 1;
    ByteBuffer scratch = null;
    try {
      while (low <= high) {
        var mid = (low + high) >>> 1;
        var probe = cachedKey(mid);
        if (probe == null) {
          if (scratch == null && prefixAt(mid) != 0) {
            scratch = IndexKeyBufferPool.acquire();
          }
          probe = memoizeKey(mid, decodeKey(mid, scratch));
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
    return source.duplicate().limit(valueEndAt(ordinal)).position(valueOffsetAt(ordinal));
  }

  /**
   * Iterates sequentially. Each key only needs the previous key and its own suffix, so the full key
   * is reconstructed only for the first entry.
   */
  @Override
  Iterator<InternalIndexElement<V>> forward(int from, int to) {
    return new AbstractIterator<>() {
      private int next = from;
      private byte[] keyBytes = new byte[0];
      private ByteBuffer keyBuffer = ByteBuffer.wrap(keyBytes);

      @Override
      protected InternalIndexElement<V> computeNext() {
        if (next >= to) {
          return endOfData();
        }
        var ordinal = next++;
        var length = keyLengthAt(ordinal);
        if (keyBytes.length < length) {
          keyBytes = Arrays.copyOf(keyBytes, Math.max(length, Math.max(32, keyBytes.length * 2)));
          keyBuffer = ByteBuffer.wrap(keyBytes);
        }
        if (ordinal == from) {
          reconstructKey(ordinal, keyBytes);
        } else {
          source.get(keyOffsetAt(ordinal), keyBytes, prefixAt(ordinal), suffixAt(ordinal));
        }
        var key = requireNonNull(IndexKey.deserializeKey(keyBuffer.clear().limit(length)));
        return element(key, ordinal);
      }
    };
  }
}
