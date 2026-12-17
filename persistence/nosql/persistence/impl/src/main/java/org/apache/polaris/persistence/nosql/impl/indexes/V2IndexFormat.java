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
import static org.apache.polaris.persistence.varint.VarInt.varIntLen;

import java.nio.ByteBuffer;
import java.util.Arrays;
import org.apache.polaris.persistence.nosql.api.index.IndexKey;

/**
 * Constants and helpers for the version 2 index serialization format, which is specified in {@code
 * V2-FORMAT.md}.
 */
final class V2IndexFormat {
  private V2IndexFormat() {}

  static final int VERSION = 2;

  /** Size of the {@code i32} directory offset that follows the entry count. */
  static final int DIRECTORY_POINTER = Integer.BYTES;

  /** Size of the directory header, the {@code i32} block count. */
  static final int DIRECTORY_HEADER = Integer.BYTES;

  /** Size of a block descriptor: block offset, first ordinal and first-key offset. */
  static final int DESCRIPTOR = 3 * Integer.BYTES;

  static final int MAX_BLOCK_ENTRIES = 4096;

  /** Size of the {@code u8} block flags. */
  static final int BLOCK_HEADER = 1;

  // Block flags, see V2-FORMAT.md
  static final int KEY_END_WIDTH_4 = 0x02;
  static final int KEY_END_WIDTH_1 = 0x20;
  static final int VALUE_END_WIDTH_4 = 0x04;
  static final int VALUE_END_WIDTH_1 = 0x40;
  static final int STRIDE_VALUES = 0x10;

  /** Reserved block flags, which readers reject. */
  static final int UNSUPPORTED_BLOCK_FLAGS = 0x89;

  /**
   * Writer settings. Readers accept up to {@link #MAX_BLOCK_ENTRIES} entries per block and any
   * distance between full keys.
   */
  record Options(int blockEntries, int keyRestart) {
    Options {
      checkArgument(blockEntries > 0 && blockEntries <= MAX_BLOCK_ENTRIES, "Invalid block entries");
      checkArgument(keyRestart > 0, "Invalid key restart interval");
    }
  }

  static final Options DEFAULT = new Options(64, 8);

  static int fileHeaderSize(int entryCount) {
    return 1 + varIntLen(entryCount) + DIRECTORY_POINTER;
  }

  /**
   * Upper bound of the serialized size of an index with only the given entry, see {@link
   * IndexImpl#singleEntrySerializedSizeUpperBound(IndexKey, int)}.
   */
  static long singleEntrySerializedSizeUpperBound(IndexKey key, int valueSerializedSize) {
    return (long) fileHeaderSize(1)
        + DIRECTORY_HEADER
        + DESCRIPTOR
        + key.serializedSize()
        + BLOCK_HEADER
        + Integer.BYTES
        + valueSerializedSize;
  }

  /** The smallest width of an unsigned offset that can represent {@code maxValue}. */
  static int width(int maxValue) {
    return maxValue <= 0xff ? 1 : maxValue <= 0xffff ? 2 : 4;
  }

  /** Returns the block flags for the given key-end and value-end widths. */
  static int widthFlags(int keyWidth, int valueWidth) {
    return switch (keyWidth) {
          case 1 -> KEY_END_WIDTH_1;
          case 2 -> 0;
          default -> KEY_END_WIDTH_4;
        }
        | switch (valueWidth) {
          case 1 -> VALUE_END_WIDTH_1;
          case 2 -> 0;
          default -> VALUE_END_WIDTH_4;
        };
  }

  /** Returns the offset width encoded by a pair of width flags. */
  static int widthFromFlags(int flags, int width4, int width1) {
    var wide = (flags & width4) != 0;
    var narrow = (flags & width1) != 0;
    checkArgument(!(wide && narrow), "Conflicting width flags");
    return wide ? 4 : narrow ? 1 : 2;
  }

  static void putOffset(ByteBuffer target, int value, int width) {
    switch (width) {
      case 1 -> target.put((byte) value);
      case 2 -> target.putShort((short) value);
      default -> target.putInt(value);
    }
  }

  static int offsetAt(ByteBuffer source, int position, int width) {
    return switch (width) {
      case 1 -> Byte.toUnsignedInt(source.get(position));
      case 2 -> Short.toUnsignedInt(source.getShort(position));
      default -> source.getInt(position);
    };
  }

  /**
   * Reads the canonically encoded, nonnegative var-int at the given absolute position. The encoded
   * length is {@link org.apache.polaris.persistence.varint.VarInt#varIntLen(long)} of the result.
   */
  static int varIntAt(ByteBuffer source, int position) {
    var value = 0L;
    for (var shift = 0; shift < 35; shift += 7) {
      checkArgument(position < source.limit(), "Truncated var-int");
      var b = source.get(position++);
      value |= (long) (b & 0x7f) << shift;
      if (b >= 0) {
        checkArgument(
            value <= Integer.MAX_VALUE && varIntLen(value) == shift / 7 + 1, "Invalid var-int");
        return (int) value;
      }
    }
    throw new IllegalArgumentException("Invalid var-int");
  }

  /** Returns the length of the common prefix of two byte arrays. */
  static int commonPrefix(byte[] first, byte[] second) {
    var mismatch = Arrays.mismatch(first, second);
    return mismatch < 0 ? first.length : mismatch;
  }
}
