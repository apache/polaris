<!--
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Index serialization version 2

Version 2 divides an ordered index into blocks and stores a directory with the first key of each
block. Readers can locate a block with a binary search over the directory, without scanning the
entries before it. Per-block key and value offsets allow decoding single entries. Writers can copy
unchanged blocks and unchanged entries when applying a few changes.

This can reduce read latency and allocations, especially for large indexes of which only a few
keys are accessed. Version 2 adds directory and offset metadata, so it is not smaller than
[version 1](V1-FORMAT.md) for every index.

This document specifies a single embedded index or stripe. See [V1](V1-FORMAT.md) for the
`varint` encoding, the encoding of a full key, key limits, ordering, and value serializers, which
are the same in both versions. `ReadOnlyV2IndexImpl` reads this format, `V2IndexWriter` writes it.

## Primitive encodings and overall layout

`u8` and `u16` are unsigned big-endian integers, `i32` is a big-endian integer that must not be
negative when used as a count or offset. Offsets are relative to the version byte.

```text
u8       version = 2
varint   total_entry_count
i32      directory_offset
bytes    blocks, in key order
bytes    directory
```

`total_entry_count` must be encoded with the minimal number of bytes, so that the position of
`directory_offset` follows from its value.

There is no magic field or checksum. The limit of the buffer is the end of the index. An empty
index contains the header and an empty directory.

`directory_offset` has a fixed width, so a writer can reserve its bytes before writing the blocks.
With a `varint`, a larger offset could need more bytes, which would move the blocks and change the
offset itself.

## Directory

```text
i32      block_count

repeat block_count times:
  i32    block_offset
  i32    first_entry_ordinal
  i32    first_key_offset

bytes    first keys, in block order
```

Ordinals are zero-based. The first block starts immediately after the header and its first ordinal
is zero. Block offsets, first ordinals and first-key offsets of later blocks strictly increase. A
block ends at the offset of the next block, the last block ends at `directory_offset`. The number of
entries of a block is the difference of the first ordinals, or of `total_entry_count` for the last
block. Each block contains 1 to 4096 entries. An empty index has no blocks.

The first keys follow the descriptors. Each first key ends at the offset of the next first key, the
last one at the end of the index. A first key is a full encoded key. It is not repeated in the block.

Each descriptor has exactly 12 bytes, so the descriptor of block `i` starts at
`directory_offset + 4 + 12 * i`. Readers find the block of a key with a binary search over the
first keys, and the block of an entry with a binary search over the first ordinals. Neither search
decodes the descriptors before the one it probes, or builds an offset table in memory. This is why
the descriptor fields are `i32` and not `varint`. `block_count` is read only once, its fixed width
keeps the directory header at a constant size.

## Blocks

For a block with `N` entries:

```text
u8       flags
uint     key_ends[N - 1]          # width selected by flags
bytes    key_records
uint     value_ends[N]            # only without the STRIDE flag
bytes    values
```

| Flag   | Meaning                                                 |
|--------|---------------------------------------------------------|
| `0x02` | Key ends have 4 bytes.                                  |
| `0x20` | Key ends have 1 byte. Without `0x02` and `0x20`, 2 bytes. |
| `0x04` | Value ends have 4 bytes.                                |
| `0x40` | Value ends have 1 byte. Without `0x04` and `0x40`, 2 bytes. |
| `0x10` | STRIDE: all values have the same length.                |

Both width flags of a pair must not be set. One- and two-byte ends are unsigned, four-byte ends
must not be negative. Ends are cumulative offsets relative to the start of their section. Key ends
strictly increase, because key records are not empty. Value ends do not decrease, values can be
empty.

The flags `0x01`, `0x08` and `0x80` are reserved. Readers reject blocks with these flags.

### Keys

There is no key record for entry zero, its key is the first key in the directory. For entries 1 to
`N - 1`, the key ends delimit the key records. The last key end is the size of the key records. A
block with one entry has no key ends and no key records.

A key record is:

```text
varint   retained_prefix_length
bytes    suffix
```

The key is the given number of bytes of the previous key, followed by the suffix. The suffix is not
empty. A retained prefix length of zero means that the record contains the full key. The `varint`
must be encoded with the minimal number of bytes.

Writers choose where to store full keys. Readers reconstruct a key from the nearest preceding full
key, or from the first key of the block. The current writer stores a full key for every eighth entry
of a block.

### Values

Values are opaque serializer bytes. Without the STRIDE flag, `N` cumulative value ends precede the
values. The first value starts at offset zero, the last value end is the size of the values. With the
STRIDE flag, there are no value ends, and all values have the size of the remaining block bytes
divided by `N`. The value-width flags must not be set with STRIDE. The current writer uses STRIDE
whenever all values of a block have the same size.

STRIDE is meant for blocks whose values all have the same serialized size, for example `ObjRef` values
that refer to objects of the same type, each with a single part. It omits the value ends, and a reader
computes the position of a value from its slot.

## Writer

The current writer stores up to 64 entries per block. Applying changes copies blocks without changes.
Blocks with changes are re-encoded, copying the key records and values of unchanged entries where
possible. A block that grows beyond 64 entries is split, a block without entries is removed.

## Version selection

`polaris.persistence.nosql.preferred-index-write-version` selects the version of new indexes and of
version 1 indexes when they are changed. Indexes in version 2 are never rewritten in version 1, and
all indexes of a container with a version 2 embedded index are written in version 2.

## Validation

Readers validate the header and the directory when an index is loaded. Blocks are validated when
they are accessed for the first time, and keys when they are decoded. Value serializers validate
values.

## Alternatives not implemented

The following encodings are not implemented to keep the format and its implementation small. The
reserved block flags leave room to add the block encodings, if they turn out to be beneficial. A
different directory encoding requires a new format version.

* Keys sharing a common block prefix, stored once per block, either with or without front coding of
  the remaining key bytes.
* Prefix compression of the first keys in the directory.
* Splitting blocks into equally sized blocks instead of full blocks and a remainder.
