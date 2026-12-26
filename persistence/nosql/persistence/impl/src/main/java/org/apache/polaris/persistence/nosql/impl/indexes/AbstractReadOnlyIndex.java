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
import static java.util.Objects.checkIndex;

import com.google.common.collect.AbstractIterator;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.util.AbstractList;
import java.util.Iterator;
import java.util.List;
import org.apache.polaris.persistence.nosql.api.index.IndexKey;
import org.apache.polaris.persistence.nosql.api.index.IndexValueSerializer;
import org.apache.polaris.persistence.nosql.api.obj.ObjRef;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

/**
 * Base class for read-only index views over serialized index bytes.
 *
 * <p>Entries are addressed by their zero-based ordinal. Subclasses locate entries and decode keys
 * and value boundaries from the serialized representation. This class implements the {@link
 * IndexSpi} contract on top of that, including bounded iteration and per-view memoization of
 * decoded values.
 *
 * <p>Read-only views are safe for concurrent use, as required by {@link
 * org.apache.polaris.persistence.nosql.api.index.Index}. Memoized keys and values are stored in
 * lazily allocated pages of {@value #PAGE_SIZE} slots and published using compare-and-exchange.
 * Concurrent cache misses may decode the same key or value more than once, but all readers observe
 * the instance that has been published first.
 *
 * <p>The serialized bytes are borrowed: callers must not modify them while the view is in use.
 * Subclasses must only use absolute {@link ByteBuffer} accessors or private duplicates of {@link
 * #source}, never its position or limit.
 */
abstract class AbstractReadOnlyIndex<V> implements IndexSpi<V> {
  private static final int PAGE_SHIFT = 6;
  private static final int PAGE_SIZE = 1 << PAGE_SHIFT;
  private static final int PAGE_MASK = PAGE_SIZE - 1;
  private static final VarHandle SLOT = MethodHandles.arrayElementVarHandle(Object[].class);

  /** Placeholder for memoized {@code null} values. */
  private static final Object NULL_VALUE = new Object();

  final ByteBuffer source;
  final IndexValueSerializer<V> serializer;
  final int count;

  private final Object[][] keyPages;
  private final Object[][] valuePages;
  private volatile ObjRef objRef;

  AbstractReadOnlyIndex(ByteBuffer source, IndexValueSerializer<V> serializer, int count) {
    this.source = source;
    this.serializer = serializer;
    this.count = count;
    var pages = (int) (((long) count + PAGE_SIZE - 1) >>> PAGE_SHIFT);
    this.keyPages = new Object[pages][];
    this.valuePages = new Object[pages][];
  }

  /**
   * Searches for the given key, memoizing the keys decoded during the search.
   *
   * @return the ordinal of the key, if present, otherwise {@code -(insertion point) - 1}, like
   *     {@link java.util.Collections#binarySearch(List, Object)}
   */
  abstract int search(IndexKey key);

  /** Decodes the key at the given ordinal, without memoizing it. */
  abstract IndexKey decodeKey(int ordinal);

  /** Returns a new buffer that contains exactly the serialized value at the given ordinal. */
  abstract ByteBuffer valueBytes(int ordinal);

  /** Returns an iterator over the entries in the ordinal range {@code [from, to)}, ascending. */
  abstract Iterator<InternalIndexElement<V>> forward(int from, int to);

  /** Returns an iterator over the entries in the ordinal range {@code [from, to)}, descending. */
  Iterator<InternalIndexElement<V>> reverse(int from, int to) {
    return new AbstractIterator<>() {
      private int next = to - 1;

      @Override
      protected InternalIndexElement<V> computeNext() {
        if (next < from) {
          return endOfData();
        }
        var ordinal = next--;
        return element(keyAt(ordinal), ordinal);
      }
    };
  }

  // Key memoization

  final @Nullable IndexKey cachedKey(int ordinal) {
    var page = (Object[]) SLOT.getVolatile(keyPages, ordinal >>> PAGE_SHIFT);
    return page == null ? null : (IndexKey) SLOT.getVolatile(page, ordinal & PAGE_MASK);
  }

  final IndexKey memoizeKey(int ordinal, IndexKey key) {
    var existing = SLOT.compareAndExchange(page(keyPages, ordinal), ordinal & PAGE_MASK, null, key);
    return existing == null ? key : (IndexKey) existing;
  }

  final IndexKey keyAt(int ordinal) {
    var key = cachedKey(ordinal);
    return key != null ? key : decodeKey(ordinal);
  }

  // Value memoization

  private Object valueState(int ordinal) {
    var page = page(valuePages, ordinal);
    var slot = ordinal & PAGE_MASK;
    var value = SLOT.getVolatile(page, slot);
    if (value == null) {
      V decoded = serializer.deserialize(valueBytes(ordinal));
      value = decoded == null ? NULL_VALUE : decoded;
      var existing = SLOT.compareAndExchange(page, slot, null, value);
      if (existing != null) {
        value = existing;
      }
    }
    return value;
  }

  @SuppressWarnings("unchecked")
  final @Nullable V valueAt(int ordinal) {
    var value = valueState(ordinal);
    return value == NULL_VALUE ? null : (V) value;
  }

  final boolean hasValueAt(int ordinal) {
    var page = (Object[]) SLOT.getVolatile(valuePages, ordinal >>> PAGE_SHIFT);
    var value = page == null ? null : SLOT.getVolatile(page, ordinal & PAGE_MASK);
    if (value == null) {
      return !serializer.isNullSerialized(valueBytes(ordinal));
    }
    return value != NULL_VALUE;
  }

  private static Object[] page(Object[][] pages, int ordinal) {
    var index = ordinal >>> PAGE_SHIFT;
    var page = (Object[]) SLOT.getVolatile(pages, index);
    if (page == null) {
      page = new Object[PAGE_SIZE];
      var existing = (Object[]) SLOT.compareAndExchange(pages, index, null, page);
      if (existing != null) {
        page = existing;
      }
    }
    return page;
  }

  final InternalIndexElement<V> element(IndexKey key, int ordinal) {
    return new AbstractIndexElement<>() {
      @Override
      public @NonNull IndexKey key() {
        return key;
      }

      @Override
      public boolean hasValue() {
        return hasValueAt(ordinal);
      }

      @Override
      public V valueNullable() {
        return valueAt(ordinal);
      }

      @Override
      public int contentSerializedSize(IndexValueSerializer<V> ser) {
        return valueBytes(ordinal).remaining();
      }

      @Override
      public void serializeContent(IndexValueSerializer<V> ser, ByteBuffer target) {
        target.put(valueBytes(ordinal));
      }
    };
  }

  // Lookups

  @Override
  public V get(@NonNull IndexKey key) {
    var ordinal = search(key);
    return ordinal < 0 ? null : valueAt(ordinal);
  }

  @Override
  public boolean contains(@NonNull IndexKey key) {
    var ordinal = search(key);
    return ordinal >= 0 && hasValueAt(ordinal);
  }

  @Override
  public boolean containsElement(@NonNull IndexKey key) {
    return search(key) >= 0;
  }

  @Override
  public @Nullable InternalIndexElement<V> getElement(@NonNull IndexKey key) {
    var ordinal = search(key);
    return ordinal < 0 ? null : element(keyAt(ordinal), ordinal);
  }

  @Override
  public boolean hasElements() {
    return count != 0;
  }

  @Override
  public @Nullable IndexKey first() {
    return count == 0 ? null : keyAt(0);
  }

  @Override
  public @Nullable IndexKey last() {
    return count == 0 ? null : keyAt(count - 1);
  }

  @Override
  public List<IndexKey> asKeyList() {
    return new AbstractList<>() {
      @Override
      public int size() {
        return count;
      }

      @Override
      public IndexKey get(int index) {
        return keyAt(checkIndex(index, count));
      }
    };
  }

  // Iteration, with the same bounds semantics as IndexImpl

  @Override
  public @NonNull Iterator<InternalIndexElement<V>> elementIterator(
      @Nullable IndexKey lower, @Nullable IndexKey higher, boolean prefetch) {
    if (lower == null && higher == null) {
      return forward(0, count);
    }

    var prefix = lower != null && lower.equals(higher);
    var from = lower != null ? position(lower, 0) : 0;
    var to = !prefix && higher != null ? position(higher, 1) : count;

    checkArgument(to >= from, "'to' must be greater than 'from'");

    var base = forward(from, to);
    return prefix
        ? new AbstractIterator<>() {
          @Override
          protected InternalIndexElement<V> computeNext() {
            if (!base.hasNext()) {
              return endOfData();
            }
            var element = base.next();
            if (!element.key().startsWith(lower)) {
              return endOfData();
            }
            return element;
          }
        }
        : base;
  }

  @Override
  public @NonNull Iterator<InternalIndexElement<V>> reverseElementIterator(
      @Nullable IndexKey lower, @Nullable IndexKey higher, boolean prefetch) {
    var prefix = lower != null && lower.equals(higher);
    checkArgument(!prefix, "reverse prefix-queries are not supported");
    var from = higher != null ? position(higher, 1) : count;
    var to = lower != null ? position(lower, 0) : 0;

    checkArgument(to <= from, "'to' must be greater than 'from'");

    return reverse(to, from);
  }

  private int position(IndexKey key, int exactAdd) {
    var ordinal = search(key);
    return ordinal < 0 ? -ordinal - 1 : ordinal + exactAdd;
  }

  // Read-only view properties

  @Override
  public boolean isModified() {
    return false;
  }

  @Override
  public boolean isLoaded() {
    return true;
  }

  @Override
  public boolean isMutable() {
    return false;
  }

  @Override
  public void prefetchIfNecessary(Iterable<IndexKey> keys) {}

  @Override
  public ObjRef getObjId() {
    return objRef;
  }

  @Override
  public IndexSpi<V> setObjId(ObjRef objRef) {
    this.objRef = objRef;
    return this;
  }

  @Override
  public int estimatedSerializedSize() {
    return source.remaining();
  }

  @Override
  public @NonNull ByteBuffer serialize() {
    return source.duplicate();
  }

  @Override
  public List<IndexSpi<V>> stripes() {
    return List.of(this);
  }

  @Override
  public IndexSpi<V> mutableStripeForKey(IndexKey key) {
    throw readOnly();
  }

  @Override
  public List<IndexSpi<V>> splitByTargetSize(long targetSerializedSize) {
    throw readOnly();
  }

  @Override
  public AddResult add(@NonNull InternalIndexElement<V> element) {
    throw readOnly();
  }

  @Override
  public boolean remove(@NonNull IndexKey key) {
    throw readOnly();
  }

  private static UnsupportedOperationException readOnly() {
    return new UnsupportedOperationException("Index is read-only");
  }
}
