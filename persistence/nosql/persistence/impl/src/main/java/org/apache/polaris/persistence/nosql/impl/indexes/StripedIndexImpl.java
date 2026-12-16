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
import static java.util.Arrays.asList;
import static java.util.Arrays.binarySearch;
import static java.util.Collections.emptyIterator;

import com.google.common.collect.AbstractIterator;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.function.Predicate;
import org.apache.polaris.persistence.nosql.api.index.IndexKey;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

final class StripedIndexImpl<V> implements IndexSpi<V> {

  private final IndexSpi<V>[] stripes;
  private final IndexKey[] firstLastKeys;
  private final IndexLoader<V> indexLoader;
  private final boolean mutable;

  StripedIndexImpl(
      @NonNull IndexSpi<V>[] stripes,
      @NonNull IndexKey[] firstLastKeys,
      IndexLoader<V> indexLoader,
      boolean mutable) {
    checkArgument(stripes.length > 1);
    checkArgument(
        stripes.length * 2 == firstLastKeys.length,
        "Number of stripes (%s) must match number of first-last-keys (%s)",
        stripes.length,
        firstLastKeys.length);
    for (IndexKey firstLastKey : firstLastKeys) {
      checkArgument(firstLastKey != null, "firstLastKey must not contain any null element");
    }
    this.stripes = stripes;
    this.firstLastKeys = firstLastKeys;
    this.indexLoader = indexLoader;
    this.mutable = mutable;
  }

  @Override
  public boolean isModified() {
    for (IndexSpi<V> stripe : stripes) {
      if (stripe.isModified()) {
        return true;
      }
    }
    return false;
  }

  @Override
  public void prefetchIfNecessary(Iterable<IndexKey> keys) {
    var stripes = this.stripes;
    @SuppressWarnings("unchecked")
    IndexSpi<V>[] indexesToLoad = new IndexSpi[stripes.length];

    var cnt = 0;
    for (var key : keys) {
      var idx = stripeForExistingKey(key);
      if (idx == -1) {
        continue;
      }
      var index = stripes[idx];
      if (!index.isLoaded()) {
        indexesToLoad[idx] = index;
        cnt++;
      }
    }

    if (cnt > 0) {
      loadStripes(indexesToLoad);
    }
  }

  private void loadStripes(int firstIndex, int lastIndex) {
    var stripes = this.stripes;
    @SuppressWarnings("unchecked")
    IndexSpi<V>[] indexesToLoad = new IndexSpi[stripes.length];

    var cnt = 0;
    for (var idx = firstIndex; idx <= lastIndex; idx++) {
      var index = stripes[idx];
      if (!index.isLoaded()) {
        indexesToLoad[idx] = index;
        cnt++;
      }
    }

    if (cnt > 0) {
      loadStripes(indexesToLoad);
    }
  }

  private void loadStripes(IndexSpi<V>[] indexesToLoad) {
    var stripes = this.stripes;

    var loadedIndexes = indexLoader.loadIndexes(indexesToLoad);
    for (int i = 0; i < loadedIndexes.length; i++) {
      var loaded = loadedIndexes[i];
      if (loaded != null) {
        stripes[i] = loaded;
      }
    }
  }

  @Override
  public boolean isLoaded() {
    var stripes = this.stripes;
    for (var stripe : stripes) {
      if (stripe.isLoaded()) {
        return true;
      }
    }
    return false;
  }

  @Override
  public boolean isMutable() {
    return mutable;
  }

  @Override
  public List<IndexSpi<V>> splitByTargetSize(long targetSerializedSize) {
    throw new UnsupportedOperationException("Striped indexes cannot be further divided");
  }

  @Override
  public List<IndexSpi<V>> stripes() {
    return asList(stripes);
  }

  @Override
  public IndexSpi<V> mutableStripeForKey(IndexKey key) {
    checkMutable();
    var i = indexForKey(key);
    return stripes[i].mutableStripeForKey(key);
  }

  @Override
  public boolean hasElements() {
    // can safely assume true here
    return true;
  }

  @Override
  public int estimatedSerializedSize() {
    var sum = 0;
    var stripes = this.stripes;
    for (var stripe : stripes) {
      sum += stripe.estimatedSerializedSize();
    }
    return sum;
  }

  @Override
  public boolean contains(@NonNull IndexKey key) {
    var i = stripeForExistingKey(key);
    if (i == -1) {
      return false;
    }
    return stripes[i].contains(key);
  }

  @Override
  public boolean containsElement(@NonNull IndexKey key) {
    var i = stripeForExistingKey(key);
    if (i == -1) {
      return false;
    }
    return stripes[i].containsElement(key);
  }

  @Nullable
  @Override
  public InternalIndexElement<V> getElement(@NonNull IndexKey key) {
    var i = stripeForExistingKey(key);
    if (i == -1) {
      return null;
    }
    return stripes[i].getElement(key);
  }

  @Nullable
  @Override
  public IndexKey first() {
    return stripes[0].first();
  }

  @Nullable
  @Override
  public IndexKey last() {
    var s = stripes;
    return s[s.length - 1].last();
  }

  @Override
  public List<IndexKey> asKeyList() {
    var r = new ArrayList<IndexKey>();
    elementIterator().forEachRemaining(elem -> r.add(elem.key()));
    return r;
  }

  @NonNull
  @Override
  public Iterator<InternalIndexElement<V>> elementIterator(
      @Nullable IndexKey lower, @Nullable IndexKey higher, boolean prefetch) {
    var s = stripes;

    var prefix = lower != null && lower.equals(higher);
    Predicate<IndexKey> endCheck =
        prefix
            ? k -> lower.compareTo(k) < 0 && !k.startsWith(lower)
            : (higher != null ? k -> higher.compareTo(k) < 0 : k -> false);

    var start = firstStripeForIteration(lower);
    var stop =
        lastStripeForIteration(
            prefix || higher == null ? s.length - 1 : indexForKey(higher), endCheck, prefix);
    if (start > stop) {
      return emptyIterator();
    }

    if (prefetch) {
      loadStripes(start, stop);
    }

    return new AbstractIterator<>() {
      int stripe = start;
      Iterator<InternalIndexElement<V>> current = s[start].elementIterator(lower, null, prefetch);

      @Override
      protected InternalIndexElement<V> computeNext() {
        while (true) {
          var has = current.hasNext();
          if (has) {
            var v = current.next();
            if (endCheck.test(v.key())) {
              return endOfData();
            }
            return v;
          }

          stripe++;
          if (stripe > stop) {
            return endOfData();
          }
          current = s[stripe].elementIterator();
        }
      }
    };
  }

  @NonNull
  @Override
  public Iterator<InternalIndexElement<V>> reverseElementIterator(
      @Nullable IndexKey lower, @Nullable IndexKey higher, boolean prefetch) {
    var s = stripes;

    var prefix = lower != null && lower.equals(higher);
    checkArgument(!prefix, "prefix-queries not supported for reverse-iteration");
    var start = firstStripeForIteration(lower);
    var stop =
        lastStripeForIteration(
            higher == null ? s.length - 1 : indexForKey(higher),
            higher != null ? k -> higher.compareTo(k) < 0 : k -> false,
            false);
    if (start > stop) {
      return emptyIterator();
    }

    if (prefetch) {
      loadStripes(start, stop);
    }

    Predicate<IndexKey> endCheck = (lower != null ? k -> lower.compareTo(k) > 0 : k -> false);

    return new AbstractIterator<>() {
      int stripe = stop;
      Iterator<InternalIndexElement<V>> current =
          s[stop].reverseElementIterator(null, higher, prefetch);

      @Override
      protected InternalIndexElement<V> computeNext() {
        while (true) {
          var has = current.hasNext();
          if (has) {
            var v = current.next();
            if (endCheck.test(v.key())) {
              return endOfData();
            }
            return v;
          }

          stripe--;
          if (stripe < start) {
            return endOfData();
          }
          current = s[stripe].reverseElementIterator();
        }
      }
    };
  }

  private int firstStripeForIteration(@Nullable IndexKey lower) {
    var start = lower == null ? 0 : indexForKey(lower);
    for (; start < stripes.length; start++) {
      var stripe = stripes[start];
      // Loaded stripes can have been modified, so their original bounds may be stale.
      var last = stripe.isLoaded() ? stripe.last() : firstLastKeys[start * 2 + 1];
      if (last != null && (lower == null || lower.compareTo(last) <= 0)) {
        break;
      }
    }
    return start;
  }

  private int lastStripeForIteration(int stop, Predicate<IndexKey> endCheck, boolean prefix) {
    if (prefix) {
      // Range queries already use indexForKey(higher); only prefix queries need this search.
      // Find the first stripe whose original last key is beyond the prefix. indexForKey()
      // routes gap keys to the next stripe, both for additions and iteration bounds, so
      // matching keys cannot be added past this stripe. It can still contain matches,
      // including keys added in the gap before its original first key.
      var low = 0;
      while (low < stop) {
        var mid = (low + stop) >>> 1;
        if (endCheck.test(firstLastKeys[mid * 2 + 1])) {
          stop = mid;
        } else {
          low = mid + 1;
        }
      }
    }
    for (; stop >= 0; stop--) {
      var stripe = stripes[stop];
      var first = stripe.isLoaded() ? stripe.first() : firstLastKeys[stop * 2];
      if (first != null && !endCheck.test(first)) {
        break;
      }
    }
    return stop;
  }

  @NonNull
  @Override
  public ByteBuffer serialize() {
    throw unsupported();
  }

  @Override
  public AddResult add(@NonNull InternalIndexElement<V> element) {
    return mutableStripeForKey(element.key()).add(element);
  }

  @Override
  public boolean remove(@NonNull IndexKey key) {
    return mutableStripeForKey(key).remove(key);
  }

  private int stripeForExistingKey(IndexKey key) {
    var firstLast = firstLastKeys;
    var i = binarySearch(firstLast, key);
    if (i < 0) {
      i = -i - 1;
      if ((i & 1) == 0) {
        return -1;
      }
    }
    if (i == firstLast.length) {
      return -1;
    }
    i /= 2;
    return i;
  }

  private int indexForKey(IndexKey key) {
    var firstLast = firstLastKeys;
    var i = binarySearch(firstLast, key);
    if (i < 0) {
      i = -i - 1;
    }
    return Math.min(i / 2, (firstLast.length / 2) - 1);
  }

  private static UnsupportedOperationException unsupported() {
    return new UnsupportedOperationException("Striped indexes do not support this operation");
  }

  private void checkMutable() {
    if (!mutable) {
      throw new UnsupportedOperationException("Index is read-only");
    }
  }
}
