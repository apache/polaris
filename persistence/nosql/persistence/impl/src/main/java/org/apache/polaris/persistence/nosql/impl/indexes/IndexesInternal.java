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
import static java.lang.String.format;
import static org.apache.polaris.persistence.nosql.impl.indexes.IndexLoader.notLoading;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;
import org.apache.polaris.persistence.nosql.api.Persistence;
import org.apache.polaris.persistence.nosql.api.index.Index;
import org.apache.polaris.persistence.nosql.api.index.IndexContainer;
import org.apache.polaris.persistence.nosql.api.index.IndexKey;
import org.apache.polaris.persistence.nosql.api.index.IndexStripe;
import org.apache.polaris.persistence.nosql.api.index.IndexValueSerializer;
import org.apache.polaris.persistence.nosql.api.obj.ObjRef;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

final class IndexesInternal {
  private IndexesInternal() {}

  static <V> IndexSpi<V> emptyImmutableIndex() {
    return new ImmutableEmptyIndexImpl<>();
  }

  /** Creates a new, empty index in format version 1. */
  static <V> IndexSpi<V> newStoreIndex(IndexValueSerializer<V> serializer) {
    return new IndexImpl<>(serializer);
  }

  static <V> IndexSpi<V> newStoreIndex(IndexValueSerializer<V> serializer, int writeVersion) {
    return switch (writeVersion) {
      case V2IndexFormat.VERSION -> new MutableV2IndexImpl<>(V2IndexWriter.empty(serializer));
      case IndexImpl.VERSION -> newStoreIndex(serializer);
      default ->
          throw new IllegalArgumentException("Unsupported index format version: " + writeVersion);
    };
  }

  /** Returns the format version of the given serialized index. */
  static int serializedIndexVersion(ByteBuffer serialized) {
    return serialized.get(serialized.position());
  }

  /**
   * Describes how index views are constructed: either read-only, or for modification. Read-only
   * views are cheaper to construct and to query, but reject all modifications.
   *
   * <p>Modifiable views of version 1 indexes are converted to version 2 if {@code writeVersion} is
   * 2. Version 2 indexes are never converted to version 1.
   */
  record IndexAccess(boolean mutable, int writeVersion) {
    static final IndexAccess READ_ONLY = new IndexAccess(false, IndexImpl.VERSION);
    static final IndexAccess MUTABLE = new IndexAccess(true, IndexImpl.VERSION);

    static IndexAccess forWrite(int writeVersion) {
      checkArgument(
          writeVersion == V2IndexFormat.VERSION || writeVersion == IndexImpl.VERSION,
          "Unsupported index format version %s",
          writeVersion);
      return new IndexAccess(true, writeVersion);
    }
  }

  static <V> IndexSpi<V> deserializeStoreIndex(
      ByteBuffer serialized, IndexValueSerializer<V> ser, IndexAccess access) {
    if (serializedIndexVersion(serialized) == V2IndexFormat.VERSION) {
      var index = new ReadOnlyV2IndexImpl<>(serialized, ser);
      return access.mutable() ? new MutableV2IndexImpl<>(index) : index;
    }
    if (!access.mutable()) {
      return new ReadOnlyIndexImpl<>(serialized, ser);
    }
    return access.writeVersion() == V2IndexFormat.VERSION
        ? MutableV2IndexImpl.fromVersion1(serialized, ser)
        : IndexImpl.deserializeStoreIndex(serialized.slice(), ser);
  }

  /**
   * Returns a {@link Index} that calls the supplier upon the first use, useful to load an index
   * only when it is required.
   */
  static <V> IndexSpi<V> lazyStoreIndex(
      Supplier<IndexSpi<V>> supplier, IndexKey firstKey, IndexKey lastKey, boolean mutable) {
    return new LazyIndexImpl<>(supplier, firstKey, lastKey, mutable);
  }

  /**
   * Combined read-only view of two indexes, values of the {@code updates} index take precedence.
   *
   * <p>Used to construct a combined view to an "embedded" and "referenced / spilled out" index.
   */
  static <V> IndexSpi<V> layeredIndex(IndexSpi<V> reference, IndexSpi<V> updates) {
    return new ReadOnlyLayeredIndexImpl<>(reference, updates);
  }

  /**
   * Produces a new, striped index from the given segments.
   *
   * <p>Used to produce a "reference / spilled out" index that is going to be persisted in multiple
   * database rows/objects.
   */
  @SuppressWarnings("unchecked")
  static <V> IndexSpi<V> indexFromStripes(List<IndexSpi<V>> stripes, boolean mutable) {
    var stripesArr = stripes.toArray(new IndexSpi[0]);
    var firstLastKeys = new IndexKey[stripes.size() * 2];
    for (var i = 0; i < stripes.size(); i++) {
      var stripe = stripes.get(i);
      var first = stripe.first();
      var last = stripe.last();
      checkArgument(first != null && last != null, "Stipe #%s must not be empty, but is empty", i);
      firstLastKeys[i * 2] = first;
      firstLastKeys[i * 2 + 1] = last;
    }

    return new StripedIndexImpl<V>(stripesArr, firstLastKeys, notLoading(), mutable);
  }

  /**
   * Instantiates a striped index using the given stripes. The order of the stripes must represent
   * the natural order of the keys, which means that all keys in any stripe must be smaller than the
   * keys of any following stripe.
   *
   * <p>Used to represent a "spilled out" index loaded from the backend database.
   *
   * @param stripes the nested indexes, there must be at least two
   * @param firstLastKeys the first+last keys of the {@code stripes}
   * @param indexLoader the bulk-loading-capable lazy-index-loader
   */
  @SuppressWarnings("unchecked")
  static <V> IndexSpi<V> indexFromStripes(
      @NonNull List<IndexSpi<V>> stripes,
      @NonNull List<IndexKey> firstLastKeys,
      @NonNull IndexLoader<V> indexLoader,
      boolean mutable) {
    var stripesArr = stripes.toArray(new IndexSpi[0]);
    var firstLastKeysArr = firstLastKeys.toArray(new IndexKey[0]);
    return new StripedIndexImpl<V>(stripesArr, firstLastKeysArr, indexLoader, mutable);
  }

  static <V> InternalIndexElement<V> indexElement(IndexKey key, V content) {
    return new DirectIndexElement<>(key, content);
  }

  @Nullable
  static <V> IndexSpi<V> referenceIndex(
      @Nullable IndexContainer<V> indexContainer,
      @NonNull Persistence persistence,
      @NonNull IndexValueSerializer<V> indexValueSerializer,
      @NonNull IndexAccess access) {
    if (indexContainer != null) {
      var commitStripes = indexContainer.stripes();
      if (!commitStripes.isEmpty()) {
        return referenceIndexFromStripes(persistence, commitStripes, indexValueSerializer, access);
      }
    }

    return null;
  }

  private static <V> IndexSpi<V> referenceIndexFromStripes(
      @NonNull Persistence persistence,
      @NonNull List<IndexStripe> indexStripes,
      @NonNull IndexValueSerializer<V> indexValueSerializer,
      @NonNull IndexAccess access) {
    var stripes = new ArrayList<IndexSpi<V>>(indexStripes.size());
    var firstLastKeys = new ArrayList<IndexKey>(indexStripes.size() * 2);

    @SuppressWarnings("unchecked")
    IndexSpi<V>[] loaded = new IndexSpi[indexStripes.size()];

    for (var i = 0; i < indexStripes.size(); i++) {
      var s = indexStripes.get(i);
      var idx = i;
      stripes.add(
          lazyStoreIndex(
                  () -> {
                    IndexSpi<V> l = loaded[idx];
                    if (l == null) {
                      l = loadIndexSegment(persistence, s.segment(), indexValueSerializer, access);
                      loaded[idx] = l;
                    }
                    return l;
                  },
                  s.firstKey(),
                  s.lastKey(),
                  access.mutable())
              .setObjId(s.segment()));
      firstLastKeys.add(s.firstKey());
      firstLastKeys.add(s.lastKey());
    }
    if (stripes.size() == 1) {
      return stripes.getFirst();
    }

    IndexLoader<V> indexLoader =
        indexesToLoad -> {
          checkArgument(indexesToLoad.length == loaded.length);
          ObjRef[] ids = new ObjRef[indexesToLoad.length];
          for (int i = 0; i < indexesToLoad.length; i++) {
            var idx = indexesToLoad[i];
            if (idx != null) {
              var segmentId = idx.getObjId();
              if (segmentId != null) {
                ids[i] = idx.getObjId();
              }
            }
          }
          IndexSpi<V>[] indexes = loadIndexSegments(persistence, ids, indexValueSerializer, access);
          for (var i = 0; i < indexes.length; i++) {
            var idx = indexes[i];
            if (idx != null) {
              loaded[i] = idx;
            }
          }
          return indexes;
        };

    return indexFromStripes(stripes, firstLastKeys, indexLoader, access.mutable());
  }

  private static <V> IndexSpi<V>[] loadIndexSegments(
      @NonNull Persistence persistence,
      @NonNull ObjRef[] indexes,
      @NonNull IndexValueSerializer<V> indexValueSerializer,
      @NonNull IndexAccess access) {
    var objs = persistence.fetchMany(IndexStripeObj.class, indexes);
    @SuppressWarnings("unchecked")
    IndexSpi<V>[] r = new IndexSpi[indexes.length];
    for (var i = 0; i < objs.length; i++) {
      var index = objs[i];
      if (index != null) {
        r[i] =
            deserializeStoreIndex(index.index(), indexValueSerializer, access).setObjId(indexes[i]);
      }
    }
    return r;
  }

  private static <V> IndexSpi<V> loadIndexSegment(
      @NonNull Persistence persistence,
      @NonNull ObjRef indexId,
      @NonNull IndexValueSerializer<V> indexValueSerializer,
      @NonNull IndexAccess access) {
    var index = persistence.fetch(indexId, IndexStripeObj.class);
    if (index == null) {
      throw new IllegalStateException(
          format("Commit %s references a reference index, which does not exist", indexId));
    }
    return deserializeStoreIndex(index.index(), indexValueSerializer, access).setObjId(indexId);
  }
}
