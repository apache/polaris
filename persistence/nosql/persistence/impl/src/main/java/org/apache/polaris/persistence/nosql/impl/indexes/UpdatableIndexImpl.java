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

import static com.google.common.base.Preconditions.checkState;
import static java.util.Objects.requireNonNull;
import static org.apache.polaris.persistence.nosql.api.index.IndexStripe.indexStripe;
import static org.apache.polaris.persistence.nosql.api.obj.ObjRef.objRef;
import static org.apache.polaris.persistence.nosql.impl.indexes.IndexStripeObj.indexStripeObj;
import static org.apache.polaris.persistence.nosql.impl.indexes.IndexesInternal.indexElement;
import static org.apache.polaris.persistence.nosql.impl.indexes.IndexesInternal.newStoreIndex;

import com.google.common.collect.AbstractIterator;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.function.BiConsumer;
import java.util.function.LongSupplier;
import org.apache.polaris.persistence.nosql.api.PersistenceParams;
import org.apache.polaris.persistence.nosql.api.index.ImmutableIndexContainer;
import org.apache.polaris.persistence.nosql.api.index.IndexContainer;
import org.apache.polaris.persistence.nosql.api.index.IndexKey;
import org.apache.polaris.persistence.nosql.api.index.IndexValueSerializer;
import org.apache.polaris.persistence.nosql.api.index.UpdatableIndex;
import org.apache.polaris.persistence.nosql.api.obj.Obj;
import org.apache.polaris.persistence.nosql.api.obj.ObjRef;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class UpdatableIndexImpl<V> extends AbstractLayeredIndexImpl<V> implements UpdatableIndex<V> {

  private static final Logger LOGGER = LoggerFactory.getLogger(UpdatableIndexImpl.class);
  static final int FORCE_SPILL_MAX_EMBEDDED_ENTRY_DIVISOR = 4;

  private final IndexContainer<V> indexContainer;
  private final PersistenceParams params;
  private final LongSupplier idGenerator;
  private final IndexValueSerializer<V> serializer;
  private final int writeVersion;
  private boolean hasOversizedEmbeddedEntry;
  private boolean finalized;

  UpdatableIndexImpl(
      @Nullable IndexContainer<V> indexContainer,
      @NonNull IndexSpi<V> embedded,
      @NonNull IndexSpi<V> reference,
      @NonNull PersistenceParams params,
      @NonNull LongSupplier idGenerator,
      @NonNull IndexValueSerializer<V> serializer,
      int writeVersion) {
    super(reference, embedded);
    checkState(embedded.isMutable(), "Embedded index must be mutable");
    checkState(reference.isMutable(), "Reference index must be mutable");
    this.indexContainer = indexContainer;
    this.params = params;
    this.idGenerator = idGenerator;
    this.serializer = serializer;
    this.writeVersion = writeVersion;
  }

  @Override
  public IndexContainer<V> toIndexed(
      @NonNull String prefix, @NonNull BiConsumer<String, ? super Obj> persistObj) {
    checkNotFinalized();
    finalized = true;

    var spillRequired =
        embedded.estimatedSerializedSize() > params.maxEmbeddedIndexSize().asLong()
            || hasOversizedEmbeddedEntry;
    if (indexContainer != null && !spillRequired && !isModified()) {
      // Preserve existing tombstones; unchanged containers need no removal-marker cleanup.
      return indexContainer;
    }

    var indexContainerBuilder = ImmutableIndexContainer.<V>builder();

    if (spillRequired) {
      // The serialized representation of the embedded index is probably bigger than the configured
      // limit. Spill out the embedded index.
      spillOutEmbedded(prefix, persistObj, indexContainerBuilder);
    } else {
      // The serialized embedded index fits into the configured limit, no need to spill out.
      // But tweak the embedded index as necessary.
      if (this.indexContainer != null) {
        indexContainerBuilder.from(this.indexContainer);
      }
      noSpillOutUpdateEmbeddedIndex(indexContainerBuilder);
    }

    return indexContainerBuilder.build();
  }

  @Override
  public Optional<IndexContainer<V>> toOptionalIndexed(
      @NonNull String prefix, @NonNull BiConsumer<String, ? super Obj> persistObj) {
    var indexContainer = toIndexed(prefix, persistObj);
    return indexContainer.embedded().remaining() == 0 && indexContainer.stripes().isEmpty()
        ? Optional.empty()
        : Optional.of(indexContainer);
  }

  private void noSpillOutUpdateEmbeddedIndex(ImmutableIndexContainer.Builder<V> indexedBuilder) {
    // Removal markers are only needed in the embedded index to shadow a value from the reference
    // index. Remove all other removal markers from the embedded index itself, which keeps its
    // unchanged entries in their serialized form.
    var obsolete = new ArrayList<IndexKey>();
    for (var elemIter = embedded.elementIterator(); elemIter.hasNext(); ) {
      var elem = elemIter.next();
      if (!elem.hasValue() && !reference.contains(elem.key())) {
        obsolete.add(elem.key());
      }
    }
    for (var key : obsolete) {
      embedded.remove(key);
    }
    indexedBuilder.embedded(embedded.serialize());
  }

  private void spillOutEmbedded(
      String prefix,
      @NonNull BiConsumer<String, ? super Obj> persistObj,
      ImmutableIndexContainer.Builder<V> indexedBuilder) {
    // Prefetch existing stripes that contain keys in the 'embedded' index
    prefetchExistingStripes(this.indexContainer, reference);

    // Update affected stripes
    updateAffectedStripes(reference);

    // Set the new, empty embedded index
    indexedBuilder.embedded(newStoreIndex(serializer, writeVersion).serialize());

    // Collect the surviving stripes - stripes will and must be ordered by the first/last keys over
    // all stripes.
    var survivingStripes = collectSurvivingStripes(reference);

    // Add the surviving stripes to the builder and push to be persisted.
    survivingStripes(prefix, persistObj, indexedBuilder, survivingStripes);
  }

  private void prefetchExistingStripes(
      IndexContainer<V> indexContainer, IndexSpi<V> mutableReference) {
    if (indexContainer != null && !indexContainer.stripes().isEmpty()) {
      // The embedded leaf is already loaded, so its key list does not trigger stripe loads.
      mutableReference.prefetchIfNecessary(embedded.asKeyList());
    }
  }

  private void updateAffectedStripes(IndexSpi<V> mutableReference) {
    for (var elemIter = embedded.elementIterator(); elemIter.hasNext(); ) {
      var indexElement = elemIter.next();
      var key = indexElement.key();
      var value = indexElement.valueNullable();
      var stripe = mutableReference.mutableStripeForKey(key);

      if (value == null) {
        // Embedded remove marker, remove the shadowed element from the index stripe and don't keep
        // it in the embedded index
        stripe.remove(key);
      } else {
        // Add/update element stripe
        stripe.add(indexElement);
      }
    }
  }

  private List<IndexSpi<V>> collectSurvivingStripes(IndexSpi<V> mutableReference) {
    var survivingStripes = new ArrayList<IndexSpi<V>>();
    for (var stripe : mutableReference.stripes()) {
      // Only use stripe if it (still) has elements.
      if (stripe.hasElements()) {
        var serSize = stripe.estimatedSerializedSize();
        var maxStripeSize = params.maxIndexStripeSize().asLong();
        if (serSize > maxStripeSize) {
          // The stripe became too big, needs to be split further
          var splitStripes = stripe.splitByTargetSize(maxStripeSize);
          LOGGER.debug(
              "Splitting index stripe {}, modified={}, into {} stripes for target size {}",
              stripe.getObjId(),
              stripe.isModified(),
              splitStripes.size(),
              maxStripeSize);
          survivingStripes.addAll(splitStripes);
        } else {
          LOGGER.debug(
              "Keeping index stripe {}, modified={}", stripe.getObjId(), stripe.isModified());
          survivingStripes.add(stripe);
        }
      } else {
        LOGGER.debug("Omitting empty index stripe {}", stripe.getObjId());
      }
    }
    return survivingStripes;
  }

  private void survivingStripes(
      String prefix,
      BiConsumer<String, ? super Obj> persistObj,
      ImmutableIndexContainer.Builder<V> indexedBuilder,
      List<IndexSpi<V>> survivingStripes) {
    for (var stripe : survivingStripes) {
      var first = requireNonNull(stripe.first());
      var last = stripe.last();
      ObjRef id;
      if (stripe.isModified()) {
        var serialized = stripe.serialize();
        var obj = indexStripeObj(idGenerator.getAsLong(), serialized);
        // Persist updated stripes
        persistObj.accept(first.toSafeString(prefix), obj);
        id = objRef(obj);
      } else {
        id = requireNonNull(stripe.getObjId());
      }
      LOGGER.debug(
          "Adding stripe {} for '{}' .. '{}', modified = {}", id, first, last, stripe.isModified());
      indexedBuilder.addStripe(indexStripe(first, last, id));
    }
  }

  // Mutators

  @Override
  public AddResult add(@NonNull InternalIndexElement<V> element) {
    checkNotFinalized();

    var maxEmbeddedIndexSize = params.maxEmbeddedIndexSize().asLong();
    var maxEmbeddedEntrySizeBeforeForcedSpill =
        Math.max(1L, maxEmbeddedIndexSize / FORCE_SPILL_MAX_EMBEDDED_ENTRY_DIVISOR);
    var valueSerializedSize = element.contentSerializedSize(serializer);
    var entrySerializedSizeUpperBound =
        writeVersion == V2IndexFormat.VERSION
            ? V2IndexFormat.singleEntrySerializedSizeUpperBound(element.key(), valueSerializedSize)
            : IndexImpl.singleEntrySerializedSizeUpperBound(element.key(), valueSerializedSize);

    hasOversizedEmbeddedEntry |=
        entrySerializedSizeUpperBound > maxEmbeddedEntrySizeBeforeForcedSpill;

    return switch (embedded.add(element)) {
      // embedded index had the key with a non-null value -> updated
      case UPDATED -> AddResult.UPDATED;
      // embedded index had the key with a null value (removal sentinel) -> logically added
      case UPDATED_NO_VALUE -> AddResult.NEW_KEY;
      // embedded index did not contain the key -> the reference index determines the result
      case NEW_KEY ->
          reference.containsElement(element.key()) ? AddResult.UPDATED : AddResult.NEW_KEY;
    };
  }

  @Override
  public boolean remove(@NonNull IndexKey key) {
    checkNotFinalized();
    var updExisting = embedded.getElement(key);
    if (updExisting != null && updExisting.valueNullable() == null) {
      // removal sentinel is already present, do nothing
      return false;
    }

    var refExisting = reference.containsElement(key);
    if (refExisting) {
      // Key exists in the reference index, add a "removal sentinel"
      embedded.add(indexElement(key, null));
      return true;
    }

    if (updExisting != null) {
      // Key does not exist in the reference index, remove it
      embedded.remove(key);
      return true;
    }

    // Key is not present at all
    return false;
  }

  // readers

  @Override
  public boolean containsElement(@NonNull IndexKey key) {
    checkNotFinalized();
    return super.containsElement(key);
  }

  @Nullable
  @Override
  public InternalIndexElement<V> getElement(@NonNull IndexKey key) {
    checkNotFinalized();
    return super.getElement(key);
  }

  @NonNull
  @Override
  public ByteBuffer serialize() {
    throw unsupported();
  }

  @Override
  public boolean isMutable() {
    return true;
  }

  @Override
  public List<IndexSpi<V>> splitByTargetSize(long targetSerializedSize) {
    throw unsupported();
  }

  @Override
  public List<IndexSpi<V>> stripes() {
    throw unsupported();
  }

  @Override
  public IndexSpi<V> mutableStripeForKey(IndexKey key) {
    throw unsupported();
  }

  private static UnsupportedOperationException unsupported() {
    return new UnsupportedOperationException("Updatable indexes do not support this operation");
  }

  @NonNull
  @Override
  public Iterator<InternalIndexElement<V>> elementIterator(
      @Nullable IndexKey lower, @Nullable IndexKey higher, boolean prefetch) {
    checkNotFinalized();
    return new AbstractIterator<>() {
      final Iterator<InternalIndexElement<V>> base =
          UpdatableIndexImpl.super.elementIterator(lower, higher, prefetch);

      @Override
      protected InternalIndexElement<V> computeNext() {
        while (true) {
          if (!base.hasNext()) {
            return endOfData();
          }
          var elem = base.next();
          if (elem.valueNullable() == null) {
            continue;
          }
          return elem;
        }
      }
    };
  }

  private void checkNotFinalized() {
    checkState(!finalized, "UpdatableIndex.toIndexed() already called");
  }
}
