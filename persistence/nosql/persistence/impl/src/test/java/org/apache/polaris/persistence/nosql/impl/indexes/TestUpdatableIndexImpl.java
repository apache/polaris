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

import static java.util.Objects.requireNonNull;
import static java.util.function.Function.identity;
import static org.apache.polaris.persistence.nosql.api.index.IndexKey.key;
import static org.apache.polaris.persistence.nosql.api.obj.ObjRef.OBJ_REF_SERIALIZER;
import static org.apache.polaris.persistence.nosql.api.obj.ObjRef.objRef;
import static org.apache.polaris.persistence.nosql.impl.indexes.IndexesInternal.deserializeStoreIndex;
import static org.apache.polaris.persistence.nosql.impl.indexes.IndexesInternal.indexElement;
import static org.apache.polaris.persistence.nosql.impl.indexes.IndexesInternal.newStoreIndex;
import static org.apache.polaris.persistence.nosql.impl.indexes.ObjTestValue.OBJ_TEST_SERIALIZER;
import static org.apache.polaris.persistence.nosql.impl.indexes.ObjTestValue.objTestValueFromString;
import static org.apache.polaris.persistence.nosql.impl.indexes.ObjTestValue.objTestValueOfSize;
import static org.apache.polaris.persistence.nosql.impl.indexes.Util.randomObjId;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import com.google.common.collect.Streams;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.IntFunction;
import java.util.function.LongFunction;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import org.apache.polaris.ids.api.IdGenerator;
import org.apache.polaris.ids.api.MonotonicClock;
import org.apache.polaris.persistence.nosql.api.Persistence;
import org.apache.polaris.persistence.nosql.api.PersistenceParams;
import org.apache.polaris.persistence.nosql.api.backend.Backend;
import org.apache.polaris.persistence.nosql.api.index.ImmutableIndexContainer;
import org.apache.polaris.persistence.nosql.api.index.Index;
import org.apache.polaris.persistence.nosql.api.index.IndexContainer;
import org.apache.polaris.persistence.nosql.api.index.IndexKey;
import org.apache.polaris.persistence.nosql.api.index.IndexStripe;
import org.apache.polaris.persistence.nosql.api.index.IndexValueSerializer;
import org.apache.polaris.persistence.nosql.api.obj.Obj;
import org.apache.polaris.persistence.nosql.api.obj.ObjRef;
import org.apache.polaris.persistence.nosql.impl.indexes.IndexesInternal.IndexAccess;
import org.apache.polaris.persistence.nosql.testextension.BackendSpec;
import org.apache.polaris.persistence.nosql.testextension.PersistenceTestExtension;
import org.apache.polaris.persistence.nosql.testextension.PolarisPersistence;
import org.apache.polaris.persistence.varint.VarInt;
import org.assertj.core.api.SoftAssertions;
import org.assertj.core.api.junit.jupiter.InjectSoftAssertions;
import org.assertj.core.api.junit.jupiter.SoftAssertionsExtension;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

@ExtendWith({PersistenceTestExtension.class, SoftAssertionsExtension.class})
@BackendSpec
public abstract class TestUpdatableIndexImpl {
  @InjectSoftAssertions SoftAssertions soft;
  @PolarisPersistence protected Backend backend;
  @PolarisPersistence protected MonotonicClock clock;
  @PolarisPersistence protected IdGenerator idGenerator;
  protected Persistence persistence;

  /** The index format version used to write the indexes in this test. */
  abstract int writeVersion();

  @BeforeEach
  void createPersistence() {
    persistence =
        backend.newPersistence(
            identity(),
            PersistenceParams.BuildablePersistenceParams.builder()
                .preferredIndexWriteVersion(writeVersion())
                .build(),
            UUID.randomUUID().toString(),
            clock,
            idGenerator);
  }

  @ParameterizedTest
  @ValueSource(ints = {0, 1, 2})
  public void reuseUntouchedContainerAfterReadsAndMissingKeyRemoval(int stripeCount) {
    var embedded = newStoreIndex(OBJ_REF_SERIALIZER, IndexImpl.VERSION);
    var value = randomObjId();
    embedded.put(key("embedded"), value);
    var containerBuilder = ImmutableIndexContainer.<ObjRef>builder().embedded(embedded.serialize());
    for (var i = 0; i < stripeCount; i++) {
      var stripeKey = key("stripe-" + i);
      var stripe = newStoreIndex(OBJ_REF_SERIALIZER, IndexImpl.VERSION);
      stripe.put(stripeKey, value);
      var stripeObj =
          persistence.write(
              IndexStripeObj.indexStripeObj(persistence.generateId(), stripe.serialize()),
              IndexStripeObj.class);
      containerBuilder.addStripe(IndexStripe.indexStripe(stripeKey, stripeKey, objRef(stripeObj)));
    }
    var container = containerBuilder.build();
    soft.assertThat(
            container
                .asUpdatableIndex(persistence, OBJ_REF_SERIALIZER)
                .toIndexed("idx-", (name, obj) -> soft.fail("Unexpected obj persist")))
        .isSameAs(container);
    var updatable = container.asUpdatableIndex(persistence, OBJ_REF_SERIALIZER);

    soft.assertThat(updatable.get(key("embedded"))).isEqualTo(value);
    for (var i = 0; i < stripeCount; i++) {
      soft.assertThat(updatable.get(key("stripe-" + i))).isEqualTo(value);
    }
    soft.assertThat(updatable.remove(key("missing"))).isFalse();

    var indexed =
        updatable.toOptionalIndexed("idx-", (name, obj) -> soft.fail("Unexpected obj persist"));
    soft.assertThat(indexed).hasValueSatisfying(c -> assertThat(c).isSameAs(container));
    soft.assertThatThrownBy(() -> updatable.get(key("embedded")))
        .isInstanceOf(IllegalStateException.class);
    soft.assertThatThrownBy(() -> updatable.toIndexed("idx-", (name, obj) -> {}))
        .isInstanceOf(IllegalStateException.class);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void emptyOptionalIndexRetainsExistingRepresentation(boolean existingContainer) {
    var updatable = IndexesProvider.buildWriteIndex(null, persistence, OBJ_REF_SERIALIZER);
    if (existingContainer) {
      var container =
          updatable.toIndexed("idx-", (name, obj) -> soft.fail("Unexpected obj persist"));
      updatable = container.asUpdatableIndex(persistence, OBJ_REF_SERIALIZER);
    }

    soft.assertThat(
            updatable.toOptionalIndexed("idx-", (name, obj) -> soft.fail("Unexpected obj persist")))
        .hasValueSatisfying(
            c -> assertThat(c.indexForRead(persistence, OBJ_REF_SERIALIZER)).isEmpty());
  }

  @Test
  public void modifiedContainerPreservesNewValue() {
    var embedded = newStoreIndex(OBJ_REF_SERIALIZER, IndexImpl.VERSION);
    var originalValue = randomObjId();
    embedded.put(key("original"), originalValue);
    var container =
        ImmutableIndexContainer.<ObjRef>builder().embedded(embedded.serialize()).build();
    var updatable = container.asUpdatableIndex(persistence, OBJ_REF_SERIALIZER);
    var newValue = randomObjId();
    soft.assertThat(updatable.put(key("new"), newValue)).isTrue();

    var indexed = updatable.toIndexed("idx-", (name, obj) -> soft.fail("Unexpected obj persist"));

    soft.assertThat(indexed).isNotSameAs(container);
    soft.assertThat(indexed.indexForRead(persistence, OBJ_REF_SERIALIZER))
        .containsExactly(
            Index.Element.of(key("new"), newValue),
            Index.Element.of(key("original"), originalValue));
    soft.assertThat(container.indexForRead(persistence, OBJ_REF_SERIALIZER))
        .containsExactly(Index.Element.of(key("original"), originalValue));
  }

  @Test
  public void untouchedOversizedEmbeddedIndexStillSpills() {
    var embedded = newStoreIndex(OBJ_TEST_SERIALIZER, IndexImpl.VERSION);
    var entryKey = key("oversized");
    var value = objTestValueOfSize((int) persistence.params().maxEmbeddedIndexSize().asLong() + 1);
    embedded.put(entryKey, value);
    var container =
        ImmutableIndexContainer.<ObjTestValue>builder().embedded(embedded.serialize()).build();
    var updatable = container.asUpdatableIndex(persistence, OBJ_TEST_SERIALIZER);
    var toPersist = new ArrayList<Obj>();

    var indexed = updatable.toIndexed("idx-", (name, obj) -> toPersist.add(obj));

    soft.assertThat(indexed).isNotSameAs(container);
    soft.assertThat(indexed.stripes()).hasSize(1);
    soft.assertThat(toPersist).hasSize(1);
    toPersist.forEach(obj -> persistence.write(obj, Obj.class));
    soft.assertThat(indexed.indexForRead(persistence, OBJ_TEST_SERIALIZER).get(entryKey))
        .isEqualTo(value);
  }

  @Test
  public void emptyReferenceRemove() {
    var foo = key("foo");
    var bar = key("bar");
    var baz = key("baz");
    var id1 = randomObjId();
    var id2 = randomObjId();
    var id3 = randomObjId();

    var updatable =
        updatableIndexForTest(Map.of(), Map.of(foo, id1, bar, id2, baz, id3), OBJ_REF_SERIALIZER);

    soft.assertThat(updatable.asKeyList()).containsExactly(bar, baz, foo);
    soft.assertThat(updatable)
        .containsExactly(
            Index.Element.of(bar, id2), Index.Element.of(baz, id3), Index.Element.of(foo, id1));

    soft.assertThat(updatable.remove(baz)).isTrue();

    soft.assertThat(updatable.asKeyList()).containsExactly(bar, foo);

    var indexed = updatable.toIndexed("idx-", (name, obj) -> soft.fail("Unexpected obj persist"));
    var reserialized = indexed.indexForRead(persistence, OBJ_REF_SERIALIZER);
    soft.assertThat(reserialized)
        .containsExactly(Index.Element.of(bar, id2), Index.Element.of(foo, id1));
  }

  @Test
  public void spillOutInitial() {
    var index = IndexesProvider.buildWriteIndex(null, persistence, OBJ_REF_SERIALIZER);
    var keyGen = (LongFunction<IndexKey>) i -> IndexKey.key("x" + i + "y1234567890123456789");
    var objIdGen = (LongFunction<ObjRef>) i -> objRef("foo", i, 1);
    var elementsCrossingMaxEmbeddedSize = persistence.params().maxEmbeddedIndexSize().asLong() / 20;
    var elementsCrossingMaxStripeSize = persistence.params().maxIndexStripeSize().asLong() / 20;
    var num = elementsCrossingMaxEmbeddedSize + 5 * elementsCrossingMaxStripeSize;
    for (var i = 0L; i < num; i++) {
      index.put(keyGen.apply(i), objIdGen.apply(i));
    }
    var stripes = new HashMap<String, Obj>();
    var indexContainer = index.toIndexed("idx-", stripes::put);

    persistence.writeMany(Obj.class, stripes.values().toArray(Obj[]::new));

    var readFake = IndexesProvider.buildReadIndex(indexContainer, persistence, OBJ_REF_SERIALIZER);

    assertThat(LongStream.range(0, num))
        .allMatch(i -> objIdGen.apply(i).equals(readFake.get(keyGen.apply(i))));
  }

  @ParameterizedTest
  @MethodSource
  public void bigIndex(int numIterations, int additionsPerIteration) {
    var objIdGen = (IntFunction<ObjRef>) i -> objRef("foo", i, 1);
    var keyGen = (IntFunction<IndexKey>) i -> IndexKey.key("my-table." + i + ".suffix");

    var table = 0;
    var currentIndexContainer = (IndexContainer<ObjRef>) null;
    for (var i = 0; i < numIterations; i++, table += additionsPerIteration) {
      var index =
          IndexesProvider.buildWriteIndex(currentIndexContainer, persistence, OBJ_REF_SERIALIZER);

      for (var t = table; t < table + additionsPerIteration; t++) {
        index.put(keyGen.apply(t), objIdGen.apply(t));
      }

      currentIndexContainer = index.toIndexed("idx-", (n, o) -> persistence.write(o, Obj.class));

      var idx = currentIndexContainer.indexForRead(persistence, OBJ_REF_SERIALIZER);
      soft.assertThat(IntStream.range(0, table + additionsPerIteration))
          .allMatch(t -> objIdGen.apply(t).equals(idx.get(keyGen.apply(t))));
    }
  }

  static Stream<Arguments> bigIndex() {
    return Stream.of(arguments(3, 10), arguments(50, 250));
  }

  @Test
  public void putAfterRemoveOfKeyInReference() {
    var foo = key("foo");
    var bar = key("bar");
    var baz = key("baz");
    var id1 = randomObjId();
    var id2 = randomObjId();
    var id3 = randomObjId();
    var newId = randomObjId();

    var updatable =
        updatableIndexForTest(Map.of(foo, id1, bar, id2, baz, id3), Map.of(), OBJ_REF_SERIALIZER);

    soft.assertThat(updatable.remove(baz)).isTrue();

    // The key was removed in this change, so it is logically absent and putting it back must be
    // reported as a new key, even though the reference index still holds it.
    soft.assertThat(updatable.put(baz, newId)).isTrue();
    soft.assertThat(updatable.get(baz)).isEqualTo(newId);

    // A key that is still present must continue to be reported as already existing.
    soft.assertThat(updatable.put(foo, newId)).isFalse();
  }

  @Test
  public void removeExistsInReference() {
    var foo = key("foo");
    var bar = key("bar");
    var baz = key("baz");
    var id1 = randomObjId();
    var id2 = randomObjId();
    var id3 = randomObjId();
    var ref = Map.of(foo, id1, bar, id2, baz, id3);

    var updatable = updatableIndexForTest(ref, Map.of(), OBJ_REF_SERIALIZER);

    soft.assertThat(updatable.embedded.asKeyList()).isEmpty();

    soft.assertThat(updatable.asKeyList()).containsExactly(bar, baz, foo);
    soft.assertThat(updatable)
        .containsExactly(
            Index.Element.of(bar, id2), Index.Element.of(baz, id3), Index.Element.of(foo, id1));

    soft.assertThat(updatable.remove(baz)).isTrue();

    soft.assertThat(updatable.asKeyList()).containsExactly(bar, foo);

    soft.assertThat(updatable.embedded.asKeyList().size()).isEqualTo(1);
    soft.assertThat(updatable.reference.asKeyList()).containsExactly(bar, baz, foo);

    soft.assertThat(updatable.embedded.asKeyList()).containsExactly(baz);
    soft.assertThat(updatable.embedded.getElement(baz))
        .isNotNull()
        .extracting(InternalIndexElement::valueNullable)
        .isNull();
    soft.assertThat(updatable.reference.getElement(baz))
        .extracting(InternalIndexElement::key, InternalIndexElement::valueNullable)
        .containsExactly(baz, id3);

    // re-serialize

    var indexed = updatable.toIndexed("idx-", (name, obj) -> soft.fail("Unexpected obj persist"));
    var deserialized =
        IndexesProvider.buildEagerWriteIndex(indexed, persistence, OBJ_REF_SERIALIZER);

    soft.assertThat(deserialized.embedded.asKeyList()).containsExactly(baz);
    soft.assertThat(deserialized.embedded.getElement(baz))
        .isNotNull()
        .extracting(InternalIndexElement::valueNullable)
        .isNull();
    soft.assertThat(deserialized.reference.asKeyList()).containsExactly(bar, baz, foo);
    soft.assertThat(deserialized.get(baz)).isNull();
    soft.assertThat(deserialized.remove(baz)).isFalse();
    soft.assertThat(
            deserialized.toIndexed("idx-", (name, obj) -> soft.fail("Unexpected obj persist")))
        .isSameAs(indexed);
  }

  @Test
  public void noSpillKeepsOnlyRemovalMarkersThatShadowReference() {
    var shadowing = key("shadowing");
    var obsolete = key("obsolete");
    var kept = key("kept");
    var referenced = randomObjId();
    var value = randomObjId();

    var updatable =
        updatableIndexForTest(
            List.of(indexElement(shadowing, referenced)),
            List.of(
                indexElement(shadowing, null),
                indexElement(obsolete, null),
                indexElement(kept, value)),
            OBJ_REF_SERIALIZER);
    updatable.put(key("added"), value);

    var indexed = updatable.toIndexed("idx-", (name, obj) -> soft.fail("Unexpected obj persist"));
    var embedded =
        IndexesInternal.deserializeStoreIndex(
            indexed.embedded(), OBJ_REF_SERIALIZER, IndexAccess.READ_ONLY);

    soft.assertThat(embedded.asKeyList()).containsExactly(key("added"), kept, shadowing);
    soft.assertThat(embedded.get(kept)).isEqualTo(value);
    soft.assertThat(embedded.getElement(shadowing))
        .isNotNull()
        .extracting(InternalIndexElement::hasValue)
        .isEqualTo(false);
  }

  @Test
  public void updatesVersion2EmbeddedIndex() {
    var kept = key("kept");
    var obsolete = key("obsolete");
    var added = key("added");
    var value = randomObjId();

    var source = newStoreIndex(OBJ_REF_SERIALIZER, IndexImpl.VERSION);
    source.add(indexElement(kept, value));
    source.add(indexElement(obsolete, null));
    var container =
        ImmutableIndexContainer.<ObjRef>builder()
            .embedded(V2IndexWriter.write(source, OBJ_REF_SERIALIZER))
            .build();

    var updatable =
        IndexesProvider.buildEagerWriteIndex(container, persistence, OBJ_REF_SERIALIZER);
    soft.assertThat(updatable.embedded).isInstanceOf(MutableV2IndexImpl.class);
    updatable.put(added, value);

    var indexed = updatable.toIndexed("idx-", (name, obj) -> soft.fail("Unexpected obj persist"));
    soft.assertThat(indexed.embedded().get(indexed.embedded().position()))
        .isEqualTo((byte) V2IndexFormat.VERSION);
    var embedded =
        IndexesInternal.deserializeStoreIndex(
            indexed.embedded(), OBJ_REF_SERIALIZER, IndexAccess.READ_ONLY);
    soft.assertThat(embedded.asKeyList()).containsExactly(added, kept);

    var read = IndexesProvider.buildReadIndex(indexed, persistence, OBJ_REF_SERIALIZER);
    soft.assertThat(read.get(kept)).isEqualTo(value);
    soft.assertThat(read.get(added)).isEqualTo(value);
    soft.assertThat(read.contains(obsolete)).isFalse();
  }

  @Test
  public void removeExistsInReferenceAndUpdates() {
    var foo = key("foo");
    var bar = key("bar");
    var baz = key("baz");
    var id1 = randomObjId();
    var id2 = randomObjId();
    var id3 = randomObjId();
    var id4 = randomObjId();

    var updatable =
        updatableIndexForTest(
            Map.of(foo, id1, bar, id2, baz, id3), Map.of(baz, id4), OBJ_REF_SERIALIZER);

    soft.assertThat(updatable.asKeyList()).containsExactlyElementsOf(List.of(bar, baz, foo));
    soft.assertThat(updatable)
        .containsExactly(indexElement(bar, id2), indexElement(baz, id4), indexElement(foo, id1));
    soft.assertThat(updatable.reference)
        .containsExactly(indexElement(bar, id2), indexElement(baz, id3), indexElement(foo, id1));
    soft.assertThat(updatable.embedded).containsExactly(indexElement(baz, id4));

    soft.assertThat(updatable.remove(baz)).isTrue();

    soft.assertThat(updatable.asKeyList()).containsExactly(bar, foo);

    soft.assertThat(updatable.reference.asKeyList()).containsExactly(bar, baz, foo);

    soft.assertThat(updatable.embedded.asKeyList()).containsExactly(baz);
    soft.assertThat(updatable.embedded.getElement(baz))
        .isNotNull()
        .extracting(InternalIndexElement::valueNullable)
        .isNull();
    soft.assertThat(updatable.reference.getElement(baz))
        .extracting(InternalIndexElement::key, InternalIndexElement::valueNullable)
        .containsExactly(baz, id3);

    soft.assertThat(updatable.embedded.elementIterator())
        .toIterable()
        .extracting(InternalIndexElement::valueNullable)
        .containsNull()
        .hasSize(1);
    soft.assertThat(updatable.embedded.reverseElementIterator())
        .toIterable()
        .map(InternalIndexElement.class::cast)
        .extracting(InternalIndexElement::valueNullable)
        .containsNull()
        .hasSize(1);
    soft.assertThat(updatable.embedded.iterator()).toIterable().isEmpty();
    soft.assertThat(updatable.embedded.reverseIterator()).toIterable().isEmpty();

    // re-serialize

    var indexed = updatable.toIndexed("idx-", (name, obj) -> soft.fail("Unexpected obj persist"));
    var deserialized =
        IndexesProvider.buildEagerWriteIndex(indexed, persistence, OBJ_REF_SERIALIZER);

    soft.assertThat(deserialized.embedded.asKeyList()).containsExactly(baz);
    soft.assertThat(deserialized.embedded.getElement(baz))
        .isNotNull()
        .extracting(InternalIndexElement::valueNullable)
        .isNull();
    soft.assertThat(deserialized.reference.asKeyList()).containsExactly(bar, baz, foo);

    soft.assertThat(deserialized.embedded.elementIterator())
        .toIterable()
        .extracting(InternalIndexElement::valueNullable)
        .containsNull()
        .hasSize(1);
    soft.assertThat(deserialized.embedded.reverseElementIterator())
        .toIterable()
        .map(InternalIndexElement.class::cast)
        .extracting(InternalIndexElement::valueNullable)
        .containsNull()
        .hasSize(1);
    soft.assertThat(deserialized.embedded.iterator()).toIterable().isEmpty();
    soft.assertThat(deserialized.embedded.reverseIterator()).toIterable().isEmpty();
  }

  @Test
  public void spillOut() {
    var updatable = updatableIndexForTest(Map.of(), Map.of(), OBJ_TEST_SERIALIZER);
    var value1kB = ObjTestValue.objTestValueOfSize(1024);
    var numValues = persistence.params().maxIndexStripeSize().asLong() / 1024 * 5;
    // Version 2 puts whole blocks of up to 64 entries into a stripe. A block of 1 kB values is
    // bigger than half of a stripe, so a stripe holds only one block.
    var v2 = writeVersion() == V2IndexFormat.VERSION;

    for (int i = 0; i < numValues; i++) {
      updatable.put(key("k" + i), value1kB);
    }

    var keyList = updatable.asKeyList();

    var toPersist = new ArrayList<Map.Entry<String, Obj>>();
    var indexed = updatable.toIndexed("idx-", (n, o) -> toPersist.add(Map.entry(n, o)));
    // Version 2: 640 entries in blocks of 64, one block per stripe.
    soft.assertThat(toPersist).hasSize(v2 ? 10 : 6);

    toPersist.stream().map(Map.Entry::getValue).forEach(o -> persistence.write(o, Obj.class));

    var deserialized = indexed.indexForRead(persistence, OBJ_TEST_SERIALIZER);
    soft.assertThat(Streams.stream(deserialized).map(Index.Element::key))
        .containsExactlyElementsOf(keyList);

    var fromIndexed = indexed.asUpdatableIndex(persistence, OBJ_TEST_SERIALIZER);
    soft.assertThat(Streams.stream(fromIndexed).map(Index.Element::key))
        .containsExactlyElementsOf(keyList);

    indexed =
        fromIndexed.toIndexed("idx-", (n, o) -> soft.fail("Unexpected obj persist %s / %s", n, o));

    // add more

    updatable = IndexesProvider.buildEagerWriteIndex(indexed, persistence, OBJ_TEST_SERIALIZER);
    for (int i = 0; i < numValues; i++) {
      updatable.put(key("k" + i + "b"), value1kB);
    }
    var keyList2 = updatable.asKeyList();
    soft.assertThat(keyList2).hasSize((int) numValues * 2);

    toPersist.clear();
    indexed = updatable.toIndexed("idx-", (n, o) -> toPersist.add(Map.entry(n, o)));
    // Version 2: the first stripe grows to 125 entries, which still fit into one stripe. The other
    // nine stripes grow to at least 128 entries, which do not fit, and are split in two.
    soft.assertThat(toPersist).hasSize(v2 ? 19 : 12);
    toPersist.stream().map(Map.Entry::getValue).forEach(o -> persistence.write(o, Obj.class));

    deserialized = indexed.indexForRead(persistence, OBJ_TEST_SERIALIZER);
    soft.assertThat(Streams.stream(deserialized).map(Index.Element::key))
        .containsExactlyElementsOf(keyList2);

    fromIndexed = indexed.asUpdatableIndex(persistence, OBJ_TEST_SERIALIZER);
    soft.assertThat(Streams.stream(fromIndexed).map(Index.Element::key))
        .containsExactlyElementsOf(keyList2);

    indexed =
        fromIndexed.toIndexed("idx-", (n, o) -> soft.fail("Unexpected obj persist %s / %s", n, o));

    // check that empty splits are removed

    updatable = IndexesProvider.buildEagerWriteIndex(indexed, persistence, OBJ_TEST_SERIALIZER);

    var stripeToEmpty = indexed.stripes().get(1);
    var stripeObj =
        deserializeStoreIndex(
            requireNonNull(persistence.fetch(stripeToEmpty.segment(), IndexStripeObj.class))
                .index(),
            OBJ_TEST_SERIALIZER,
            IndexAccess.forWrite(IndexImpl.VERSION));
    stripeObj.asKeyList().forEach(updatable::remove);

    // Index was NOT spilled-out yet.
    // The removals are in the embedded index, shadowing the reference index.
    var indexed2 =
        updatable.toIndexed("idx-", (n, o) -> soft.fail("Unexpected obj persist %s / %s", n, o));
    soft.assertThat(indexed2.stripes()).containsExactlyElementsOf(indexed.stripes());
    var deserializedRemoved =
        IndexesProvider.buildEagerWriteIndex(indexed2, persistence, OBJ_TEST_SERIALIZER);
    // Index-API functions on 'StoreIndex' do not expose the removed keys
    soft.assertThat(stripeObj.asKeyList())
        .allMatch(k -> deserializedRemoved.get(k) == null)
        .allMatch(k -> !deserializedRemoved.contains(k))
        // verify that the remove-sentinel is still present
        .allMatch(deserializedRemoved::containsElement, "containsElement(k)")
        .allMatch(
            k -> {
              var el = deserializedRemoved.getElement(k);
              return el != null && el.valueNullable() == null;
            },
            "getElement(k)");

    // Force spill-out (otherwise the above removes will just be carried over in the embedded index)
    updatable = IndexesProvider.buildEagerWriteIndex(indexed2, persistence, OBJ_TEST_SERIALIZER);
    for (var i = 0; i < numValues / 5; i++) {
      var k = key("sp1_" + i);
      updatable.put(k, value1kB);
    }

    toPersist.clear();
    indexed2 = updatable.toIndexed("idx-", (n, o) -> toPersist.add(Map.entry(n, o)));
    soft.assertThat(toPersist).hasSizeGreaterThanOrEqualTo(1);
    toPersist.stream().map(Map.Entry::getValue).forEach(o -> persistence.write(o, Obj.class));

    // Verify that the whole stripe with the keys removed above is no longer part of the index
    soft.assertThat(indexed2.stripes()).doesNotContain(stripeToEmpty);
    var deserializedRemovedSpilled =
        IndexesProvider.buildEagerWriteIndex(indexed2, persistence, OBJ_TEST_SERIALIZER);
    soft.assertThat(stripeObj.asKeyList())
        .allMatch(k -> deserializedRemovedSpilled.get(k) == null, "get(k)")
        .allMatch(k -> !deserializedRemovedSpilled.contains(k), "contains(k)")
        // verify that the element, even the remove-sentinel, has been removed
        .allMatch(k -> !deserializedRemovedSpilled.containsElement(k), "containsElement(k)")
        .allMatch(k -> deserializedRemovedSpilled.getElement(k) == null, "getElement(k)");
  }

  @Test
  public void keepLargeEntryEmbeddedBelowForcedSpillThreshold() {
    var updatable = updatableIndexForTest(Map.of(), Map.of(), OBJ_TEST_SERIALIZER);
    var key = key("stay-embedded");
    var maxEmbeddedEntrySize =
        persistence.params().maxEmbeddedIndexSize().asLong()
            / UpdatableIndexImpl.FORCE_SPILL_MAX_EMBEDDED_ENTRY_DIVISOR;
    var value =
        objTestValueOfSize(valueSizeAroundUpperBound(writeVersion(), key, maxEmbeddedEntrySize, 0));

    updatable.put(key, value);

    var indexed = updatable.toIndexed("idx-", (n, o) -> soft.fail("Unexpected obj persist"));
    soft.assertThat(indexed.stripes()).isEmpty();
    soft.assertThat(indexed.embedded().remaining()).isPositive();
    soft.assertThat(indexed.indexForRead(persistence, OBJ_TEST_SERIALIZER).get(key))
        .isEqualTo(value);
  }

  @Test
  public void forceSpillLargeEntryBeforeEmbeddedIndexLimit() {
    var updatable = updatableIndexForTest(Map.of(), Map.of(), OBJ_TEST_SERIALIZER);
    var largeKey = key("force-spill-b");
    var largeValue =
        objTestValueOfSize(
            valueSizeAroundUpperBound(
                writeVersion(), largeKey, persistence.params().maxIndexStripeSize().asLong(), 0));

    updatable.put(largeKey, largeValue);

    var toPersist = new ArrayList<Map.Entry<String, Obj>>();
    var indexed = updatable.toIndexed("idx-", (n, o) -> toPersist.add(Map.entry(n, o)));

    soft.assertThat(toPersist).hasSize(1);
    soft.assertThat(indexed.embedded().remaining()).isEqualTo(emptyIndexSize());
    soft.assertThat(indexed.stripes()).hasSize(1);

    toPersist.stream().map(Map.Entry::getValue).forEach(o -> persistence.write(o, Obj.class));

    var readIndex = indexed.indexForRead(persistence, OBJ_TEST_SERIALIZER);
    soft.assertThat(readIndex.get(largeKey)).isEqualTo(largeValue);

    var reserialized =
        indexed
            .asUpdatableIndex(persistence, OBJ_TEST_SERIALIZER)
            .toIndexed("idx-", (n, o) -> soft.fail("Unexpected obj persist"));
    soft.assertThat(reserialized.stripes()).containsExactlyElementsOf(indexed.stripes());
  }

  @Test
  public void forceSpillMixedEntriesRoundTrip() {
    var updatable = updatableIndexForTest(Map.of(), Map.of(), OBJ_TEST_SERIALIZER);
    var firstKey = key("force-spill-a");
    var largeKey = key("force-spill-b");
    var lastKey = key("force-spill-c");
    var largeValue =
        objTestValueOfSize(
            valueSizeAroundUpperBound(
                writeVersion(),
                largeKey,
                persistence.params().maxIndexStripeSize().asLong() / 2,
                0));
    var firstValue = objTestValueFromString("cafe");
    var lastValue = objTestValueFromString("babe");

    updatable.put(firstKey, firstValue);
    updatable.put(largeKey, largeValue);
    updatable.put(lastKey, lastValue);

    var toPersist = new ArrayList<Map.Entry<String, Obj>>();
    var indexed = updatable.toIndexed("idx-", (n, o) -> toPersist.add(Map.entry(n, o)));

    soft.assertThat(toPersist).hasSize(1);
    soft.assertThat(indexed.embedded().remaining()).isEqualTo(emptyIndexSize());
    soft.assertThat(indexed.stripes()).hasSize(1);

    toPersist.stream().map(Map.Entry::getValue).forEach(o -> persistence.write(o, Obj.class));

    var readIndex = indexed.indexForRead(persistence, OBJ_TEST_SERIALIZER);
    soft.assertThat(readIndex.get(firstKey)).isEqualTo(firstValue);
    soft.assertThat(readIndex.get(largeKey)).isEqualTo(largeValue);
    soft.assertThat(readIndex.get(lastKey)).isEqualTo(lastValue);
  }

  @Test
  public void allowEntryThatExceedsStripeSizeIfItFitsPersistedObject() {
    var updatable = updatableIndexForTest(Map.of(), Map.of(), OBJ_TEST_SERIALIZER);
    var key = key("persist-too-large-for-stripe");
    var value =
        objTestValueOfSize(
            smallestValueSizeAboveActualSingleEntrySerializedSize(
                key, persistence.params().maxIndexStripeSize().asLong()));

    soft.assertThat(updatable.put(key, value)).isTrue();

    var toPersist = new ArrayList<Map.Entry<String, Obj>>();
    var indexed = updatable.toIndexed("idx-", (n, o) -> toPersist.add(Map.entry(n, o)));

    soft.assertThat(toPersist).hasSize(1);
    soft.assertThat(indexed.stripes()).hasSize(1);

    toPersist.stream().map(Map.Entry::getValue).forEach(o -> persistence.write(o, Obj.class));
    soft.assertThat(indexed.indexForRead(persistence, OBJ_TEST_SERIALIZER).get(key))
        .isEqualTo(value);
  }

  @Test
  public void legacyOversizedEmbeddedEntryRemainsReadableWithoutForcedSpill() {
    var key = key("legacy-embedded");
    var maxEmbeddedEntrySize =
        persistence.params().maxEmbeddedIndexSize().asLong()
            / UpdatableIndexImpl.FORCE_SPILL_MAX_EMBEDDED_ENTRY_DIVISOR;
    var value =
        objTestValueOfSize(
            valueSizeAroundUpperBound(IndexImpl.VERSION, key, maxEmbeddedEntrySize, 1));
    var legacyEmbedded = newStoreIndex(OBJ_TEST_SERIALIZER, IndexImpl.VERSION);
    legacyEmbedded.add(indexElement(key, value));

    var updatable =
        IndexesProvider.buildEagerWriteIndex(
            ImmutableIndexContainer.<ObjTestValue>builder()
                .embedded(legacyEmbedded.serialize())
                .build(),
            persistence,
            OBJ_TEST_SERIALIZER);

    var indexed = updatable.toIndexed("idx-", (n, o) -> soft.fail("Unexpected obj persist"));
    soft.assertThat(indexed.stripes()).isEmpty();
    soft.assertThat(indexed.indexForRead(persistence, OBJ_TEST_SERIALIZER).get(key))
        .isEqualTo(value);
  }

  @Test
  public void legacyOversizedReferenceStripeCanBeRewritten() {
    var key = key("legacy-reference");
    var value =
        objTestValueOfSize(
            smallestValueSizeAboveActualSingleEntrySerializedSize(
                key, persistence.params().maxIndexStripeSize().asLong()));
    var legacyReference = newStoreIndex(OBJ_TEST_SERIALIZER, IndexImpl.VERSION);
    legacyReference.add(indexElement(key, value));

    soft.assertThat((long) legacyReference.serialize().remaining())
        .isGreaterThan(persistence.params().maxIndexStripeSize().asLong());

    var stripeObj =
        persistence.write(
            IndexStripeObj.indexStripeObj(persistence.generateId(), legacyReference.serialize()),
            IndexStripeObj.class);
    var legacyIndexContainer =
        ImmutableIndexContainer.<ObjTestValue>builder()
            .embedded(newStoreIndex(OBJ_TEST_SERIALIZER, IndexImpl.VERSION).serialize())
            .addStripe(IndexStripe.indexStripe(key, key, objRef(stripeObj)))
            .build();

    var indexed =
        legacyIndexContainer
            .asUpdatableIndex(persistence, OBJ_TEST_SERIALIZER)
            .toIndexed("idx-", (n, o) -> soft.fail("Unexpected obj persist"));
    soft.assertThat(indexed.stripes()).containsExactlyElementsOf(legacyIndexContainer.stripes());
    soft.assertThat(indexed.indexForRead(persistence, OBJ_TEST_SERIALIZER).get(key))
        .isEqualTo(value);

    var updatable = IndexesProvider.buildEagerWriteIndex(indexed, persistence, OBJ_TEST_SERIALIZER);
    var forceSpillKey = key("legacy-reference-spill");
    var forceSpillValue =
        objTestValueOfSize(
            valueSizeAroundUpperBound(
                writeVersion(),
                forceSpillKey,
                persistence.params().maxEmbeddedIndexSize().asLong()
                    / UpdatableIndexImpl.FORCE_SPILL_MAX_EMBEDDED_ENTRY_DIVISOR,
                1));
    updatable.put(forceSpillKey, forceSpillValue);

    var toPersist = new ArrayList<Map.Entry<String, Obj>>();
    indexed = updatable.toIndexed("idx-", (n, o) -> toPersist.add(Map.entry(n, o)));

    soft.assertThat(toPersist).isNotEmpty();
    toPersist.stream().map(Map.Entry::getValue).forEach(o -> persistence.write(o, Obj.class));

    var readIndex = indexed.indexForRead(persistence, OBJ_TEST_SERIALIZER);
    soft.assertThat(readIndex.get(key)).isEqualTo(value);
    soft.assertThat(readIndex.get(forceSpillKey)).isEqualTo(forceSpillValue);
  }

  @Test
  public void persistedCommonPrefixStripeStaysUnsplitDuringLaterSpillOut() {
    var targetStripeSize = persistence.params().maxIndexStripeSize().asLong();
    var sharedValue = objTestValueFromString("cafe");
    var keyPrefix = "catalog/" + "shared-prefix/".repeat(32);
    var prefixStripe = newStoreIndex(OBJ_TEST_SERIALIZER, IndexImpl.VERSION);
    IndexKey middlePrefixKey = null;
    for (var i = 0; i < 512; i++) {
      var key = key(keyPrefix + "table-%03d".formatted(i));
      prefixStripe.add(indexElement(key, sharedValue));
      if (i == 256) {
        middlePrefixKey = key;
      }
    }
    var firstPrefixKey = requireNonNull(prefixStripe.first());
    var lastPrefixKey = requireNonNull(prefixStripe.last());

    soft.assertThat((long) prefixStripe.serialize().remaining())
        .isLessThanOrEqualTo(targetStripeSize);
    soft.assertThat((long) prefixStripe.estimatedSerializedSize()).isGreaterThan(targetStripeSize);

    var secondStripeKey = key("zzz-base");
    var secondStripeValue = objTestValueFromString("dead");
    var forceSpillKey = key("zzzz-trigger");
    var forceSpillValue =
        objTestValueOfSize(
            valueSizeAroundUpperBound(
                writeVersion(),
                forceSpillKey,
                persistence.params().maxEmbeddedIndexSize().asLong()
                    / UpdatableIndexImpl.FORCE_SPILL_MAX_EMBEDDED_ENTRY_DIVISOR,
                1));
    var secondStripe = newStoreIndex(OBJ_TEST_SERIALIZER, IndexImpl.VERSION);
    secondStripe.add(indexElement(secondStripeKey, secondStripeValue));

    var prefixStripeObj =
        persistence.write(
            IndexStripeObj.indexStripeObj(persistence.generateId(), prefixStripe.serialize()),
            IndexStripeObj.class);
    var secondStripeObj =
        persistence.write(
            IndexStripeObj.indexStripeObj(persistence.generateId(), secondStripe.serialize()),
            IndexStripeObj.class);

    var legacyIndexContainer =
        ImmutableIndexContainer.<ObjTestValue>builder()
            .embedded(newStoreIndex(OBJ_TEST_SERIALIZER, IndexImpl.VERSION).serialize())
            .addStripe(
                IndexStripe.indexStripe(firstPrefixKey, lastPrefixKey, objRef(prefixStripeObj)))
            .addStripe(
                IndexStripe.indexStripe(secondStripeKey, secondStripeKey, objRef(secondStripeObj)))
            .build();

    var updatable =
        IndexesProvider.buildEagerWriteIndex(
            legacyIndexContainer, persistence, OBJ_TEST_SERIALIZER);
    updatable.put(forceSpillKey, forceSpillValue);

    var toPersist = new ArrayList<Map.Entry<String, Obj>>();
    var indexed = updatable.toIndexed("idx-", (n, o) -> toPersist.add(Map.entry(n, o)));

    soft.assertThat(toPersist).hasSize(1);
    soft.assertThat(indexed.stripes()).hasSize(2);
    soft.assertThat(indexed.stripes())
        .anySatisfy(stripe -> {
          assertThat(stripe.firstKey()).isEqualTo(firstPrefixKey);
          assertThat(stripe.lastKey()).isEqualTo(lastPrefixKey);
          assertThat(stripe.segment()).isEqualTo(objRef(prefixStripeObj));
        });

    toPersist.stream().map(Map.Entry::getValue).forEach(o -> persistence.write(o, Obj.class));

    var readIndex = indexed.indexForRead(persistence, OBJ_TEST_SERIALIZER);
    soft.assertThat(readIndex.get(firstPrefixKey)).isEqualTo(sharedValue);
    soft.assertThat(readIndex.get(requireNonNull(middlePrefixKey))).isEqualTo(sharedValue);
    soft.assertThat(readIndex.get(lastPrefixKey)).isEqualTo(sharedValue);
    soft.assertThat(readIndex.get(secondStripeKey)).isEqualTo(secondStripeValue);
    soft.assertThat(readIndex.get(forceSpillKey)).isEqualTo(forceSpillValue);
  }

  @Test
  public void legacyOversizedMultiElementReferenceStripeCanBeRepartitionedDuringLaterSpillOut() {
    var firstKey = key("a");
    var largeKey = key("b");
    var lastLegacyKey = key("c");
    var secondStripeKey = key("y");
    var forceSpillKey = key("zz");
    var firstValue = objTestValueFromString("cafe");
    var lastLegacyValue = objTestValueFromString("babe");
    var secondStripeValue = objTestValueFromString("dead");
    var targetStripeSize = persistence.params().maxIndexStripeSize().asLong();
    var largeValue =
        objTestValueOfSize(
            smallestValueSizeAboveActualSingleEntrySerializedSize(largeKey, targetStripeSize));
    var forceSpillValue =
        objTestValueOfSize(
            valueSizeAroundUpperBound(
                writeVersion(),
                forceSpillKey,
                persistence.params().maxEmbeddedIndexSize().asLong()
                    / UpdatableIndexImpl.FORCE_SPILL_MAX_EMBEDDED_ENTRY_DIVISOR,
                1));

    var legacyOversizedStripe = newStoreIndex(OBJ_TEST_SERIALIZER, IndexImpl.VERSION);
    legacyOversizedStripe.add(indexElement(firstKey, firstValue));
    legacyOversizedStripe.add(indexElement(largeKey, largeValue));
    legacyOversizedStripe.add(indexElement(lastLegacyKey, lastLegacyValue));

    soft.assertThat((long) legacyOversizedStripe.serialize().remaining())
        .isGreaterThan(targetStripeSize);

    var legacySmallStripe = newStoreIndex(OBJ_TEST_SERIALIZER, IndexImpl.VERSION);
    legacySmallStripe.add(indexElement(secondStripeKey, secondStripeValue));

    var oversizedStripeObj =
        persistence.write(
            IndexStripeObj.indexStripeObj(
                persistence.generateId(), legacyOversizedStripe.serialize()),
            IndexStripeObj.class);
    var smallStripeObj =
        persistence.write(
            IndexStripeObj.indexStripeObj(persistence.generateId(), legacySmallStripe.serialize()),
            IndexStripeObj.class);

    var legacyIndexContainer =
        ImmutableIndexContainer.<ObjTestValue>builder()
            .embedded(newStoreIndex(OBJ_TEST_SERIALIZER, IndexImpl.VERSION).serialize())
            .addStripe(IndexStripe.indexStripe(firstKey, lastLegacyKey, objRef(oversizedStripeObj)))
            .addStripe(
                IndexStripe.indexStripe(secondStripeKey, secondStripeKey, objRef(smallStripeObj)))
            .build();

    var updatable =
        IndexesProvider.buildEagerWriteIndex(
            legacyIndexContainer, persistence, OBJ_TEST_SERIALIZER);
    updatable.put(forceSpillKey, forceSpillValue);

    var toPersist = new ArrayList<Map.Entry<String, Obj>>();
    var indexed = updatable.toIndexed("idx-", (n, o) -> toPersist.add(Map.entry(n, o)));

    soft.assertThat(toPersist).hasSizeGreaterThan(1);
    soft.assertThat(indexed.stripes()).hasSizeGreaterThan(2);
    soft.assertThat(indexed.stripes())
        .anySatisfy(stripe -> {
          assertThat(stripe.firstKey()).isEqualTo(largeKey);
          assertThat(stripe.lastKey()).isEqualTo(largeKey);
        });

    toPersist.stream().map(Map.Entry::getValue).forEach(o -> persistence.write(o, Obj.class));

    var readIndex = indexed.indexForRead(persistence, OBJ_TEST_SERIALIZER);
    soft.assertThat(Streams.stream(readIndex).map(Index.Element::key))
        .containsExactly(firstKey, largeKey, lastLegacyKey, secondStripeKey, forceSpillKey);
    soft.assertThat(readIndex.get(firstKey)).isEqualTo(firstValue);
    soft.assertThat(readIndex.get(largeKey)).isEqualTo(largeValue);
    soft.assertThat(readIndex.get(lastLegacyKey)).isEqualTo(lastLegacyValue);
    soft.assertThat(readIndex.get(secondStripeKey)).isEqualTo(secondStripeValue);
    soft.assertThat(readIndex.get(forceSpillKey)).isEqualTo(forceSpillValue);
  }

  @Test
  public void allowEntryThatExceedsPersistedObjectSizeViaMultipartPersistence() {
    var updatable = updatableIndexForTest(Map.of(), Map.of(), OBJ_TEST_SERIALIZER);
    var key = key("reject-too-large-for-persist");
    var value =
        objTestValueOfSize(
            smallestValueSizeAboveActualSingleEntrySerializedSize(
                key, persistence.params().maxSerializedValueSize().asLong()));

    soft.assertThat(updatable.put(key, value)).isTrue();

    var toPersist = new ArrayList<Map.Entry<String, Obj>>();
    var indexed = updatable.toIndexed("idx-", (n, o) -> toPersist.add(Map.entry(n, o)));

    soft.assertThat(toPersist).hasSize(1);
    soft.assertThat(indexed.stripes()).hasSize(1);

    toPersist.stream().map(Map.Entry::getValue).forEach(o -> persistence.write(o, Obj.class));
    soft.assertThat(indexed.indexForRead(persistence, OBJ_TEST_SERIALIZER).get(key))
        .isEqualTo(value);
  }

  private static int smallestValueSizeAboveActualSingleEntrySerializedSize(
      IndexKey key, long maxEntrySerializedSize) {
    var valueSize = (int) Math.min(maxEntrySerializedSize, Integer.MAX_VALUE);
    while (((long) IndexImpl.INDEX_SERIALIZATION_HEADER_SIZE
            + key.serializedSize()
            + VarInt.varIntLen(valueSize)
            + valueSize)
        <= maxEntrySerializedSize) {
      valueSize++;
    }
    return valueSize;
  }

  private static int valueSizeAroundUpperBound(
      int version, IndexKey key, long maxEntrySerializedSize, int delta) {
    var valueSize = (int) Math.min(maxEntrySerializedSize, Integer.MAX_VALUE);
    while (singleEntrySerializedSizeUpperBound(
            version, key, VarInt.varIntLen(valueSize) + valueSize)
        > maxEntrySerializedSize) {
      valueSize--;
    }
    return valueSize + delta;
  }

  private static long singleEntrySerializedSizeUpperBound(
      int version, IndexKey key, int valueSerializedSize) {
    return version == V2IndexFormat.VERSION
        ? V2IndexFormat.singleEntrySerializedSizeUpperBound(key, valueSerializedSize)
        : IndexImpl.singleEntrySerializedSizeUpperBound(key, valueSerializedSize);
  }

  private int emptyIndexSize() {
    return newStoreIndex(OBJ_TEST_SERIALIZER, writeVersion()).serialize().remaining();
  }

  <V> UpdatableIndexImpl<V> updatableIndexForTest(
      List<InternalIndexElement<V>> referenceContents,
      List<InternalIndexElement<V>> embeddedContents,
      IndexValueSerializer<V> serializer) {
    var embedded = newStoreIndex(serializer, IndexImpl.VERSION);
    embeddedContents.forEach(embedded::add);

    var indexContainerBuilder = ImmutableIndexContainer.<V>builder().embedded(embedded.serialize());

    if (!referenceContents.isEmpty()) {
      var reference = newStoreIndex(serializer, IndexImpl.VERSION);
      referenceContents.forEach(reference::add);
      var stripeObj =
          persistence.write(
              IndexStripeObj.indexStripeObj(persistence.generateId(), reference.serialize()),
              IndexStripeObj.class);
      indexContainerBuilder.addStripe(
          IndexStripe.indexStripe(reference.first(), reference.last(), objRef(stripeObj)));
    }

    return IndexesProvider.buildEagerWriteIndex(
        indexContainerBuilder.build(), persistence, serializer);
  }

  <V> UpdatableIndexImpl<V> updatableIndexForTest(
      Map<IndexKey, V> referenceContents,
      Map<IndexKey, V> embeddedContents,
      IndexValueSerializer<V> serializer) {
    return updatableIndexForTest(
        referenceContents.entrySet().stream()
            .map(e -> indexElement(e.getKey(), e.getValue()))
            .toList(),
        embeddedContents.entrySet().stream()
            .map(e -> indexElement(e.getKey(), e.getValue()))
            .toList(),
        serializer);
  }
}
