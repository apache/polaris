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
package org.apache.polaris.persistence.nosql.impl.commits;

import static org.apache.polaris.persistence.nosql.api.obj.ObjRef.objRef;
import static org.assertj.core.api.Assertions.catchThrowable;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntConsumer;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.apache.polaris.persistence.nosql.api.Persistence;
import org.apache.polaris.persistence.nosql.api.PersistenceParams;
import org.apache.polaris.persistence.nosql.api.backend.Backend;
import org.apache.polaris.persistence.nosql.api.commit.CommitException;
import org.apache.polaris.persistence.nosql.api.commit.CommitRetryable;
import org.apache.polaris.persistence.nosql.api.commit.CommitterState;
import org.apache.polaris.persistence.nosql.api.commit.RetryConfig;
import org.apache.polaris.persistence.nosql.api.commit.RetryTimeoutException;
import org.apache.polaris.persistence.nosql.api.exceptions.ReferenceNotFoundException;
import org.apache.polaris.persistence.nosql.api.exceptions.UnknownOperationResultException;
import org.apache.polaris.persistence.nosql.api.obj.AnotherTestObj;
import org.apache.polaris.persistence.nosql.api.obj.CommitTestObj;
import org.apache.polaris.persistence.nosql.api.obj.Obj;
import org.apache.polaris.persistence.nosql.api.obj.ObjRef;
import org.apache.polaris.persistence.nosql.api.obj.VersionedTestObj;
import org.apache.polaris.persistence.nosql.api.ref.Reference;
import org.apache.polaris.persistence.nosql.testextension.PersistenceTestExtension;
import org.apache.polaris.persistence.nosql.testextension.PolarisPersistence;
import org.assertj.core.api.SoftAssertions;
import org.assertj.core.api.junit.jupiter.InjectSoftAssertions;
import org.assertj.core.api.junit.jupiter.SoftAssertionsExtension;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

@ExtendWith({PersistenceTestExtension.class, SoftAssertionsExtension.class})
public abstract class BaseTestCommitterImpl {
  private static final PersistenceParams ONE_RETRY_PARAMS =
      PersistenceParams.BuildablePersistenceParams.builder()
          .retryConfig(RetryConfig.BuildableRetryConfig.builder().retries(1).build())
          .build();

  @InjectSoftAssertions protected SoftAssertions soft;

  @PolarisPersistence(fastRetries = true)
  protected Persistence persistence;

  @Test
  public void exclusiveSynchronizerDoesNotAcquirePermitOnTimeout() {
    var sync =
        ExclusiveCommitSynchronizer.forKey(
            persistence.realmId(), "exclusiveSynchronizer-" + persistence.generateId());

    soft.assertThat(sync.before(0L)).isTrue();
    soft.assertThat(sync.before(1L)).isFalse();
    soft.assertThat(sync.before(0L)).isFalse();
    sync.after();
    soft.assertThat(sync.before(0L)).isTrue();
    sync.after();
  }

  @Test
  public void committerStateImpl() {
    var state = new CommitterImpl.CommitterStateImpl<CommitTestObj, String>(persistence);
    var o1 =
        CommitTestObj.builder()
            .id(persistence.generateId())
            .text("simple 1")
            .seq(1L)
            .tail(new long[0])
            .build();
    var o2 = AnotherTestObj.builder().id(persistence.generateId()).text("another 2").build();
    var o1b =
        VersionedTestObj.builder()
            .from(o1)
            .id(persistence.generateId())
            .someValue("another 1 b")
            .build();

    soft.assertThat(state.getWrittenByKey("one")).isNull();
    soft.assertThatCode(() -> state.writeIntent("one", o1)).doesNotThrowAnyException();
    soft.assertThat(state.idsUsed).containsExactly(objRef(o1));
    soft.assertThatIllegalStateException()
        .isThrownBy(() -> state.writeIntent("one", o2))
        .withMessage("The object-key 'one' has already been used");
    soft.assertThat(state.deleteIds).isEmpty();
    soft.assertThat(state.idsUsed).containsExactly(objRef(o1));
    soft.assertThat(state.forAttempt).containsExactly(Map.entry(objRef(o1), o1));

    soft.assertThatIllegalStateException()
        .isThrownBy(() -> state.writeIntent("two", o1))
        .withMessageStartingWith("Object ID '")
        .withMessageContaining("' to be persisted has already been used. ");
    soft.assertThat(state.getWrittenByKey("two")).isNull();
    soft.assertThat(state.deleteIds).isEmpty();
    soft.assertThat(state.idsUsed).containsExactly(objRef(o1));
    soft.assertThat(state.forAttempt).containsExactly(Map.entry(objRef(o1), o1));

    soft.assertThatIllegalStateException()
        .isThrownBy(() -> state.writeIfNew("two", o1))
        .withMessageStartingWith("Object ID '")
        .withMessageContaining("' to be persisted has already been used. ");
    soft.assertThat(state.getWrittenByKey("two")).isNull();
    soft.assertThat(state.deleteIds).isEmpty();
    soft.assertThat(state.idsUsed).containsExactly(objRef(o1));
    soft.assertThat(state.forAttempt).containsExactly(Map.entry(objRef(o1), o1));

    soft.assertThatIllegalStateException()
        .isThrownBy(() -> state.writeOrReplace("two", o1))
        .withMessageStartingWith("Object ID '")
        .withMessageContaining("' to be persisted has already been used. ");
    soft.assertThat(state.getWrittenByKey("two")).isNull();
    soft.assertThat(state.deleteIds).isEmpty();
    soft.assertThat(state.idsUsed).containsExactly(objRef(o1));
    soft.assertThat(state.forAttempt).containsExactly(Map.entry(objRef(o1), o1));

    soft.assertThat(state.getWrittenByKey("one")).isSameAs(o1);
    soft.assertThat(state.writeIfNew("one", o1b)).isSameAs(o1);
    soft.assertThat(state.deleteIds).isEmpty();
    soft.assertThat(state.idsUsed).containsExactly(objRef(o1));
    soft.assertThat(state.forAttempt).containsExactly(Map.entry(objRef(o1), o1));

    soft.assertThat(state.getWrittenByKey("one")).isSameAs(o1);
    soft.assertThat(state.writeOrReplace("one", o2)).isSameAs(o2);
    soft.assertThat(state.deleteIds).containsExactly(objRef(o1));
    soft.assertThat(state.idsUsed).containsExactlyInAnyOrder(objRef(o1), objRef(o2));
    soft.assertThat(state.forAttempt).containsExactly(Map.entry(objRef(o2), o2));

    soft.assertThat(state.getWrittenByKey("one")).isSameAs(o2);
    soft.assertThat(state.writeOrReplace("one", o1b)).isSameAs(o1b);
    soft.assertThat(state.deleteIds).containsExactlyInAnyOrder(objRef(o1), objRef(o2));
    soft.assertThat(state.idsUsed).containsExactlyInAnyOrder(objRef(o1), objRef(o2), objRef(o1b));
    soft.assertThat(state.forAttempt).containsExactly(Map.entry(objRef(o1b), o1b));
  }

  @Test
  public void simpleCase(TestInfo testInfo) throws Exception {
    var initialObj =
        persistence.write(
            CommitTestObj.builder()
                .id(persistence.generateId())
                .text("initial")
                .seq(1)
                .tail(new long[0])
                .build(),
            CommitTestObj.class);
    var referenceName = testInfo.getTestMethod().orElseThrow().getName();

    // Prepare, create reference with initial object

    persistence.write(initialObj, CommitTestObj.class);
    persistence.createReference(referenceName, Optional.of(objRef(initialObj)));

    var committed =
        persistence
            .createCommitter(referenceName, CommitTestObj.class, String.class)
            .commit((state, refObjSupplier) -> {
              var refObj = refObjSupplier.get();
              soft.assertThat(refObj).get().isEqualTo(initialObj).isNotSameAs(initialObj);

              // Commit attempt works here
              return state.commitResult("foo", CommitTestObj.builder().text("result text"), refObj);
            });

    soft.assertThat(committed).contains("foo");
    var newHead = persistence.fetchReferenceHead(referenceName, CommitTestObj.class);
    soft.assertThat(newHead)
        .get()
        .extracting(CommitTestObj::text, CommitTestObj::seq, CommitTestObj::tail)
        .containsExactly("result text", 2L, new long[] {initialObj.id()});

    var notCommitted =
        persistence
            .createCommitter(referenceName, CommitTestObj.class, String.class)
            .commit((state, refObjSupplier) -> {
              var refObj = refObjSupplier.get();
              soft.assertThat(refObj).get().isNotEqualTo(initialObj);

              // Commit attempt works here
              return state.noCommit();
            });
    soft.assertThat(notCommitted).isEmpty();

    var checkHead = persistence.fetchReferenceHead(referenceName, CommitTestObj.class);
    soft.assertThat(checkHead).isEqualTo(newHead);

    var notCommittedWithResult =
        persistence
            .createCommitter(referenceName, CommitTestObj.class, String.class)
            .commit((state, refObjSupplier) -> {
              var refObj = refObjSupplier.get();
              soft.assertThat(refObj).get().isNotEqualTo(initialObj);

              // Commit attempt works here
              return state.noCommit("not committed");
            });
    soft.assertThat(notCommittedWithResult).contains("not committed");

    var checkHead2 = persistence.fetchReferenceHead(referenceName, CommitTestObj.class);
    soft.assertThat(checkHead2).isEqualTo(newHead);
  }

  @Test
  @SuppressWarnings("ReturnValueIgnored")
  public void nonExistingReferenceThrows(TestInfo testInfo) {
    var referenceName = testInfo.getTestMethod().orElseThrow().getName();

    soft.assertThatThrownBy(() ->
            persistence
                .createCommitter(referenceName, CommitTestObj.class, String.class)
                .commit((state, refObjSupplier) -> {
                  refObjSupplier.get();
                  soft.fail("Must not be call");
                  return Optional.of(
                      CommitTestObj.builder().id(persistence.generateId()).text("initial").build());
                }))
        .isInstanceOf(ReferenceNotFoundException.class);
  }

  @Test
  public void simpleImmediatelySuccessfulCommit(TestInfo testInfo) throws Exception {
    var initialObj =
        persistence.write(
            CommitTestObj.builder()
                .id(persistence.generateId())
                .text("initial")
                .seq(1)
                .tail(new long[0])
                .build(),
            CommitTestObj.class);
    var referenceName = testInfo.getTestMethod().orElseThrow().getName();

    var anotherObj1 =
        AnotherTestObj.builder().id(persistence.generateId()).text("another 1").build();
    var anotherObj2 =
        AnotherTestObj.builder().id(persistence.generateId()).text("another 2").build();

    persistence.write(initialObj, CommitTestObj.class);
    persistence.createReference(referenceName, Optional.of(objRef(initialObj)));

    soft.assertThat(
            persistence.fetchMany(
                Obj.class,
                objRef(anotherObj1.withNumParts(1)),
                objRef(anotherObj2.withNumParts(1))))
        .containsOnlyNulls();

    soft.assertThat(
            persistence
                .createCommitter(referenceName, CommitTestObj.class, String.class)
                .commit((state, refObjSupplier) -> {
                  var refObj = refObjSupplier.get();
                  soft.assertThat(refObj).get().isEqualTo(initialObj).isNotSameAs(initialObj);
                  soft.assertThat(state.writeIfNew("another 1", anotherObj1)).isSameAs(anotherObj1);
                  soft.assertThat(state.writeIfNew("another 2", anotherObj2)).isSameAs(anotherObj2);
                  return state.commitResult("foo", CommitTestObj.builder().text("result"), refObj);
                }))
        .contains("foo");

    soft.assertThat(
            persistence.fetchMany(
                Obj.class,
                objRef(anotherObj1.withNumParts(1)),
                objRef(anotherObj2.withNumParts(1))))
        .containsExactly(anotherObj1.withNumParts(1), anotherObj2.withNumParts(1));
  }

  @ParameterizedTest
  @CsvSource({"1, false", "2, false", "1, true", "2, true"})
  public void unknownObjectWriteRetriesReusedObjects(
      int failedWrites, boolean reuseHead, TestInfo testInfo) throws Exception {
    var referenceName = testInfo.getTestMethod().orElseThrow().getName();
    var child = AnotherTestObj.builder().id(persistence.generateId()).text("child").build();
    var secondChild =
        AnotherTestObj.builder().id(persistence.generateId()).text("second child").build();
    var reusedHead =
        CommitTestObj.builder()
            .id(persistence.generateId())
            .seq(1)
            .tail(new long[0])
            .text("reused head")
            .build();
    var writeAttempts = new AtomicInteger();
    var pointerUpdates = new AtomicInteger();
    var batches = new ArrayList<List<ObjRef>>();

    persistence.createReference(referenceName, Optional.empty());

    var partiallyFailingPersistence =
        new DelegatingPersistence(persistence) {
          @Override
          @SafeVarargs
          public final <T extends Obj> T[] writeMany(Class<T> clazz, T... objs) {
            batches.add(Arrays.stream(objs).map(ObjRef::objRef).toList());
            if (writeAttempts.incrementAndGet() <= failedWrites) {
              // Persist the head, but leave the child unwritten.
              delegate.write(objs[objs.length - 1], clazz);
              throw new UnknownOperationResultException(
                  new RuntimeException("simulated partial object write"));
            }
            return delegate.writeMany(clazz, objs);
          }

          @Override
          public Optional<Reference> updateReferencePointer(
              Reference reference, ObjRef newPointer) {
            pointerUpdates.incrementAndGet();
            soft.assertThat(persistence.fetch(objRef(child.withNumParts(1)), AnotherTestObj.class))
                .isEqualTo(child.withNumParts(1));
            soft.assertThat(
                    persistence.fetch(objRef(secondChild.withNumParts(1)), AnotherTestObj.class))
                .isEqualTo(secondChild.withNumParts(1));
            return delegate.updateReferencePointer(reference, newPointer);
          }
        };

    var committer =
        new CommitterImpl<>(
            partiallyFailingPersistence, referenceName, CommitTestObj.class, CommitTestObj.class);
    var result =
        committer.commit((state, refObjSupplier) -> {
          var refObj = refObjSupplier.get();
          state.writeIfNew("child", child);
          if (writeAttempts.get() > 0) {
            state.writeIfNew("second child", secondChild);
          }
          if (reuseHead) {
            return Optional.of(reusedHead);
          }
          return Optional.of(
              CommitTestObj.builder()
                  .id(persistence.generateId())
                  .seq(refObj.map(CommitTestObj::seq).orElse(0L) + 1)
                  .tail(new long[0])
                  .text("result-" + writeAttempts.get())
                  .build());
        });

    soft.assertThat(writeAttempts).hasValue(failedWrites + 1);
    soft.assertThat(pointerUpdates).hasValue(1);
    soft.assertThat(batches)
        .allSatisfy(
            batch -> soft.assertThat(batch).contains(objRef(child)).doesNotHaveDuplicates());
    soft.assertThat(result)
        .get()
        .extracting(CommitTestObj::text)
        .isEqualTo(reuseHead ? "reused head" : "result-" + failedWrites);
    soft.assertThat(persistence.fetchReferenceHead(referenceName, CommitTestObj.class))
        .isEqualTo(result);
  }

  @Test
  public void unknownPointerUpdateRetainsPublishedObjects(TestInfo testInfo) {
    var initialObj =
        persistence.write(
            CommitTestObj.builder()
                .id(persistence.generateId())
                .text("initial")
                .seq(1)
                .tail(new long[0])
                .build(),
            CommitTestObj.class);
    var referenceName = testInfo.getTestMethod().orElseThrow().getName();
    var child = AnotherTestObj.builder().id(persistence.generateId()).text("child").build();
    var updateAttempts = new AtomicInteger();

    persistence.createReference(referenceName, Optional.of(objRef(initialObj)));

    var unknownResultPersistence =
        new DelegatingPersistence(persistence) {
          @Override
          public Optional<Reference> updateReferencePointer(
              Reference reference, ObjRef newPointer) {
            if (updateAttempts.incrementAndGet() == 1) {
              return Optional.empty();
            }
            delegate.updateReferencePointer(reference, newPointer);
            throw new UnknownOperationResultException(
                new RuntimeException("simulated unknown operation result"));
          }

          @Override
          public PersistenceParams params() {
            return ONE_RETRY_PARAMS;
          }
        };

    var committer =
        new CommitterImpl<>(
            unknownResultPersistence, referenceName, CommitTestObj.class, String.class);
    soft.assertThatThrownBy(() ->
            committer.commit((state, refObjSupplier) -> {
              state.writeIfNew("child", child);
              return state.commitResult(
                  "result", CommitTestObj.builder().text("result"), refObjSupplier.get());
            }))
        .isInstanceOf(RetryTimeoutException.class);

    soft.assertThat(updateAttempts).hasValue(2);
    soft.assertThat(persistence.fetchReferenceHead(referenceName, CommitTestObj.class))
        .get()
        .extracting(CommitTestObj::text)
        .isEqualTo("result");
    soft.assertThat(persistence.fetch(objRef(child.withNumParts(1)), AnotherTestObj.class))
        .isEqualTo(child.withNumParts(1));
  }

  /**
   * The reference update is applied, but its reply is lost. The retry must return the result of the
   * applied attempt, also after other commits, and must not apply the change again.
   *
   * @param tails how many times the retry has to fetch an older commit, because the attempt is no
   *     longer in the {@code tail()} of the newer one
   */
  @ParameterizedTest
  @CsvSource({
    "true, 0, 0, false",
    "true, 0, 1, false",
    "true, 2, 5, false",
    "true, 1, 5, true",
    // The first commit to the reference
    "false, 0, 0, false",
    "false, 1, 5, false"
  })
  public void lostReplyReturnsResultOfAppliedAttempt(
      boolean initialCommit,
      int tails,
      int moreCommits,
      boolean multiPartCommits,
      TestInfo testInfo)
      throws Exception {
    var referenceName = createReference(testInfo, initialCommit);
    var laterCommits = tails * persistence.params().referencePreviousHeadCount() + moreCommits;

    var scripted =
        new ScriptedPersistence(
            persistence,
            update -> {
              soft.assertThat(update.get()).isPresent();
              for (int i = 0; i < laterCommits; i++) {
                commitOther(referenceName, multiPartCommits);
              }
              throw lostReply();
            });

    var attempts = new AtomicInteger();
    var result = commitAttempts(scripted, referenceName, attempts);

    soft.assertThat(result).contains("attempt-1");
    soft.assertThat(attempts).hasValue(1);
    soft.assertThat(scripted.updates).hasValue(1);
    soft.assertThat(scripted.fetchedAncestors())
        .hasSize(tails)
        .allMatch(commit -> commit.numParts() > 1 == multiPartCommits);
    soft.assertThat(scripted.deleted).isEmpty();
    soft.assertThat(persistence.fetchReferenceHead(referenceName, CommitTestObj.class))
        .get()
        .extracting(CommitTestObj::seq)
        .isEqualTo((initialCommit ? 2L : 1L) + laterCommits);
  }

  /** The reply is lost, and the reference update is never applied. */
  @Test
  public void lostReplyOfUnappliedUpdateRetries(TestInfo testInfo) throws Exception {
    var referenceName = createReference(testInfo, true);
    var scripted =
        new ScriptedPersistence(
            persistence,
            update -> {
              throw lostReply();
            });

    var attempts = new AtomicInteger();
    var result = commitAttempts(scripted, referenceName, attempts);

    soft.assertThat(result).contains("attempt-2");
    soft.assertThat(attempts).hasValue(2);
    assertHead(referenceName, 2L, "attempt-2");
  }

  /**
   * The reference update of the first attempt is applied only while the second attempt updates the
   * reference. The third attempt returns the result of the first one, and the objects of the second
   * attempt are deleted.
   */
  @Test
  public void updateAppliedLateDeletesObjectsOfLaterAttempt(TestInfo testInfo) throws Exception {
    var referenceName = createReference(testInfo, true);
    var delayedUpdate = new AtomicReference<Supplier<Optional<Reference>>>();
    var scripted =
        new ScriptedPersistence(
            persistence,
            update -> {
              delayedUpdate.set(update);
              throw lostReply();
            },
            update -> {
              soft.assertThat(delayedUpdate.get().get()).isPresent();
              return update.get();
            });

    var children = new ArrayList<ObjRef>();
    var heads = new ArrayList<ObjRef>();
    var result = commitWithNewChild(scripted, referenceName, children, heads);

    soft.assertThat(result).contains("attempt-1");
    soft.assertThat(children).hasSize(2);
    assertHead(referenceName, 2L, "attempt-1");
    soft.assertThat(scripted.deleted).containsExactlyInAnyOrder(children.get(1), heads.get(1));
    soft.assertThat(persistence.fetchMany(Obj.class, children.get(0), heads.get(0)))
        .doesNotContainNull();
    soft.assertThat(persistence.fetchMany(Obj.class, children.get(1), heads.get(1)))
        .containsOnlyNulls();
  }

  /** The replies of two attempts are lost, and only one of the attempts was applied. */
  @ParameterizedTest
  @ValueSource(ints = {1, 2})
  public void consecutiveLostRepliesReturnResultOfAppliedAttempt(
      int appliedAttempt, TestInfo testInfo) throws Exception {
    var referenceName = createReference(testInfo, true);
    var delayedUpdate = new AtomicReference<Supplier<Optional<Reference>>>();
    var scripted =
        new ScriptedPersistence(
            persistence,
            update -> {
              delayedUpdate.set(update);
              throw lostReply();
            },
            update -> {
              if (appliedAttempt == 1) {
                soft.assertThat(delayedUpdate.get().get()).isPresent();
                soft.assertThat(update.get()).isEmpty();
              } else {
                soft.assertThat(update.get()).isPresent();
                soft.assertThat(delayedUpdate.get().get()).isEmpty();
              }
              throw lostReply();
            });

    var attempts = new AtomicInteger();
    var result = commitAttempts(scripted, referenceName, attempts);

    soft.assertThat(result).contains("attempt-" + appliedAttempt);
    soft.assertThat(attempts).hasValue(2);
    soft.assertThat(scripted.updates).hasValue(2);
    // The head of the attempt that was not applied
    soft.assertThat(scripted.deleted)
        .hasSize(1)
        .doesNotContain(persistence.fetchReference(referenceName).pointer().orElseThrow());
    assertHead(referenceName, 2L, "attempt-" + appliedAttempt);
  }

  /**
   * Another commit took the place of the attempt with the lost reply, so that attempt can no longer
   * be applied. Later attempts must not look for it, and must read the latest head again.
   */
  @Test
  public void attemptThatCanNoLongerBeAppliedIsForgotten(TestInfo testInfo) throws Exception {
    var referenceName = createReference(testInfo, true);
    var laterCommits = persistence.params().referencePreviousHeadCount() + 5;
    var scripted =
        new ScriptedPersistence(
            persistence,
            update -> {
              commitOther(referenceName, false);
              throw lostReply();
            },
            update -> {
              for (int i = 0; i < laterCommits; i++) {
                commitOther(referenceName, false);
              }
              return update.get();
            });

    var attempts = new AtomicInteger();
    var result =
        new CommitterImpl<>(scripted, referenceName, CommitTestObj.class, String.class)
            .commit((state, refObjSupplier) -> {
              var attempt = "attempt-" + attempts.incrementAndGet();
              var refObj = refObjSupplier.get();
              if (attempts.get() == 2) {
                commitOther(referenceName, false);
                var latest = refObjSupplier.get();
                soft.assertThat(latest.orElseThrow().seq())
                    .isEqualTo(refObj.orElseThrow().seq() + 1);
                refObj = latest;
              }
              return state.commitResult(attempt, CommitTestObj.builder().text(attempt), refObj);
            });

    soft.assertThat(result).contains("attempt-3");
    soft.assertThat(attempts).hasValue(3);
    soft.assertThat(scripted.fetchedAncestors()).isEmpty();
    assertHead(referenceName, 4L + laterCommits, "attempt-3");
  }

  /**
   * The update is applied after the retry has looked for it, between two reads of the reference
   * object. Both reads must return the same object, without the change of the earlier attempt.
   */
  @Test
  public void retryDoesNotSeeUpdateAppliedAfterCheck(TestInfo testInfo) throws Exception {
    var referenceName = createReference(testInfo, true);
    var delayedUpdate = new AtomicReference<Supplier<Optional<Reference>>>();
    var scripted =
        new ScriptedPersistence(
            persistence,
            update -> {
              delayedUpdate.set(update);
              throw lostReply();
            });

    var attempts = new AtomicInteger();
    var result =
        new CommitterImpl<>(scripted, referenceName, CommitTestObj.class, String.class)
            .commit((state, refObjSupplier) -> {
              var attempt = "attempt-" + attempts.incrementAndGet();
              var refObj = refObjSupplier.get();
              if (attempts.get() == 2) {
                soft.assertThat(delayedUpdate.get().get()).isPresent();
                soft.assertThat(refObjSupplier.get()).isEqualTo(refObj);
              }
              soft.assertThat(refObj.orElseThrow().text()).isEqualTo("other");
              return state.commitResult(attempt, CommitTestObj.builder().text(attempt), refObj);
            });

    soft.assertThat(result).contains("attempt-1");
    soft.assertThat(attempts).hasValue(2);
    assertHead(referenceName, 2L, "attempt-1");
  }

  /** The result is the persisted reference object, not set via {@code commitResult()}. */
  @Test
  public void lostReplyReturnsPersistedReferenceObject(TestInfo testInfo) throws Exception {
    var referenceName = createReference(testInfo, false);
    var scripted =
        new ScriptedPersistence(
            persistence,
            update -> {
              soft.assertThat(update.get()).isPresent();
              throw lostReply();
            });

    var result =
        new CommitterImpl<>(scripted, referenceName, CommitTestObj.class, CommitTestObj.class)
            .commit((state, refObjSupplier) -> {
              soft.assertThat(refObjSupplier.get()).isEmpty();
              return Optional.of(
                  CommitTestObj.builder()
                      .id(persistence.generateId())
                      .seq(1)
                      .tail(new long[0])
                      .text("result")
                      .build());
            });

    soft.assertThat(result).isPresent();
    soft.assertThat(scripted.updates).hasValue(1);
    soft.assertThat(persistence.fetchReferenceHead(referenceName, CommitTestObj.class))
        .isEqualTo(result);
  }

  enum BrokenHistory {
    MISSING_ANCESTOR("required to verify whether earlier commit attempts with an unknown result"),
    CYCLE("which is not lower than seq"),
    ENDS_TOO_EARLY("has no parents");

    final String message;

    BrokenHistory(String message) {
      this.message = message;
    }
  }

  /** A broken history must neither hide the lost reply nor let the check run forever. */
  @ParameterizedTest
  @EnumSource
  public void brokenHistoryFailsCommitAfterLostReply(BrokenHistory broken, TestInfo testInfo) {
    var referenceName = createReference(testInfo, true);
    var laterCommits = 2 * persistence.params().referencePreviousHeadCount() + 5;
    var scripted =
        new ScriptedPersistence(
            persistence,
            update -> {
              soft.assertThat(update.get()).isPresent();
              for (int i = 0; i < laterCommits; i++) {
                commitOther(referenceName, false);
              }
              throw lostReply();
            }) {
          @Override
          public <T extends Obj> T fetch(ObjRef id, Class<T> clazz) {
            var obj = super.fetch(id, clazz);
            if (heads.contains(id.id())) {
              return obj;
            }
            return switch (broken) {
              case MISSING_ANCESTOR -> null;
              // Returning the head as its own ancestor makes a cycle
              case CYCLE ->
                  clazz.cast(
                      persistence
                          .fetchReferenceHead(referenceName, CommitTestObj.class)
                          .orElseThrow());
              case ENDS_TOO_EARLY ->
                  clazz.cast(
                      CommitTestObj.builder().from((CommitTestObj) obj).tail(new long[0]).build());
            };
          }
        };

    soft.assertThatIllegalStateException()
        .isThrownBy(() -> commitAttempts(scripted, referenceName, new AtomicInteger()))
        .withMessageContaining(referenceName)
        .withMessageContaining(broken.message)
        // Results can contain credentials
        .withMessageNotContaining("attempt-1");
    soft.assertThat(scripted.deleted).isEmpty();
  }

  @Test
  public void missingResultFailsBeforePersisting(TestInfo testInfo) {
    var referenceName = createReference(testInfo, false);
    var head =
        CommitTestObj.builder().id(persistence.generateId()).seq(1).tail(new long[0]).build();
    var scripted = new ScriptedPersistence(persistence);

    soft.assertThatIllegalStateException()
        .isThrownBy(() ->
            new CommitterImpl<>(scripted, referenceName, CommitTestObj.class, String.class)
                .commit((state, refObjSupplier) -> {
                  soft.assertThat(refObjSupplier.get()).isEmpty();
                  return Optional.of(head);
                }))
        .withMessageStartingWith("CommitRetryable.attempt() did not set a non-null result");

    soft.assertThat(scripted.updates).hasValue(0);
    soft.assertThat(persistence.fetch(objRef(head), CommitTestObj.class)).isNull();
  }

  /** Objects of an attempt that lost against another commit are deleted, with all their parts. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void objectsOfUnsuccessfulAttemptAreDeleted(boolean retryCommits, TestInfo testInfo)
      throws Exception {
    var referenceName = createReference(testInfo, true);
    var scripted =
        new ScriptedPersistence(
            persistence,
            update -> {
              commitOther(referenceName, false);
              return update.get();
            });

    var unsuccessful = new ArrayList<ObjRef>();
    var attempts = new AtomicInteger();
    var result =
        new CommitterImpl<>(scripted, referenceName, CommitTestObj.class, String.class)
            .commit((state, refObjSupplier) -> {
              var refObj = refObjSupplier.get();
              var firstAttempt = attempts.incrementAndGet() == 1;
              if (!firstAttempt && !retryCommits) {
                return state.noCommit("conflict");
              }
              var child =
                  AnotherTestObj.builder()
                      .id(persistence.generateId())
                      .binary(multiPartBinary())
                      .build();
              state.writeOrReplace("child", child);
              var head =
                  state.commitResult(
                      "committed", CommitTestObj.builder().binary(multiPartBinary()), refObj);
              if (firstAttempt) {
                unsuccessful.add(objRef(child));
                unsuccessful.add(objRef(head.orElseThrow()));
              }
              return head;
            });

    soft.assertThat(result).contains(retryCommits ? "committed" : "conflict");
    soft.assertThat(scripted.deleted)
        .containsExactlyInAnyOrderElementsOf(unsuccessful)
        .allSatisfy(id -> soft.assertThat(id.numParts()).isGreaterThan(1));
  }

  /**
   * The callback writes the same instance on every attempt, and an earlier attempt persisted it.
   * That is no reason to refuse it, neither after a lost reply, nor after reading the object back.
   */
  @ParameterizedTest
  @CsvSource({"true, false", "false, true", "true, true"})
  public void retryCanWriteSameInstanceAgain(boolean lostReply, boolean readBack, TestInfo testInfo)
      throws Exception {
    var referenceName = createReference(testInfo, true);
    var child = AnotherTestObj.builder().id(persistence.generateId()).text("child").build();
    var scripted =
        new ScriptedPersistence(
            persistence,
            update -> {
              if (lostReply) {
                throw lostReply();
              }
              commitOther(referenceName, false);
              return update.get();
            });

    var attempts = new AtomicInteger();
    var result =
        new CommitterImpl<>(scripted, referenceName, CommitTestObj.class, String.class)
            .commit((state, refObjSupplier) -> {
              var attempt = "attempt-" + attempts.incrementAndGet();
              if (readBack && attempts.get() == 2) {
                soft.assertThat(state.persistence().fetch(objRef(child), AnotherTestObj.class))
                    .isEqualTo(child);
                soft.assertThat(state.persistence().fetchMany(AnotherTestObj.class, objRef(child)))
                    .containsExactly(child);
              }
              soft.assertThat(state.writeIfNew("child", child)).isSameAs(child);
              return state.commitResult(
                  attempt, CommitTestObj.builder().text(attempt), refObjSupplier.get());
            });

    soft.assertThat(result).contains("attempt-2");
    soft.assertThat(persistence.fetch(objRef(child), AnotherTestObj.class)).isEqualTo(child);
  }

  /** Objects that were only fetched must neither be overwritten nor deleted. */
  @Test
  public void fetchedObjectsMustNotBeWritten(TestInfo testInfo) {
    var referenceName = createReference(testInfo, true);
    var existing =
        persistence.write(
            AnotherTestObj.builder().id(persistence.generateId()).text("existing").build(),
            AnotherTestObj.class);
    var modified = AnotherTestObj.builder().id(existing.id()).text("modified").build();

    var committer =
        new CommitterImpl<>(persistence, referenceName, CommitTestObj.class, String.class);
    soft.assertThatIllegalStateException()
        .isThrownBy(() ->
            committer.commit((state, refObjSupplier) -> {
              state.persistence().fetch(objRef(existing), AnotherTestObj.class);
              state.writeIfNew("existing", modified);
              return state.commitResult(
                  "result", CommitTestObj.builder().text("result"), refObjSupplier.get());
            }))
        .withMessageContaining("is forbidden, because it is used by a fetched object");

    soft.assertThat(persistence.fetch(objRef(existing), AnotherTestObj.class)).isEqualTo(existing);
  }

  /**
   * A reference must not go back to an older commit, or to one that has not a higher sequence
   * number. After a lost reply, the history could not tell whether such an update was applied.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void newReferenceObjectMustHaveHigherSeq(boolean olderCommit, TestInfo testInfo) {
    var referenceName = createReference(testInfo, true);
    var older = persistence.fetchReferenceHead(referenceName, CommitTestObj.class).orElseThrow();
    commitOther(referenceName, false);
    var scripted =
        new ScriptedPersistence(
            persistence,
            update -> {
              throw lostReply();
            });

    soft.assertThatIllegalStateException()
        .isThrownBy(() ->
            new CommitterImpl<>(scripted, referenceName, CommitTestObj.class, CommitTestObj.class)
                .commit((state, refObjSupplier) -> {
                  var refObj = refObjSupplier.get().orElseThrow();
                  return Optional.ofNullable(
                      olderCommit
                          ? state.persistence().fetch(objRef(older), CommitTestObj.class)
                          : CommitTestObj.builder()
                              .from(refObj)
                              .id(persistence.generateId())
                              .tail(new long[] {refObj.id()})
                              .build());
                }))
        .withMessageContaining("must return an object with a higher sequence number");

    soft.assertThat(scripted.updates).hasValue(0);
    soft.assertThat(scripted.deleted).isEmpty();
    assertHead(referenceName, 2L, "other");
    soft.assertThat(persistence.fetch(objRef(older), CommitTestObj.class)).isEqualTo(older);
  }

  /** The result of an unsuccessful attempt must not become the result of a later one. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void resultOfUnsuccessfulAttemptIsNotReturned(boolean retryCommits, TestInfo testInfo)
      throws Exception {
    var referenceName = createReference(testInfo, true);
    var scripted =
        new ScriptedPersistence(
            persistence,
            update -> {
              commitOther(referenceName, false);
              return update.get();
            });

    var unsuccessful =
        CommitTestObj.builder().id(persistence.generateId()).seq(0).tail(new long[0]).build();
    var attempts = new AtomicInteger();
    var result =
        new CommitterImpl<>(scripted, referenceName, CommitTestObj.class, CommitTestObj.class)
            .commit((state, refObjSupplier) -> {
              var refObj = refObjSupplier.get();
              if (attempts.incrementAndGet() == 1) {
                return state.commitResult(
                    unsuccessful, CommitTestObj.builder().text("attempt-1"), refObj);
              }
              if (!retryCommits) {
                return refObj;
              }
              var head = refObj.orElseThrow();
              return Optional.of(
                  CommitTestObj.builder()
                      .id(persistence.generateId())
                      .seq(head.seq() + 1)
                      .tail(new long[] {head.id()})
                      .text("attempt-2")
                      .build());
            });

    soft.assertThat(attempts).hasValue(2);
    soft.assertThat(result)
        .isPresent()
        .isEqualTo(persistence.fetchReferenceHead(referenceName, CommitTestObj.class));
  }

  @Test
  public void missingResultOfRetryIsDetected(TestInfo testInfo) {
    var referenceName = createReference(testInfo, true);
    var scripted =
        new ScriptedPersistence(
            persistence,
            update -> {
              commitOther(referenceName, false);
              return update.get();
            });

    var attempts = new AtomicInteger();
    soft.assertThatIllegalStateException()
        .isThrownBy(() ->
            new CommitterImpl<>(scripted, referenceName, CommitTestObj.class, String.class)
                .commit((state, refObjSupplier) -> {
                  var refObj = refObjSupplier.get();
                  return attempts.incrementAndGet() == 1
                      ? state.commitResult("attempt-1", CommitTestObj.builder(), refObj)
                      : refObj;
                }))
        .withMessageStartingWith("CommitRetryable.attempt() did not set a non-null result");
  }

  /** The first attempt decides not to commit, but fails before it returns. */
  @Test
  public void noCommitOfFailedAttemptIsForgotten(TestInfo testInfo) throws Exception {
    var referenceName = createReference(testInfo, true);

    var attempts = new AtomicInteger();
    var result =
        new CommitterImpl<>(persistence, referenceName, CommitTestObj.class, String.class)
            .commit((state, refObjSupplier) -> {
              var refObj = refObjSupplier.get();
              if (attempts.incrementAndGet() == 1) {
                var ignored = state.noCommit("not committed");
                throw lostReply();
              }
              return state.commitResult(
                  "committed", CommitTestObj.builder().text("attempt-2"), refObj);
            });

    soft.assertThat(result).contains("committed");
    assertHead(referenceName, 2L, "attempt-2");
  }

  /** The commit fails with a {@link CommitException} after an attempt that persisted objects. */
  @Test
  public void commitExceptionCleansUpEarlierAttempts(TestInfo testInfo) {
    var referenceName = createReference(testInfo, true);
    var cleanupFailure = new RuntimeException("simulated cleanup failure");
    var scripted =
        new ScriptedPersistence(
            persistence,
            update -> {
              commitOther(referenceName, false);
              return update.get();
            }) {
          @Override
          public void deleteMany(ObjRef... ids) {
            super.deleteMany(ids);
            throw cleanupFailure;
          }
        };

    var persisted = new ArrayList<ObjRef>();
    soft.assertThatThrownBy(() ->
            new CommitterImpl<>(scripted, referenceName, CommitTestObj.class, String.class)
                .commit((state, refObjSupplier) -> {
                  var refObj = refObjSupplier.get();
                  if (!persisted.isEmpty()) {
                    throw new CommitException("failed commit") {};
                  }
                  var child =
                      AnotherTestObj.builder().id(persistence.generateId()).text("child").build();
                  state.writeIfNew("child", child);
                  var head = state.commitResult("result", CommitTestObj.builder(), refObj);
                  persisted.add(objRef(child));
                  persisted.add(objRef(head.orElseThrow()));
                  return head;
                }))
        .isInstanceOf(CommitException.class)
        .hasMessage("failed commit")
        .satisfies(e -> soft.assertThat(e.getSuppressed()).containsExactly(cleanupFailure));

    soft.assertThat(scripted.deleted).containsExactlyInAnyOrderElementsOf(persisted);
    soft.assertThat(persistence.fetchMany(Obj.class, persisted.toArray(new ObjRef[0])))
        .hasSize(2)
        .containsOnlyNulls();
  }

  /** What a {@link CommitRetryable} can answer instead of a new reference object. */
  enum Answer {
    NO_COMMIT,
    NO_CHANGE,
    COMMIT_EXCEPTION,
    RUNTIME_EXCEPTION;

    Optional<CommitTestObj> give(
        CommitterState<CommitTestObj, CommitTestObj> state, Optional<CommitTestObj> refObj) {
      return switch (this) {
        case NO_COMMIT -> state.noCommit(refObj.orElseThrow());
        case NO_CHANGE -> refObj;
        case COMMIT_EXCEPTION -> throw new CommitException(name()) {};
        case RUNTIME_EXCEPTION -> throw new RuntimeException(name());
      };
    }

    boolean isException() {
      return this == COMMIT_EXCEPTION || this == RUNTIME_EXCEPTION;
    }
  }

  /** The first attempt commits a new object, all later attempts give the answer. */
  private class CommitOnceThenAnswer implements CommitRetryable<CommitTestObj, CommitTestObj> {
    final CommitTestObj result =
        CommitTestObj.builder().id(persistence.generateId()).seq(0).tail(new long[0]).build();
    final List<ObjRef> written = new ArrayList<>();
    final Answer answer;
    final IntConsumer beforeAnswer;
    int attempts;

    CommitOnceThenAnswer(Answer answer, IntConsumer beforeAnswer) {
      this.answer = answer;
      this.beforeAnswer = beforeAnswer;
    }

    @Override
    public Optional<CommitTestObj> attempt(
        CommitterState<CommitTestObj, CommitTestObj> state,
        Supplier<Optional<CommitTestObj>> refObjSupplier) {
      var refObj = refObjSupplier.get();
      if (++attempts > 1) {
        beforeAnswer.accept(attempts);
        return answer.give(state, refObj);
      }
      var child = AnotherTestObj.builder().id(persistence.generateId()).text("child").build();
      state.writeOrReplace("child", child);
      var head = state.commitResult(result, CommitTestObj.builder().text("attempt-1"), refObj);
      written.add(objRef(child));
      written.add(objRef(head.orElseThrow()));
      return head;
    }
  }

  /**
   * The retry decides not to commit, although the reference update of the first attempt can still
   * be applied. The commit must not report that nothing was committed.
   */
  @ParameterizedTest
  @EnumSource
  public void answerOfRetryDoesNotHideUpdateAppliedLate(Answer answer, TestInfo testInfo)
      throws Exception {
    var referenceName = createReference(testInfo, true);
    var delayedUpdate = new AtomicReference<Supplier<Optional<Reference>>>();
    var scripted =
        new ScriptedPersistence(
            persistence,
            update -> {
              delayedUpdate.set(update);
              throw lostReply();
            });

    var retryable =
        new CommitOnceThenAnswer(
            answer, attempt -> soft.assertThat(delayedUpdate.get().get()).isPresent());
    var result =
        new CommitterImpl<>(scripted, referenceName, CommitTestObj.class, CommitTestObj.class)
            .commit(retryable);

    soft.assertThat(result).containsSame(retryable.result);
    soft.assertThat(retryable.attempts).isEqualTo(2);
    soft.assertThat(scripted.deleted).isEmpty();
    assertHead(referenceName, 2L, "attempt-1");
  }

  /**
   * Like {@link #answerOfRetryDoesNotHideUpdateAppliedLate}, but the retries run out before the
   * update is applied. The commit fails with a timeout and must keep the objects.
   */
  @ParameterizedTest
  @EnumSource
  public void answerOfRetryIsNotReturnedIfUpdateCanStillBeApplied(
      Answer answer, TestInfo testInfo) {
    var referenceName = createReference(testInfo, true);
    var delayedUpdate = new AtomicReference<Supplier<Optional<Reference>>>();
    var scripted =
        new ScriptedPersistence(
            persistence,
            update -> {
              delayedUpdate.set(update);
              throw lostReply();
            }) {
          @Override
          public PersistenceParams params() {
            return ONE_RETRY_PARAMS;
          }
        };

    var retryable = new CommitOnceThenAnswer(answer, attempt -> {});
    soft.assertThatThrownBy(() ->
            new CommitterImpl<>(scripted, referenceName, CommitTestObj.class, CommitTestObj.class)
                .commit(retryable))
        .isInstanceOf(RetryTimeoutException.class);

    soft.assertThat(retryable.attempts).isEqualTo(2);
    soft.assertThat(scripted.deleted).isEmpty();
    assertHead(referenceName, 1L, "other");

    soft.assertThat(delayedUpdate.get().get()).isPresent();
    assertHead(referenceName, 2L, "attempt-1");
    soft.assertThat(persistence.fetchMany(Obj.class, retryable.written.toArray(new ObjRef[0])))
        .hasSize(2)
        .doesNotContainNull();
  }

  /** Another commit took the place of the first attempt, so the next answer is final. */
  @ParameterizedTest
  @EnumSource
  public void answerOfRetryIsReturnedIfUpdateCanNoLongerBeApplied(
      Answer answer, TestInfo testInfo) {
    var referenceName = createReference(testInfo, true);
    var scripted =
        new ScriptedPersistence(
            persistence,
            update -> {
              throw lostReply();
            });

    var result = new AtomicReference<Optional<CommitTestObj>>();
    var retryable =
        new CommitOnceThenAnswer(
            answer,
            attempt -> {
              if (attempt == 2) {
                commitOther(referenceName, false);
              }
            });
    var failure =
        catchThrowable(() ->
            result.set(
                new CommitterImpl<>(
                        scripted, referenceName, CommitTestObj.class, CommitTestObj.class)
                    .commit(retryable)));

    if (answer.isException()) {
      soft.assertThat(failure).isInstanceOf(RuntimeException.class).hasMessage(answer.name());
    } else {
      soft.assertThat(failure).isNull();
      soft.assertThat(result.get())
          .isEqualTo(persistence.fetchReferenceHead(referenceName, CommitTestObj.class));
    }
    soft.assertThat(retryable.attempts).isEqualTo(3);
    soft.assertThat(scripted.deleted).containsExactlyInAnyOrderElementsOf(retryable.written);
    assertHead(referenceName, 2L, "other");
  }

  /**
   * Two attempts with a lost reply return the same reference object. The object that the second one
   * replaced must be kept, because the reference object may refer to it.
   */
  @Test
  public void lostRepliesOfSameReferenceObjectKeepObjectsOfBothAttempts(TestInfo testInfo) {
    var referenceName = createReference(testInfo, true);
    var delayedUpdate = new AtomicReference<Supplier<Optional<Reference>>>();
    var scripted =
        new ScriptedPersistence(
            persistence,
            update -> {
              delayedUpdate.set(update);
              throw lostReply();
            },
            update -> {
              throw lostReply();
            }) {
          @Override
          public PersistenceParams params() {
            return ONE_RETRY_PARAMS;
          }
        };

    var children = new ArrayList<ObjRef>();
    var head = new AtomicReference<Optional<CommitTestObj>>();
    soft.assertThatThrownBy(() ->
            new CommitterImpl<>(scripted, referenceName, CommitTestObj.class, String.class)
                .commit((state, refObjSupplier) -> {
                  var refObj = refObjSupplier.get();
                  var child =
                      AnotherTestObj.builder().id(persistence.generateId()).text("child").build();
                  state.writeOrReplace("child", child);
                  children.add(objRef(child));
                  var newHead =
                      state.commitResult("result", CommitTestObj.builder().text("result"), refObj);
                  head.compareAndSet(null, newHead);
                  return head.get();
                }))
        .isInstanceOf(RetryTimeoutException.class);

    soft.assertThat(scripted.deleted).isEmpty();
    soft.assertThat(delayedUpdate.get().get()).isPresent();
    soft.assertThat(children).hasSize(2);
    soft.assertThat(persistence.fetchMany(Obj.class, children.toArray(new ObjRef[0])))
        .doesNotContainNull();
  }

  /**
   * An object write with an unknown result may have persisted some of the objects. The objects that
   * no commit uses must be deleted.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void objectsOfUnknownWriteAreDeleted(boolean retryCommits, TestInfo testInfo)
      throws Exception {
    var referenceName = createReference(testInfo, true);
    var writes = new AtomicInteger();
    var scripted =
        new ScriptedPersistence(persistence) {
          @Override
          @SafeVarargs
          public final <T extends Obj> T[] writeMany(Class<T> clazz, T... objs) {
            var written = delegate.writeMany(clazz, objs);
            if (writes.incrementAndGet() == 1) {
              throw lostReply();
            }
            return written;
          }
        };

    var child = AnotherTestObj.builder().id(persistence.generateId()).text("child").build();
    var heads = new ArrayList<ObjRef>();
    var result =
        new CommitterImpl<>(scripted, referenceName, CommitTestObj.class, String.class)
            .commit((state, refObjSupplier) -> {
              var refObj = refObjSupplier.get();
              if (!heads.isEmpty() && !retryCommits) {
                return state.noCommit("not committed");
              }
              state.writeIfNew("child", child);
              var head = state.commitResult("committed", CommitTestObj.builder(), refObj);
              heads.add(objRef(head.orElseThrow()));
              return head;
            });

    soft.assertThat(result).contains(retryCommits ? "committed" : "not committed");
    soft.assertThat(persistence.fetch(heads.getFirst(), CommitTestObj.class)).isNull();
    soft.assertThat(persistence.fetch(objRef(child), AnotherTestObj.class))
        .isEqualTo(retryCommits ? child : null);
    soft.assertThat(persistence.fetchReferenceHead(referenceName, CommitTestObj.class)).isPresent();
  }

  /** The number of parts is only known after a successful write, and needed to delete them all. */
  @Test
  public void allPartsAreDeletedAfterUnknownWrite(TestInfo testInfo) throws Exception {
    var referenceName = createReference(testInfo, true);
    var attempts = new AtomicInteger();
    var scripted =
        new ScriptedPersistence(
            persistence,
            update -> {
              commitOther(referenceName, false);
              return update.get();
            }) {
          @Override
          @SafeVarargs
          public final <T extends Obj> T[] writeMany(Class<T> clazz, T... objs) {
            if (attempts.get() == 1) {
              throw lostReply();
            }
            return delegate.writeMany(clazz, objs);
          }
        };

    var child =
        AnotherTestObj.builder().id(persistence.generateId()).binary(multiPartBinary()).build();
    var result =
        new CommitterImpl<>(scripted, referenceName, CommitTestObj.class, String.class)
            .commit((state, refObjSupplier) -> {
              var refObj = refObjSupplier.get();
              if (attempts.incrementAndGet() == 3) {
                return state.noCommit("not committed");
              }
              state.writeIfNew("child", child);
              return state.commitResult("committed", CommitTestObj.builder(), refObj);
            });

    soft.assertThat(result).contains("not committed");
    soft.assertThat(scripted.deleted)
        .filteredOn(objRef(child)::equals)
        .singleElement()
        .satisfies(id -> soft.assertThat(id.numParts()).isGreaterThan(1));
  }

  /** A retry must be able to read what {@code writeIfNew()} returned, persisted or not. */
  @Test
  public void retryReadsObjectsOfUnknownWrite(TestInfo testInfo) throws Exception {
    var referenceName = createReference(testInfo, true);
    var writes = new AtomicInteger();
    var scripted =
        new ScriptedPersistence(persistence) {
          @Override
          @SafeVarargs
          public final <T extends Obj> T[] writeMany(Class<T> clazz, T... objs) {
            if (writes.incrementAndGet() == 1) {
              throw lostReply();
            }
            return delegate.writeMany(clazz, objs);
          }
        };

    var child = AnotherTestObj.builder().id(persistence.generateId()).text("child").build();
    var result =
        new CommitterImpl<>(scripted, referenceName, CommitTestObj.class, String.class)
            .commit((state, refObjSupplier) -> {
              state.writeIfNew("child", child);
              soft.assertThat(state.getWrittenById(objRef(child), AnotherTestObj.class))
                  .isEqualTo(child);
              soft.assertThat(state.persistence().fetch(objRef(child), AnotherTestObj.class))
                  .isEqualTo(child);
              return state.commitResult("result", CommitTestObj.builder(), refObjSupplier.get());
            });

    soft.assertThat(writes).hasValue(2);
    soft.assertThat(result).contains("result");
  }

  /**
   * The update of the first attempt is never applied and its place is taken by another commit. Its
   * objects must be deleted, once nothing can refer to them anymore.
   */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void objectsOfAttemptThatCanNoLongerBeAppliedAreDeleted(
      boolean takenByOther, TestInfo testInfo) throws Exception {
    var referenceName = createReference(testInfo, true);
    var scripted =
        new ScriptedPersistence(
            persistence,
            update -> {
              if (takenByOther) {
                commitOther(referenceName, false);
              }
              throw lostReply();
            });

    var children = new ArrayList<ObjRef>();
    var heads = new ArrayList<ObjRef>();
    var result = commitWithNewChild(scripted, referenceName, children, heads);

    soft.assertThat(result).contains("attempt-2");
    soft.assertThat(scripted.deleted).containsExactlyInAnyOrder(children.get(0), heads.get(0));
    soft.assertThat(persistence.fetchMany(Obj.class, children.get(1), heads.get(1)))
        .doesNotContainNull();
  }

  /** The first attempt loses against another commit, the second one is applied without a reply. */
  @Test
  public void lostReplyKeepsOnlyObjectsOfThatAttempt(TestInfo testInfo) throws Exception {
    var referenceName = createReference(testInfo, true);
    var scripted =
        new ScriptedPersistence(
            persistence,
            update -> {
              commitOther(referenceName, false);
              return update.get();
            },
            update -> {
              soft.assertThat(update.get()).isPresent();
              throw lostReply();
            });

    var children = new ArrayList<ObjRef>();
    var heads = new ArrayList<ObjRef>();
    var result = commitWithNewChild(scripted, referenceName, children, heads);

    soft.assertThat(result).contains("attempt-2");
    soft.assertThat(scripted.deleted).containsExactlyInAnyOrder(children.get(0), heads.get(0));
    soft.assertThat(persistence.fetchMany(Obj.class, children.get(1), heads.get(1)))
        .doesNotContainNull();
  }

  /** The commit fails after its reference update was applied, with or without a lost reply. */
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void failureAfterAppliedUpdateKeepsObjects(boolean lostReply, TestInfo testInfo) {
    var referenceName = createReference(testInfo, true);
    var scripted =
        new ScriptedPersistence(
            persistence,
            update -> {
              var updated = update.get();
              if (lostReply) {
                throw lostReply();
              }
              return updated;
            });
    var statsFailure = new RuntimeException("simulated stats consumer failure");

    var child = AnotherTestObj.builder().id(persistence.generateId()).text("child").build();
    soft.assertThatThrownBy(() ->
            new CommitterImpl<>(scripted, referenceName, CommitTestObj.class, String.class)
                .commit(
                    (state, refObjSupplier) -> {
                      state.writeIfNew("child", child);
                      return state.commitResult(
                          "result", CommitTestObj.builder().text("result"), refObjSupplier.get());
                    },
                    (result, retries, sleepTimeMillis, totalDurationNanos) -> {
                      throw statsFailure;
                    }))
        .isSameAs(statsFailure);

    soft.assertThat(scripted.deleted).isEmpty();
    assertHead(referenceName, 2L, "result");
    soft.assertThat(persistence.fetch(objRef(child), AnotherTestObj.class)).isEqualTo(child);
  }

  /** Objects that an earlier attempt left to be persisted are no change of this attempt. */
  @Test
  public void noChangeAfterAttemptThatDidNotPersistItsObjects(TestInfo testInfo) throws Exception {
    var referenceName = createReference(testInfo, true);
    var scripted = new ScriptedPersistence(persistence);

    var child = AnotherTestObj.builder().id(persistence.generateId()).text("child").build();
    var attempts = new AtomicInteger();
    var result =
        new CommitterImpl<>(scripted, referenceName, CommitTestObj.class, CommitTestObj.class)
            .commit((state, refObjSupplier) -> {
              var refObj = refObjSupplier.get();
              if (attempts.incrementAndGet() == 1) {
                state.writeIfNew("child", child);
                // For example a read
                throw lostReply();
              }
              return refObj;
            });

    soft.assertThat(result)
        .isPresent()
        .isEqualTo(persistence.fetchReferenceHead(referenceName, CommitTestObj.class));
    soft.assertThat(scripted.updates).hasValue(0);
    soft.assertThat(persistence.fetch(objRef(child), AnotherTestObj.class)).isNull();
  }

  /** An object that is scheduled for deletion must not be written again. */
  @Test
  public void replacedObjectMustNotBeWrittenAgain(TestInfo testInfo) {
    var referenceName = createReference(testInfo, true);
    var one = AnotherTestObj.builder().id(persistence.generateId()).text("one").build();
    var two = AnotherTestObj.builder().id(persistence.generateId()).text("two").build();

    soft.assertThatIllegalStateException()
        .isThrownBy(() ->
            new CommitterImpl<>(persistence, referenceName, CommitTestObj.class, String.class)
                .commit((state, refObjSupplier) -> {
                  state.writeOrReplace("child", one);
                  state.writeOrReplace("child", two);
                  state.writeOrReplace("child", one);
                  return state.commitResult(
                      "result", CommitTestObj.builder().text("result"), refObjSupplier.get());
                }))
        .withMessageContaining("to be persisted has already been used");

    assertHead(referenceName, 1L, "other");
  }

  /** A retry must only write its own objects, not those that it replaced. */
  @Test
  public void replacedObjectsOfUnknownWritesAreNotWrittenAgain(TestInfo testInfo) throws Exception {
    var referenceName = createReference(testInfo, true);
    var writes = new ArrayList<List<ObjRef>>();
    var scripted =
        new ScriptedPersistence(persistence) {
          @Override
          @SafeVarargs
          public final <T extends Obj> T[] writeMany(Class<T> clazz, T... objs) {
            writes.add(Arrays.stream(objs).map(ObjRef::objRef).toList());
            var written = delegate.writeMany(clazz, objs);
            if (writes.size() <= 3) {
              throw lostReply();
            }
            return written;
          }
        };

    var children = new ArrayList<ObjRef>();
    var heads = new ArrayList<ObjRef>();
    var result = commitWithNewChild(scripted, referenceName, children, heads);

    soft.assertThat(result).contains("attempt-4");
    soft.assertThat(writes).hasSize(4);
    for (int i = 0; i < writes.size(); i++) {
      soft.assertThat(writes.get(i)).containsExactly(children.get(i), heads.get(i));
    }
    // The replaced objects were persisted, so the cleanup must still delete them.
    soft.assertThat(scripted.deleted)
        .containsExactlyInAnyOrderElementsOf(
            Stream.concat(children.subList(0, 3).stream(), heads.subList(0, 3).stream()).toList());
    soft.assertThat(persistence.fetchMany(Obj.class, children.get(3), heads.get(3)))
        .doesNotContainNull();
  }

  /** After an unknown write, the retry can read the pending objects, but not the replaced ones. */
  @Test
  public void replacedObjectOfUnknownWriteIsNotReadable(TestInfo testInfo) throws Exception {
    var referenceName = createReference(testInfo, true);
    var writes = new AtomicInteger();
    var scripted =
        new ScriptedPersistence(persistence) {
          @Override
          @SafeVarargs
          public final <T extends Obj> T[] writeMany(Class<T> clazz, T... objs) {
            if (writes.incrementAndGet() == 1) {
              throw lostReply();
            }
            return delegate.writeMany(clazz, objs);
          }
        };

    var children = new ArrayList<AnotherTestObj>();
    var result =
        new CommitterImpl<>(scripted, referenceName, CommitTestObj.class, String.class)
            .commit((state, refObjSupplier) -> {
              var child =
                  AnotherTestObj.builder().id(persistence.generateId()).text("child").build();
              state.writeOrReplace("child", child);
              children.add(child);
              for (var written : children) {
                var id = objRef(written);
                var expected = written == child ? child : null;
                soft.assertThat(state.getWrittenById(id, AnotherTestObj.class)).isEqualTo(expected);
                soft.assertThat(state.persistence().fetch(id, AnotherTestObj.class))
                    .isEqualTo(expected);
                soft.assertThat(state.persistence().fetchMany(AnotherTestObj.class, id))
                    .containsExactly(expected);
              }
              return state.commitResult("result", CommitTestObj.builder(), refObjSupplier.get());
            });

    soft.assertThat(result).contains("result");
    soft.assertThat(children).hasSize(2);
  }

  /**
   * The reference must have the number of parts of its head, otherwise readers need two requests.
   */
  @Test
  public void multiPartHeadIsFetchedWithOneRequest(
      @PolarisPersistence Backend backend, TestInfo testInfo) throws Exception {
    var fetches = new AtomicInteger();
    var countingPersistence =
        backend.newPersistence(
            target -> countingFetches(target, fetches),
            persistence.params(),
            persistence.realmId(),
            persistence.monotonicClock(),
            persistence.idGenerator());

    var referenceName = createReference(testInfo, false);
    commitOther(referenceName, true);

    var pointer = persistence.fetchReference(referenceName).pointer().orElseThrow();
    var head = countingPersistence.fetch(pointer, CommitTestObj.class);
    soft.assertThat(head).isNotNull();
    soft.assertThat(head.numParts()).isGreaterThan(1);
    soft.assertThat(pointer.numParts()).isEqualTo(head.numParts());
    soft.assertThat(fetches).hasValue(1);
  }

  private static Backend countingFetches(Backend target, AtomicInteger fetches) {
    return (Backend)
        Proxy.newProxyInstance(
            Backend.class.getClassLoader(),
            new Class<?>[] {Backend.class},
            (proxy, method, args) -> {
              if (method.getName().equals("fetch")) {
                fetches.incrementAndGet();
              }
              return method.invoke(target, args);
            });
  }

  private String createReference(TestInfo testInfo, boolean initialCommit) {
    var referenceName =
        testInfo.getTestMethod().orElseThrow().getName() + "-" + persistence.generateId();
    persistence.createReference(referenceName, Optional.empty());
    if (initialCommit) {
      commitOther(referenceName, false);
    }
    return referenceName;
  }

  private void commitOther(String referenceName, boolean multiPart) {
    new CommitterImpl<>(persistence, referenceName, CommitTestObj.class, String.class)
        .commitRuntimeException((state, refObjSupplier) ->
            state.commitResult(
                "other",
                CommitTestObj.builder()
                    .text("other")
                    .binary(multiPart ? multiPartBinary() : new byte[0]),
                refObjSupplier.get()));
  }

  private byte[] multiPartBinary() {
    return new byte[persistence.maxSerializedValueSize() + 1];
  }

  /** Commits an object with the text {@code attempt-<n>}, which is also the result. */
  private static Optional<String> commitAttempts(
      Persistence persistence, String referenceName, AtomicInteger attempts) throws Exception {
    return new CommitterImpl<>(persistence, referenceName, CommitTestObj.class, String.class)
        .commit((state, refObjSupplier) -> {
          var attempt = "attempt-" + attempts.incrementAndGet();
          return state.commitResult(
              attempt, CommitTestObj.builder().text(attempt), refObjSupplier.get());
        });
  }

  /** Like {@link #commitAttempts}, and each attempt replaces the child of the previous one. */
  private Optional<String> commitWithNewChild(
      Persistence persistence, String referenceName, List<ObjRef> children, List<ObjRef> heads)
      throws Exception {
    return new CommitterImpl<>(persistence, referenceName, CommitTestObj.class, String.class)
        .commit((state, refObjSupplier) -> {
          var refObj = refObjSupplier.get();
          var child = AnotherTestObj.builder().id(persistence.generateId()).text("child").build();
          state.writeOrReplace("child", child);
          children.add(objRef(child));
          var attempt = "attempt-" + children.size();
          var head = state.commitResult(attempt, CommitTestObj.builder().text(attempt), refObj);
          heads.add(objRef(head.orElseThrow()));
          return head;
        });
  }

  private void assertHead(String referenceName, long seq, String text) {
    soft.assertThat(persistence.fetchReferenceHead(referenceName, CommitTestObj.class))
        .get()
        .extracting(CommitTestObj::seq, CommitTestObj::text)
        .containsExactly(seq, text);
  }

  private static UnknownOperationResultException lostReply() {
    return new UnknownOperationResultException(new RuntimeException("simulated lost reply"));
  }

  /**
   * Passes the first reference updates to the given steps, one per update, and records what the
   * committer fetches and deletes.
   */
  private static class ScriptedPersistence extends DelegatingPersistence {
    @FunctionalInterface
    interface UpdateStep {
      Optional<Reference> run(Supplier<Optional<Reference>> update);
    }

    final List<UpdateStep> steps;
    final AtomicInteger updates = new AtomicInteger();
    final Set<Long> heads = new HashSet<>();
    final List<Obj> fetched = new ArrayList<>();
    final List<ObjRef> deleted = new ArrayList<>();

    ScriptedPersistence(Persistence persistence, UpdateStep... steps) {
      super(persistence);
      this.steps = List.of(steps);
    }

    /** The fetched objects that were not the head when the committer read the reference. */
    List<Obj> fetchedAncestors() {
      return fetched.stream().filter(obj -> !heads.contains(obj.id())).toList();
    }

    @Override
    public Reference fetchReferenceForUpdate(String name) {
      var reference = delegate.fetchReferenceForUpdate(name);
      reference.pointer().map(ObjRef::id).ifPresent(heads::add);
      return reference;
    }

    @Override
    public <T extends Obj> T fetch(ObjRef id, Class<T> clazz) {
      var obj = delegate.fetch(id, clazz);
      fetched.add(obj);
      return obj;
    }

    @Override
    public Optional<Reference> updateReferencePointer(Reference reference, ObjRef newPointer) {
      var step = updates.getAndIncrement();
      return step < steps.size()
          ? steps.get(step).run(() -> delegate.updateReferencePointer(reference, newPointer))
          : delegate.updateReferencePointer(reference, newPointer);
    }

    @Override
    public void deleteMany(ObjRef... ids) {
      deleted.addAll(Arrays.asList(ids));
      delegate.deleteMany(ids);
    }
  }

  /**
   * The reference update fails with an exception that does not tell whether it was applied. The new
   * head and its objects must be kept, but not the head of the earlier attempt that was refused,
   * nor the object that only this head refers to.
   */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void failedPointerUpdateRetainsPersistedObjects(boolean applied, TestInfo testInfo) {
    var initialObj =
        persistence.write(
            CommitTestObj.builder()
                .id(persistence.generateId())
                .text("initial")
                .seq(1)
                .tail(new long[0])
                .build(),
            CommitTestObj.class);
    var referenceName = testInfo.getTestMethod().orElseThrow().getName() + applied;
    var reused = AnotherTestObj.builder().id(persistence.generateId()).text("reused").build();
    var replaced = new ArrayList<AnotherTestObj>();
    var newPointers = new ArrayList<ObjRef>();
    var updateFailure = new RuntimeException("simulated connection failure");

    persistence.createReference(referenceName, Optional.of(objRef(initialObj)));

    var failingUpdatePersistence =
        new DelegatingPersistence(persistence) {
          @Override
          public Optional<Reference> updateReferencePointer(
              Reference reference, ObjRef newPointer) {
            newPointers.add(newPointer);
            if (newPointers.size() == 1) {
              return Optional.empty();
            }
            if (applied) {
              delegate.updateReferencePointer(reference, newPointer);
            }
            throw updateFailure;
          }
        };

    var committer =
        new CommitterImpl<>(
            failingUpdatePersistence, referenceName, CommitTestObj.class, String.class);
    soft.assertThatThrownBy(() ->
            committer.commit((state, refObjSupplier) -> {
              state.writeIfNew("reused", reused);
              replaced.add(
                  AnotherTestObj.builder().id(persistence.generateId()).text("replaced").build());
              state.writeOrReplace("replaced", replaced.getLast());
              return state.commitResult(
                  "result", CommitTestObj.builder().text("result"), refObjSupplier.get());
            }))
        .isSameAs(updateFailure);

    soft.assertThat(newPointers).hasSize(2);
    soft.assertThat(persistence.fetchReferenceHead(referenceName, CommitTestObj.class))
        .get()
        .extracting(CommitTestObj::text)
        .isEqualTo(applied ? "result" : "initial");
    soft.assertThat(persistence.fetch(newPointers.getFirst(), CommitTestObj.class)).isNull();
    soft.assertThat(persistence.fetch(newPointers.getLast(), CommitTestObj.class)).isNotNull();
    soft.assertThat(persistence.fetch(objRef(reused.withNumParts(1)), AnotherTestObj.class))
        .isEqualTo(reused.withNumParts(1));
    // Only the refused head of the first attempt can refer to this object
    soft.assertThat(persistence.fetch(objRef(replaced.getFirst()), AnotherTestObj.class)).isNull();
    var written = replaced.getLast().withNumParts(1);
    soft.assertThat(persistence.fetch(objRef(written), AnotherTestObj.class)).isEqualTo(written);
  }

  @Test
  public void cleanupFailureDoesNotMaskCommitFailure(TestInfo testInfo) {
    var initialObj =
        persistence.write(
            CommitTestObj.builder()
                .id(persistence.generateId())
                .text("initial")
                .seq(1)
                .tail(new long[0])
                .build(),
            CommitTestObj.class);
    var referenceName = testInfo.getTestMethod().orElseThrow().getName();
    var cleanupFailure = new RuntimeException("simulated cleanup failure");

    persistence.createReference(referenceName, Optional.of(objRef(initialObj)));

    var failingCleanupPersistence =
        new DelegatingPersistence(persistence) {
          @Override
          public Optional<Reference> updateReferencePointer(
              Reference reference, ObjRef newPointer) {
            return Optional.empty();
          }

          @Override
          public void deleteMany(ObjRef... ids) {
            throw cleanupFailure;
          }

          @Override
          public PersistenceParams params() {
            return ONE_RETRY_PARAMS;
          }
        };

    var committer =
        new CommitterImpl<>(
            failingCleanupPersistence, referenceName, CommitTestObj.class, String.class);
    soft.assertThatThrownBy(() ->
            committer.commit((state, refObjSupplier) ->
                state.commitResult(
                    "result", CommitTestObj.builder().text("result"), refObjSupplier.get())))
        .isInstanceOfSatisfying(
            RetryTimeoutException.class,
            e -> soft.assertThat(e.getSuppressed()).containsExactly(cleanupFailure));
  }

  @Test
  public void cleanupFailureDoesNotMaskSuccessfulCommit(TestInfo testInfo) throws Exception {
    var initialObj =
        persistence.write(
            CommitTestObj.builder()
                .id(persistence.generateId())
                .text("initial")
                .seq(1)
                .tail(new long[0])
                .build(),
            CommitTestObj.class);
    var referenceName = testInfo.getTestMethod().orElseThrow().getName();
    var cleanupFailure = new RuntimeException("simulated cleanup failure");
    var updateAttempts = new AtomicInteger();

    persistence.createReference(referenceName, Optional.of(objRef(initialObj)));

    var failingCleanupPersistence =
        new DelegatingPersistence(persistence) {
          @Override
          public Optional<Reference> updateReferencePointer(
              Reference reference, ObjRef newPointer) {
            if (updateAttempts.incrementAndGet() == 1) {
              return Optional.empty();
            }
            return delegate.updateReferencePointer(reference, newPointer);
          }

          @Override
          public void deleteMany(ObjRef... ids) {
            throw cleanupFailure;
          }

          @Override
          public PersistenceParams params() {
            return ONE_RETRY_PARAMS;
          }
        };

    var committer =
        new CommitterImpl<>(
            failingCleanupPersistence, referenceName, CommitTestObj.class, String.class);
    soft.assertThat(
            committer.commit((state, refObjSupplier) ->
                state.commitResult(
                    "result", CommitTestObj.builder().text("result"), refObjSupplier.get())))
        .contains("result");

    soft.assertThat(updateAttempts).hasValue(2);
    soft.assertThat(persistence.fetchReferenceHead(referenceName, CommitTestObj.class))
        .get()
        .extracting(CommitTestObj::text)
        .isEqualTo("result");
  }

  @Test
  public void synchronizingLocallySerializesConcurrentCommits(TestInfo testInfo) throws Exception {
    var initialObj =
        persistence.write(
            CommitTestObj.builder()
                .id(persistence.generateId())
                .text("initial")
                .seq(1)
                .tail(new long[0])
                .build(),
            CommitTestObj.class);
    var referenceName = testInfo.getTestMethod().orElseThrow().getName();

    persistence.write(initialObj, CommitTestObj.class);
    persistence.createReference(referenceName, Optional.of(objRef(initialObj)));

    var committer =
        persistence
            .createCommitter(referenceName, CommitTestObj.class, String.class)
            .synchronizingLocally();
    var firstEntered = new CountDownLatch(1);
    var releaseFirst = new CountDownLatch(1);
    var secondEntered = new CountDownLatch(1);
    var thirdEntered = new CountDownLatch(1);
    var firstReleased = new AtomicBoolean();
    var executor = Executors.newFixedThreadPool(2);
    try {
      var first =
          executor.submit(() ->
              committer.commit((state, refObjSupplier) -> {
                firstEntered.countDown();
                try {
                  if (!releaseFirst.await(5, TimeUnit.SECONDS)) {
                    throw new AssertionError("Timed out waiting to release first commit");
                  }
                } catch (InterruptedException e) {
                  Thread.currentThread().interrupt();
                  throw new RuntimeException(e);
                }
                var result =
                    state.commitResult(
                        "first", CommitTestObj.builder().text("first"), refObjSupplier.get());
                firstReleased.set(true);
                return result;
              }));
      soft.assertThat(firstEntered.await(5, TimeUnit.SECONDS)).isTrue();

      var second =
          executor.submit(() ->
              committer.commit((state, refObjSupplier) -> {
                secondEntered.countDown();
                if (!firstReleased.get()) {
                  throw new AssertionError(
                      "Second synchronized commit started before first commit finished");
                }
                return state.commitResult(
                    "second", CommitTestObj.builder().text("second"), refObjSupplier.get());
              }));

      soft.assertThat(secondEntered.await(200, TimeUnit.MILLISECONDS)).isFalse();
      var third =
          executor.submit(() -> {
            thirdEntered.countDown();
            return "third";
          });
      soft.assertThat(thirdEntered.await(200, TimeUnit.MILLISECONDS)).isFalse();
      releaseFirst.countDown();
      soft.assertThat(first.get(5, TimeUnit.SECONDS)).contains("first");
      soft.assertThat(second.get(5, TimeUnit.SECONDS)).contains("second");
      soft.assertThat(third.get(5, TimeUnit.SECONDS)).isEqualTo("third");
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  public void writeIntentSuccessfulCommitAfterFourRetries(TestInfo testInfo) throws Exception {
    var initialObj =
        persistence.write(
            CommitTestObj.builder()
                .id(persistence.generateId())
                .text("initial")
                .seq(1)
                .tail(new long[0])
                .build(),
            CommitTestObj.class);
    var referenceName = testInfo.getTestMethod().orElseThrow().getName();

    var createdObjs = new ArrayList<ObjRef>();
    var expectedObjs = new ArrayList<ObjRef>();
    var iteration = new AtomicInteger();

    persistence.write(initialObj, CommitTestObj.class);
    persistence.createReference(referenceName, Optional.of(objRef(initialObj)));

    soft.assertThat(
            persistence
                .createCommitter(referenceName, CommitTestObj.class, String.class)
                .commit((state, refObjSupplier) -> {
                  var refObj = refObjSupplier.get();
                  soft.assertThat(refObj).get().isEqualTo(initialObj).isNotSameAs(initialObj);

                  var attempt = iteration.incrementAndGet();

                  if (attempt == 1) {

                    var anotherObj1 =
                        AnotherTestObj.builder()
                            .id(persistence.generateId())
                            .text("another 1, attempt " + attempt)
                            .build();
                    var anotherObj2 =
                        AnotherTestObj.builder()
                            .id(persistence.generateId())
                            .text("another 2, attempt " + attempt)
                            .build();

                    createdObjs.add(objRef(anotherObj1));
                    createdObjs.add(objRef(anotherObj2));

                    soft.assertThat(state.getWrittenByKey("another 1")).isNull();
                    soft.assertThat(state.getWrittenByKey("another 2")).isNull();

                    soft.assertThatCode(() -> state.writeIntent("another 1", anotherObj1))
                        .doesNotThrowAnyException();
                    soft.assertThatCode(() -> state.writeIntent("another 2", anotherObj2))
                        .doesNotThrowAnyException();
                    expectedObjs.add(objRef(anotherObj1));
                    expectedObjs.add(objRef(anotherObj2));
                  } else {
                    soft.assertThat(state.getWrittenByKey("another 1")).isNotNull();
                    soft.assertThat(state.getWrittenByKey("another 2")).isNotNull();
                  }

                  if (attempt < 4) {
                    // retry
                    return Optional.empty();
                  }

                  var resultObj = CommitTestObj.builder().text("result");

                  var r = state.commitResult("foo", resultObj, refObj);
                  expectedObjs.add(objRef(r.orElseThrow()));
                  return r;
                }))
        .contains("foo");

    soft.assertThat(expectedObjs).hasSize(3).doesNotHaveDuplicates();

    // 4 attempts, 2 x 'AnotherTestObj'
    soft.assertThat(createdObjs).hasSize(2).doesNotHaveDuplicates();

    var unexpectedObjs = new HashSet<>(createdObjs);
    expectedObjs.forEach(unexpectedObjs::remove);
    soft.assertThat(unexpectedObjs).isEmpty();

    soft.assertThat(persistence.fetchMany(Obj.class, withPartNum1(expectedObjs)))
        .hasSize(3)
        .doesNotContainNull();
    soft.assertThat(persistence.fetch(objRef(initialObj.withNumParts(1)), CommitTestObj.class))
        .isEqualTo(initialObj.withNumParts(1));
  }

  @Test
  public void writeIfNewSuccessfulCommitAfterFourRetries(TestInfo testInfo) throws Exception {
    var initialObj =
        persistence.write(
            CommitTestObj.builder()
                .id(persistence.generateId())
                .text("initial")
                .seq(1)
                .tail(new long[0])
                .build(),
            CommitTestObj.class);
    var referenceName = testInfo.getTestMethod().orElseThrow().getName();

    var createdObjs = new ArrayList<ObjRef>();
    var expectedObjs = new ArrayList<ObjRef>();
    var iteration = new AtomicInteger();

    persistence.write(initialObj, CommitTestObj.class);
    persistence.createReference(referenceName, Optional.of(objRef(initialObj)));

    soft.assertThat(
            persistence
                .createCommitter(referenceName, CommitTestObj.class, String.class)
                .commit((state, refObjSupplier) -> {
                  var refObj = refObjSupplier.get();
                  soft.assertThat(refObj).get().isEqualTo(initialObj).isNotSameAs(initialObj);

                  var attempt = iteration.incrementAndGet();

                  var anotherObj1 =
                      AnotherTestObj.builder()
                          .id(persistence.generateId())
                          .text("another 1, attempt " + attempt)
                          .build();
                  var anotherObj2 =
                      AnotherTestObj.builder()
                          .id(persistence.generateId())
                          .text("another 2, attempt " + attempt)
                          .build();

                  createdObjs.add(objRef(anotherObj1));
                  createdObjs.add(objRef(anotherObj2));

                  if (attempt == 1) {
                    soft.assertThat(state.getWrittenByKey("another 1")).isNull();
                    soft.assertThat(state.getWrittenByKey("another 2")).isNull();

                    soft.assertThat(state.writeIfNew("another 1", anotherObj1))
                        .isSameAs(anotherObj1);
                    soft.assertThat(state.writeIfNew("another 2", anotherObj2))
                        .isSameAs(anotherObj2);
                    expectedObjs.add(objRef(anotherObj1));
                    expectedObjs.add(objRef(anotherObj2));
                  } else {
                    soft.assertThat(state.getWrittenByKey("another 1")).isNotNull();
                    soft.assertThat(state.getWrittenByKey("another 2")).isNotNull();

                    soft.assertThat(state.writeIfNew("another 1", anotherObj1))
                        .isNotEqualTo(anotherObj1);
                    soft.assertThat(state.writeIfNew("another 2", anotherObj2))
                        .isNotEqualTo(anotherObj2);
                  }

                  if (attempt < 4) {
                    // retry
                    return Optional.empty();
                  }

                  var resultObj = CommitTestObj.builder().text("result");

                  var r = state.commitResult("foo", resultObj, refObj);
                  expectedObjs.add(objRef(r.orElseThrow()));
                  return r;
                }))
        .contains("foo");

    soft.assertThat(expectedObjs).hasSize(3).doesNotHaveDuplicates();

    // 4 attempts, 2 x 'AnotherTestObj'
    soft.assertThat(createdObjs).hasSize(4 * 2).doesNotHaveDuplicates();

    var unexpectedObjs = new HashSet<>(createdObjs);
    expectedObjs.forEach(unexpectedObjs::remove);
    soft.assertThat(unexpectedObjs).hasSize(6);

    soft.assertThat(persistence.fetchMany(Obj.class, withPartNum1(unexpectedObjs)))
        .hasSize(6)
        .containsOnlyNulls();
    soft.assertThat(persistence.fetchMany(Obj.class, withPartNum1(expectedObjs)))
        .hasSize(3)
        .doesNotContainNull();
    soft.assertThat(persistence.fetch(objRef(initialObj.withNumParts(1)), CommitTestObj.class))
        .isEqualTo(initialObj.withNumParts(1));
  }

  @Test
  public void writeOrReplaceSuccessfulCommitAfterFourRetries(TestInfo testInfo) throws Exception {
    var initialObj =
        persistence.write(
            CommitTestObj.builder()
                .id(persistence.generateId())
                .text("initial")
                .seq(1)
                .tail(new long[0])
                .build(),
            CommitTestObj.class);
    var referenceName = testInfo.getTestMethod().orElseThrow().getName();

    var createdObjs = new ArrayList<ObjRef>();
    var expectedObjs = new ArrayList<ObjRef>();
    var iteration = new AtomicInteger();

    persistence.write(initialObj, CommitTestObj.class);
    persistence.createReference(referenceName, Optional.of(objRef(initialObj)));

    soft.assertThat(
            persistence
                .createCommitter(referenceName, CommitTestObj.class, String.class)
                .commit((state, refObjSupplier) -> {
                  var refObj = refObjSupplier.get();
                  soft.assertThat(refObj).get().isEqualTo(initialObj).isNotSameAs(initialObj);

                  var attempt = iteration.incrementAndGet();

                  var anotherObj1 =
                      AnotherTestObj.builder()
                          .id(persistence.generateId())
                          .text("another 1, attempt " + attempt)
                          .build();
                  var anotherObj2 =
                      AnotherTestObj.builder()
                          .id(persistence.generateId())
                          .text("another 2, attempt " + attempt)
                          .build();

                  createdObjs.add(objRef(anotherObj1));
                  createdObjs.add(objRef(anotherObj2));

                  if (attempt == 1) {
                    soft.assertThat(state.getWrittenByKey("another 1")).isNull();
                    soft.assertThat(state.getWrittenByKey("another 2")).isNull();
                  } else {
                    soft.assertThat(state.getWrittenByKey("another 1")).isNotNull();
                    soft.assertThat(state.getWrittenByKey("another 2")).isNotNull();
                  }

                  state.writeOrReplace("another 1", anotherObj1);
                  state.writeOrReplace("another 2", anotherObj2);

                  soft.assertThat(state.getWrittenByKey("another 1")).isNotNull();
                  soft.assertThat(state.getWrittenByKey("another 2")).isNotNull();

                  if (attempt < 4) {
                    // retry
                    return Optional.empty();
                  }

                  var resultObj = CommitTestObj.builder().text("result");

                  expectedObjs.add(objRef(anotherObj1));
                  expectedObjs.add(objRef(anotherObj2));

                  var r = state.commitResult("foo", resultObj, refObj);

                  expectedObjs.add(objRef(r.orElseThrow()));

                  return r;
                }))
        .contains("foo");

    soft.assertThat(expectedObjs).hasSize(3).doesNotHaveDuplicates();

    // 4 attempts, 2 x 'AnotherTestObj'
    soft.assertThat(createdObjs).hasSize(4 * 2).doesNotHaveDuplicates();

    var unexpectedObjs = new HashSet<>(createdObjs);
    expectedObjs.forEach(unexpectedObjs::remove);
    soft.assertThat(unexpectedObjs).hasSize(6);

    soft.assertThat(persistence.fetchMany(Obj.class, withPartNum1(unexpectedObjs)))
        .hasSize(6)
        .containsOnlyNulls();
    soft.assertThat(persistence.fetchMany(Obj.class, withPartNum1(expectedObjs)))
        .hasSize(3)
        .doesNotContainNull();
    soft.assertThat(persistence.fetch(objRef(initialObj.withNumParts(1)), CommitTestObj.class))
        .isEqualTo(initialObj);
  }

  @Test
  public void failingCommitMustDeleteAllObjs(TestInfo testInfo) {
    var initialObj =
        persistence.write(
            CommitTestObj.builder()
                .id(persistence.generateId())
                .text("initial")
                .seq(1)
                .tail(new long[0])
                .build(),
            CommitTestObj.class);
    var referenceName = testInfo.getTestMethod().orElseThrow().getName();

    var createdObjs = new ArrayList<ObjRef>();
    var iteration = new AtomicInteger();

    persistence.write(initialObj, CommitTestObj.class);
    persistence.createReference(referenceName, Optional.of(objRef(initialObj)));

    soft.assertThatThrownBy(() ->
            persistence
                .createCommitter(referenceName, CommitTestObj.class, String.class)
                .commit((state, refObjSupplier) -> {
                  soft.assertThat(refObjSupplier.get())
                      .get()
                      .isEqualTo(initialObj)
                      .isNotSameAs(initialObj);

                  var attempt = iteration.incrementAndGet();

                  var anotherObj1 =
                      AnotherTestObj.builder()
                          .id(persistence.generateId())
                          .text("another 1, attempt " + attempt)
                          .build();
                  var anotherObj2 =
                      AnotherTestObj.builder()
                          .id(persistence.generateId())
                          .text("another 2, attempt " + attempt)
                          .build();

                  createdObjs.add(objRef(anotherObj1));
                  createdObjs.add(objRef(anotherObj2));

                  state.writeOrReplace("another 1 / " + attempt, anotherObj1);
                  state.writeOrReplace("another 2 / " + attempt, anotherObj2);

                  if (attempt < 4) {
                    // retry
                    return Optional.empty();
                  }

                  throw new CommitException("failed commit") {};
                }))
        .isInstanceOf(CommitException.class)
        .hasMessage("failed commit");

    // 4 attempts, 2 x 'AnotherTestObj'
    soft.assertThat(createdObjs).hasSize(4 * 2).doesNotHaveDuplicates();

    soft.assertThat(persistence.fetchMany(Obj.class, withPartNum1(createdObjs)))
        .hasSize(8)
        .containsOnlyNulls();
    soft.assertThat(persistence.fetch(objRef(initialObj.withNumParts(1)), CommitTestObj.class))
        .isEqualTo(initialObj.withNumParts(1));
  }

  @Test
  public void sameRefPointerMustNotWriteObjs(TestInfo testInfo) {
    var initialObj =
        persistence.write(
            CommitTestObj.builder()
                .id(persistence.generateId())
                .text("initial")
                .seq(1)
                .tail(new long[0])
                .build(),
            CommitTestObj.class);
    var referenceName = testInfo.getTestMethod().orElseThrow().getName();

    var createdObjs = new ArrayList<ObjRef>();
    var iteration = new AtomicInteger();

    persistence.write(initialObj, CommitTestObj.class);
    persistence.createReference(referenceName, Optional.of(objRef(initialObj)));

    soft.assertThatIllegalStateException()
        .isThrownBy(() ->
            persistence
                .createCommitter(referenceName, CommitTestObj.class, String.class)
                .commit((state, refObjSupplier) -> {
                  soft.assertThat(refObjSupplier.get())
                      .get()
                      .isEqualTo(initialObj)
                      .isNotSameAs(initialObj);

                  var attempt = iteration.incrementAndGet();

                  var anotherObj1 =
                      AnotherTestObj.builder()
                          .id(persistence.generateId())
                          .text("another 1, attempt " + attempt)
                          .build();
                  var anotherObj2 =
                      AnotherTestObj.builder()
                          .id(persistence.generateId())
                          .text("another 2, attempt " + attempt)
                          .build();

                  createdObjs.add(objRef(anotherObj1));
                  createdObjs.add(objRef(anotherObj2));

                  state.writeOrReplace("another 1 / " + attempt, anotherObj1);
                  state.writeOrReplace("another 2 / " + attempt, anotherObj2);

                  if (attempt < 4) {
                    // retry
                    return Optional.empty();
                  }

                  return Optional.of(initialObj);
                }))
        .withMessage(
            "CommitRetryable.attempt() returned the current reference's pointer, in this case it must not attempt to persist any objects");

    // 4 attempts, 2 x 'AnotherTestObj'
    soft.assertThat(createdObjs).hasSize(4 * 2).doesNotHaveDuplicates();

    soft.assertThat(persistence.fetchMany(Obj.class, withPartNum1(createdObjs)))
        .hasSize(8)
        .containsOnlyNulls();
    soft.assertThat(persistence.fetch(objRef(initialObj.withNumParts(1)), CommitTestObj.class))
        .isEqualTo(initialObj.withNumParts(1));
  }

  @Test
  public void sameRefPointerMustNotModify(TestInfo testInfo) {
    var initialObj =
        persistence.write(
            CommitTestObj.builder()
                .id(persistence.generateId())
                .text("initial")
                .seq(1)
                .tail(new long[0])
                .build(),
            CommitTestObj.class);
    var referenceName = testInfo.getTestMethod().orElseThrow().getName();

    var iteration = new AtomicInteger();

    persistence.write(initialObj, CommitTestObj.class);
    persistence.createReference(referenceName, Optional.of(objRef(initialObj)));

    soft.assertThatIllegalStateException()
        .isThrownBy(() ->
            persistence
                .createCommitter(referenceName, CommitTestObj.class, String.class)
                .commit((state, refObjSupplier) -> {
                  soft.assertThat(refObjSupplier.get())
                      .get()
                      .isEqualTo(initialObj)
                      .isNotSameAs(initialObj);

                  var attempt = iteration.incrementAndGet();

                  if (attempt < 4) {
                    // retry
                    return Optional.empty();
                  }

                  return Optional.of(
                      CommitTestObj.builder().from(initialObj).optional("some optional").build());
                }))
        .withMessage(
            "CommitRetryable.attempt() must not modify the returned object when using the same ID");
  }

  @Test
  public void sameRefPointer(TestInfo testInfo) {
    var initialObj =
        persistence.write(
            CommitTestObj.builder()
                .id(persistence.generateId())
                .text("initial")
                .seq(1)
                .tail(new long[0])
                .build(),
            CommitTestObj.class);
    var referenceName = testInfo.getTestMethod().orElseThrow().getName();

    var iteration = new AtomicInteger();

    persistence.write(initialObj, CommitTestObj.class);
    persistence.createReference(referenceName, Optional.of(objRef(initialObj)));

    soft.assertThatCode(() ->
            persistence
                .createCommitter(referenceName, CommitTestObj.class, CommitTestObj.class)
                .commit((state, refObjSupplier) -> {
                  soft.assertThat(refObjSupplier.get())
                      .get()
                      .isEqualTo(initialObj)
                      .isNotSameAs(initialObj);

                  var attempt = iteration.incrementAndGet();

                  if (attempt < 4) {
                    // retry
                    return Optional.empty();
                  }

                  return Optional.of(initialObj);
                }))
        .doesNotThrowAnyException();

    soft.assertThat(persistence.fetch(objRef(initialObj), CommitTestObj.class))
        .isEqualTo(initialObj);
  }

  static ObjRef[] withPartNum1(Collection<ObjRef> src) {
    return src.stream().map(o -> ObjRef.objRef(o.type(), o.id(), 1)).toArray(ObjRef[]::new);
  }
}
