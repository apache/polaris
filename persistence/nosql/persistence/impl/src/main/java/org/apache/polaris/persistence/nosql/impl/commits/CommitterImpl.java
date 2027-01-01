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

import static com.google.common.base.Preconditions.checkState;
import static java.util.Objects.requireNonNull;
import static org.apache.polaris.persistence.nosql.api.obj.ObjRef.objRef;

import java.lang.reflect.Array;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Supplier;
import org.apache.polaris.persistence.nosql.api.Persistence;
import org.apache.polaris.persistence.nosql.api.commit.CommitException;
import org.apache.polaris.persistence.nosql.api.commit.CommitRetryable;
import org.apache.polaris.persistence.nosql.api.commit.CommitterState;
import org.apache.polaris.persistence.nosql.api.commit.FairRetriesType;
import org.apache.polaris.persistence.nosql.api.commit.RetryTimeoutException;
import org.apache.polaris.persistence.nosql.api.exceptions.UnknownOperationResultException;
import org.apache.polaris.persistence.nosql.api.obj.BaseCommitObj;
import org.apache.polaris.persistence.nosql.api.obj.Obj;
import org.apache.polaris.persistence.nosql.api.obj.ObjRef;
import org.apache.polaris.persistence.nosql.api.ref.Reference;
import org.apache.polaris.persistence.nosql.impl.commits.retry.RetryLoop;
import org.apache.polaris.persistence.nosql.impl.commits.retry.RetryStatsConsumer;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class CommitterImpl<REF_OBJ extends BaseCommitObj, RESULT>
    implements CommitterWithStats<REF_OBJ, RESULT> {
  private static final Logger LOGGER = LoggerFactory.getLogger(CommitterImpl.class);

  /**
   * For testing purposes, add a random sleep within the given bound in milliseconds before each
   * commit attempt's reference bump attempt. This value can be useful when debugging concurrency
   * issues.
   */
  private static final int RANDOM_SLEEP_BOUND =
      Integer.getInteger("x-polaris.persistence.committer.random.sleep-bound", 0);

  private final Persistence persistence;
  private final String refName;
  private final Class<REF_OBJ> referenceType;
  private final Class<RESULT> resultType;
  private boolean synchronizingLocally;

  private static final Object NO_RESULT_SENTINEL = new Object() {};

  @SuppressWarnings("unchecked")
  private RESULT noResultSentinel() {
    return (RESULT) NO_RESULT_SENTINEL;
  }

  CommitterImpl(
      Persistence persistence,
      String refName,
      Class<REF_OBJ> referenceType,
      Class<RESULT> resultType) {
    this.persistence = persistence;
    this.refName = refName;
    this.referenceType = referenceType;
    this.resultType = resultType;
  }

  @Override
  public CommitterWithStats<REF_OBJ, RESULT> synchronizingLocally() {
    this.synchronizingLocally = true;
    return this;
  }

  @Override
  public Optional<RESULT> commit(CommitRetryable<REF_OBJ, RESULT> commitRetryable)
      throws CommitException, RetryTimeoutException {
    return commit(commitRetryable, null);
  }

  @Override
  public Optional<RESULT> commit(
      CommitRetryable<REF_OBJ, RESULT> commitRetryable, RetryStatsConsumer retryStatsConsumer)
      throws CommitException, RetryTimeoutException {
    var committerState = new CommitterStateImpl<REF_OBJ, RESULT>(persistence);
    LOGGER.debug("commit start");

    var sync =
        synchronizingLocally
            ? ExclusiveCommitSynchronizer.forKey(persistence.realmId(), refName)
            : CommitSynchronizer.NON_SYNCHRONIZING;

    Exception failure = null;
    try {
      var retryConfig = persistence.params().retryConfig();
      // The local semaphore provides FIFO admission without retry-count priority or fairness
      // sleeps.
      // After a remote conflict, attempts back off and rejoin the local queue.
      var fairRetries = synchronizingLocally ? FairRetriesType.UNFAIR : retryConfig.fairRetries();
      var loop =
          RetryLoop.<RESULT>newRetryLoop(retryConfig, persistence.monotonicClock(), fairRetries);
      if (retryStatsConsumer != null) {
        loop.setRetryStatsConsumer(retryStatsConsumer);
      }
      var result =
          loop.retryLoop(nanosRemaining -> {
            var acquired = false;
            try {
              acquired = sync.before(nanosRemaining);
              if (!acquired) {
                return Optional.empty();
              }
              return commitAttempt(committerState, commitRetryable);
            } finally {
              if (acquired) {
                sync.after();
              }
            }
          });
      if (result == noResultSentinel()) {
        LOGGER.debug("commit() yielding no result");
        return Optional.ofNullable(committerState.result);
      }
      LOGGER.debug("commit() yielding result");
      return Optional.of(result);
    } catch (RetryTimeoutException | RuntimeException e) {
      failure = e;
      LOGGER.debug("commit() failed");
      committerState.deleteIds.addAll(committerState.allPersistedIds);
      throw e;
    } finally {
      var deleteIds = committerState.idsToDelete();
      if (!deleteIds.isEmpty()) {
        LOGGER.debug("commit() deleting {}", deleteIds);
        try {
          persistence.deleteMany(deleteIds.toArray(new ObjRef[0]));
        } catch (RuntimeException cleanupFailure) {
          if (failure != null) {
            failure.addSuppressed(cleanupFailure);
          } else {
            LOGGER.warn("commit() succeeded but cleanup of {} failed", deleteIds, cleanupFailure);
          }
        }
      }
    }
  }

  /**
   * An attempt whose reference update may have been applied.
   *
   * @param ref the head that the attempt persisted
   * @param seq {@link BaseCommitObj#seq()} of that head
   * @param objIds the objects that this head may refer to, and the head itself
   * @param result the result to return if the reference update was applied
   */
  record UnknownAttempt<RESULT>(ObjRef ref, long seq, Set<ObjRef> objIds, RESULT result) {
    /** Without the result, which can contain credentials. */
    @Override
    public String toString() {
      return ref + " with seq " + seq;
    }
  }

  /**
   * The state of one {@code commit()} call, shared by all its attempts.
   *
   * <p>Objects to write:
   *
   * <ul>
   *   <li>{@link #objs}: the current object of each key.
   *   <li>{@link #idsUsed}: the IDs of all objects passed to a {@code write*()} function. Each can
   *       be used only once, except for an object that was replaced before it was persisted.
   *   <li>{@link #forAttempt}: objects that no attempt has tried to persist yet.
   *   <li>{@link #previousAttemptWrites}: objects whose write had an unknown outcome. The next
   *       attempt writes them again, unless it replaces them.
   * </ul>
   *
   * <p>Objects to delete at the end, see {@link #idsToDelete()}. An object in one of the last three
   * is never deleted:
   *
   * <ul>
   *   <li>{@link #allPersistedIds}: objects that are, or may be, persisted, without the heads.
   *   <li>{@link #deleteIds}: replaced objects and the heads of unsuccessful attempts. When the
   *       commit ends without publishing its latest objects, also {@link #allPersistedIds}.
   *   <li>{@link #fetchedIds}: objects of other commits. They must not be written either.
   *   <li>{@link #publishedIds}: the head of the successful attempt and the objects that it may
   *       refer to.
   *   <li>{@link #unknownAttempts}: attempts whose reference update may have been, or may still be,
   *       applied, by commit ID, each with the objects that its head may refer to. While there is
   *       one, the commit must not report that nothing was committed.
   * </ul>
   */
  static final class CommitterStateImpl<REF_OBJ extends BaseCommitObj, RESULT>
      implements CommitterState<REF_OBJ, RESULT> {
    final Persistence persistence;
    private Persistence delegate;
    final Map<ObjRef, Obj> forAttempt = new LinkedHashMap<>();
    final Map<ObjRef, Obj> previousAttemptWrites = new LinkedHashMap<>();
    final Set<ObjRef> allPersistedIds = new HashSet<>();
    final Set<ObjRef> idsUsed = new HashSet<>();
    final Set<ObjRef> fetchedIds = new HashSet<>();
    final Set<ObjRef> publishedIds = new HashSet<>();
    final Set<ObjRef> deleteIds = new HashSet<>();
    final Map<Object, Obj> objs = new HashMap<>();
    final Map<Long, UnknownAttempt<RESULT>> unknownAttempts = new HashMap<>();

    boolean noCommit;
    RESULT result;

    CommitterStateImpl(Persistence persistence) {
      this.persistence = persistence;
    }

    /**
     * The objects to delete at the end of the commit, never those that were fetched, or that an
     * attempt published or may have published.
     */
    Set<ObjRef> idsToDelete() {
      // 'deleteIds' can have references from before the write, which lack the number of parts.
      // Prefer the equal references of the persisted objects, to delete all parts.
      var ids = new HashSet<>(allPersistedIds);
      ids.retainAll(deleteIds);
      ids.addAll(deleteIds);
      ids.removeAll(fetchedIds);
      ids.removeAll(publishedIds);
      unknownAttempts.values().forEach(attempt -> ids.removeAll(attempt.objIds()));
      return ids;
    }

    /**
     * The persisted objects that the given head may refer to, and the head itself. Not the objects
     * that were replaced, nor the heads of unsuccessful attempts.
     */
    Set<ObjRef> idsOfHead(ObjRef head) {
      var ids = new HashSet<>(allPersistedIds);
      ids.removeAll(deleteIds);
      ids.add(head);
      // An earlier attempt may have published the same head, before its objects were replaced.
      var sameHead = unknownAttempts.get(head.id());
      if (sameHead != null) {
        ids.addAll(sameHead.objIds());
      }
      return ids;
    }

    /**
     * To be called when an attempt was applied. All other attempts expected the same or an older
     * head, so they can no longer be applied.
     */
    void attemptApplied(Set<ObjRef> objIds) {
      publishedIds.addAll(objIds);
      unknownAttempts.values().forEach(attempt -> deleteIds.add(attempt.ref()));
      unknownAttempts.clear();
    }

    @Override
    public Optional<REF_OBJ> noCommit(@NonNull RESULT result) {
      noCommit = true;
      this.result = result;
      return Optional.empty();
    }

    @Override
    public Optional<REF_OBJ> noCommit() {
      noCommit = true;
      this.result = null;
      return Optional.empty();
    }

    @Override
    public Persistence persistence() {
      var delegate = this.delegate;
      if (delegate == null) {
        delegate =
            this.delegate =
                new DelegatingPersistence(persistence) {
                  @Nullable
                  @Override
                  public <T extends Obj> T fetch(@NonNull ObjRef id, @NonNull Class<T> clazz) {
                    T obj = getWrittenById(id, clazz);
                    if (obj == null) {
                      obj = persistence.fetch(id, clazz);
                      if (obj != null) {
                        fetched(id);
                      }
                    }
                    return obj;
                  }

                  @NonNull
                  @Override
                  public <T extends Obj> T[] fetchMany(
                      @NonNull Class<T> clazz, @NonNull ObjRef... ids) {
                    @SuppressWarnings("unchecked")
                    var r = (T[]) Array.newInstance(clazz, ids.length);
                    var persistenceIds = Arrays.copyOf(ids, ids.length);

                    var left = 0;
                    for (int i = 0; i < persistenceIds.length; i++) {
                      var id = persistenceIds[i];
                      if (id != null) {
                        var obj = getWrittenById(id, clazz);
                        if (obj != null) {
                          r[i] = obj;
                          persistenceIds[i] = null;
                        } else {
                          left++;
                        }
                      }
                    }

                    if (left > 0) {
                      var fromPersistence = persistence.fetchMany(clazz, persistenceIds);
                      for (int i = 0; i < fromPersistence.length; i++) {
                        var obj = fromPersistence[i];
                        if (obj != null) {
                          r[i] = obj;
                          fetched(ids[i]);
                        }
                      }
                    }

                    return r;
                  }

                  private void fetched(ObjRef id) {
                    // An object persisted by an earlier attempt still belongs to this commit.
                    if (!idsUsed.contains(id)) {
                      fetchedIds.add(id);
                    }
                  }
                };
      }
      return delegate;
    }

    @Override
    public <B extends BaseCommitObj.Builder<REF_OBJ, B>> Optional<REF_OBJ> commitResult(
        @NonNull RESULT result, @NonNull B refObjBuilder, @NonNull Optional<REF_OBJ> refObj) {
      long[] tail;
      if (refObj.isPresent()) {
        var r = refObj.get();
        refObjBuilder.seq(r.seq() + 1);
        var t = r.tail();
        var max = persistence.params().referencePreviousHeadCount();
        if (t.length < max) {
          tail = new long[t.length + 1];
          System.arraycopy(t, 0, tail, 1, t.length);
        } else {
          tail = new long[max];
          System.arraycopy(t, 0, tail, 1, max - 1);
        }
        tail[0] = r.id();
      } else {
        tail = new long[0];
        refObjBuilder.seq(1L);
      }
      this.result = requireNonNull(result);
      var id = persistence.generateId();
      return Optional.of(refObjBuilder.id(id).tail(tail).build());
    }

    @Override
    public Obj getWrittenByKey(@NonNull Object key) {
      return objs.get(key);
    }

    @Override
    public <C extends Obj> C getWrittenById(ObjRef id, Class<C> clazz) {
      @SuppressWarnings("unchecked")
      var r = (C) forAttempt.getOrDefault(id, previousAttemptWrites.get(id));
      return r;
    }

    @Override
    public <O extends Obj> O writeIfNew(
        @NonNull Object key, @NonNull O obj, @NonNull Class<O> type) {
      var objId = objRef(obj);
      checkState(
          !fetchedIds.contains(objId),
          "Object ID '%s' is forbidden, because it is used by a fetched object",
          objId);
      return type.cast(
          objs.computeIfAbsent(
              key,
              k -> {
                // Check state _before_ mutating it
                checkState(
                    !idsUsed.contains(objId),
                    "Object ID '%s' to be persisted has already been used. "
                        + "This is a bug in the calling code.",
                    objId);
                idsUsed.add(objId);
                forAttempt.put(objId, obj);
                return obj;
              }));
    }

    @Override
    public void writeIntent(@NonNull Object key, @NonNull Obj obj) {
      var objId = objRef(obj);
      checkState(
          !fetchedIds.contains(objId),
          "Object ID '%s' is forbidden, because it is used by a fetched object",
          objId);

      // Check state _before_ mutating it
      checkState(
          !idsUsed.contains(objId),
          "Object ID '%s' to be persisted has already been used. "
              + "This is a bug in the calling code.",
          objId);
      checkState(
          objs.putIfAbsent(key, obj) == null, "The object-key '%s' has already been used", key);
      idsUsed.add(objId);
      forAttempt.put(objId, obj);
    }

    @Override
    public <O extends Obj> O writeOrReplace(
        @NonNull Object key, @NonNull O obj, @NonNull Class<O> type) {
      var objId = objRef(obj);
      LOGGER.debug("writeOrReplace '{}' {}", key, objId);
      checkState(
          !fetchedIds.contains(objId),
          "Object ID '%s' is forbidden, because it is used by a fetched object",
          objId);

      return type.cast(
          objs.compute(
              key,
              (k, ex) -> {
                if (ex != null) {
                  var exId = objRef(ex);
                  // Fail if the ID of the new object is not equal to the ID of the existing object
                  // AND if the ID of the existing object is already scheduled for deletion.
                  var sameId = exId.equals(objId);

                  if (sameId) {
                    checkState(idsUsed.contains(exId));

                    if (forAttempt.get(objId) == ex) {
                      LOGGER.debug("writeOrReplace - same, not yet persisted ID");
                      forAttempt.put(objId, obj);
                      return obj;
                    }

                    throw new IllegalStateException(
                        "Object with the same ID has already been persisted, cannot replace it, key = '"
                            + k
                            + "', objId = "
                            + objId);
                  } else {
                    checkState(
                        !idsUsed.contains(objId),
                        "Object ID '%s' to be persisted has already been used. "
                            + "This is a bug in the calling code.",
                        objId);
                    for (var existing : forAttempt.entrySet()) {
                      var exObj = existing.getValue();
                      if (exObj == ex) {
                        LOGGER.debug("writeOrReplace - same, not yet persisted object");
                        // If there's an object _pending_ to be persisted from the _current_
                        // attempt, remove it
                        checkState(exId.equals(objRef(ex)));
                        checkState(exId.equals(objRef(exObj)));
                        forAttempt.remove(existing.getKey());
                        idsUsed.remove(exId);
                        break;
                      }
                    }
                    LOGGER.debug("writeOrReplace - replacing");
                    // Neither write it again nor let it be read after an unknown write.
                    previousAttemptWrites.remove(exId);
                    deleteIds.add(exId);
                    idsUsed.add(exId);
                    forAttempt.put(objId, obj);
                    idsUsed.add(objId);
                    return obj;
                  }
                }

                // New 'key'
                LOGGER.debug("writeOrReplace - new key");
                checkState(
                    !idsUsed.contains(objId),
                    "Object ID '%s' to be persisted has already been used. "
                        + "This is a bug in the calling code.",
                    objId);
                idsUsed.add(objId);
                forAttempt.put(objId, obj);
                return obj;
              }));
    }
  }

  private void randomDelay() {
    if (RANDOM_SLEEP_BOUND == 0) {
      return;
    }

    var i = ThreadLocalRandom.current().nextInt(RANDOM_SLEEP_BOUND);
    if (i > 0) {
      try {
        Thread.sleep(i);
      } catch (InterruptedException e) {
        throw new RuntimeException(e);
      }
    }
  }

  Optional<RESULT> commitAttempt(
      CommitterState<REF_OBJ, RESULT> stateApi, CommitRetryable<REF_OBJ, RESULT> commitRetryable)
      throws CommitException {
    LOGGER.debug("commitAttempt");

    var state = (CommitterStateImpl<REF_OBJ, RESULT>) stateApi;
    // An earlier attempt may have set these.
    state.noCommit = false;
    state.result = null;

    var referenceHolder = new Reference[1];
    var refObjHolder = new Optional[1];

    var refObjSupplier =
        (Supplier<Optional<REF_OBJ>>)
            () -> {
              var reference = persistence.fetchReferenceForUpdate(refName);
              var refObj = reference.pointer().map(id -> persistence.fetch(id, referenceType));
              refObjHolder[0] = refObj;
              referenceHolder[0] = reference;
              LOGGER.debug(
                  "Referenced object {} for commit attempt for reference '{}'", refObj, refName);
              return refObj;
            };

    var retryableRefObjSupplier = refObjSupplier;
    if (!state.unknownAttempts.isEmpty()) {
      // Without this check, the retryable would mistake the change of the earlier attempt for a
      // concurrent change, or apply it again. It must see the same head as the check, because the
      // earlier reference update can still be applied in between.
      var head = refObjSupplier.get();
      if (head.isPresent()) {
        var applied = findAppliedAttempt(state.unknownAttempts, head.get());
        if (applied != null) {
          LOGGER.debug("Earlier commit attempt to {} was applied", applied);
          // Nothing refers to the objects that only other attempts persisted.
          state.deleteIds.addAll(state.allPersistedIds);
          state.attemptApplied(applied.objIds());
          return Optional.of(applied.result());
        }
        // The parent of these attempts is no longer the head, so their reference updates cannot be
        // applied anymore. This relies on a reference never going back to an older commit. The
        // committer is the only production code that updates reference pointers, and it refuses a
        // new head without a higher 'seq'. Only a direct call of
        // Persistence.updateReferencePointer(), as in tests, could go back.
        var headSeq = head.get().seq();
        state
            .unknownAttempts
            .values()
            .removeIf(attempt -> {
              var obsolete = attempt.seq() <= headSeq;
              if (obsolete) {
                state.deleteIds.add(attempt.ref());
              }
              return obsolete;
            });
      }
      if (!state.unknownAttempts.isEmpty()) {
        retryableRefObjSupplier = () -> head;
      }
    }

    // Objects of an earlier attempt that failed before it persisted them
    var pendingIds = Set.copyOf(state.forAttempt.keySet());
    // As long as the reference update of an earlier attempt can still be applied, neither "no
    // change" nor a failure is final. The caller would take it as "not committed". Retry, until
    // that update was applied, another commit has taken its place, or the retries run out.
    var mayStillBeApplied = !state.unknownAttempts.isEmpty();
    Optional<REF_OBJ> attemptResult;
    try {
      attemptResult = commitRetryable.attempt(state, retryableRefObjSupplier);
    } catch (RuntimeException e) {
      throw mayStillBeApplied ? earlierAttemptMayStillBeApplied(state, e) : e;
    }
    if (state.noCommit) {
      if (mayStillBeApplied) {
        throw earlierAttemptMayStillBeApplied(state, null);
      }
      LOGGER.debug("Commit-retryable instructs to not commit");
      state.deleteIds.addAll(state.allPersistedIds);
      return Optional.of(noResultSentinel());
    }
    if (attemptResult.isEmpty()) {
      LOGGER.debug("Commit-retryable yields no result");
      return Optional.empty();
    }

    @SuppressWarnings("unchecked")
    var refObj = (Optional<REF_OBJ>) refObjHolder[0];
    var reference = referenceHolder[0];
    checkState(reference != null, "CommitRetryable must call the provided refObj supplier");

    var refObjId = refObj.map(ObjRef::objRef);
    refObjId.ifPresent(state.fetchedIds::add);

    var resultObj = attemptResult.get();
    checkState(
        referenceType.isInstance(resultObj),
        "Result object is not an instance of %s",
        referenceType);
    var resultObjRef = objRef(resultObj);
    if (refObjId.isPresent() && refObjId.orElseThrow().equals(resultObjRef)) {
      checkState(
          pendingIds.containsAll(state.forAttempt.keySet()),
          "CommitRetryable.attempt() returned the current reference's pointer, in this case it must not attempt to persist any objects");
      checkState(
          resultObj.equals(refObj.orElseThrow()),
          "CommitRetryable.attempt() must not modify the returned object when using the same ID");

      var commitResult = resultOf(state, resultObj);
      if (mayStillBeApplied) {
        throw earlierAttemptMayStillBeApplied(state, null);
      }

      LOGGER.debug("Commit yields no change, not committing");

      state.deleteIds.addAll(state.allPersistedIds);
      return Optional.of(commitResult);
    }

    // Without this, the history does not tell whether an attempt was applied.
    refObj.ifPresent(current ->
        checkState(
            resultObj.seq() > current.seq(),
            "CommitRetryable.attempt() must return an object with a higher sequence number than the current one, but %s is not higher than %s",
            resultObj.seq(),
            current.seq()));

    // Fail before persisting anything, a missing result is a bug in the calling code.
    checkHasResult(state);

    state.previousAttemptWrites.putAll(state.forAttempt);
    state.previousAttemptWrites.remove(resultObjRef);
    var pending = state.previousAttemptWrites.values();
    var objs = pending.toArray(new Obj[pending.size() + 1]);
    objs[objs.length - 1] = resultObj;
    state.forAttempt.clear();
    Obj[] persisted;
    try {
      persisted = persistence.writeMany(Obj.class, objs);
    } catch (RuntimeException e) {
      // Some of the objects may have been persisted.
      state.allPersistedIds.addAll(state.previousAttemptWrites.keySet());
      state.deleteIds.add(resultObjRef);
      throw e;
    }
    // An ambiguous write failure must retain the batch for the next commit attempt.
    state.previousAttemptWrites.clear();
    // exclude the resultObj's ID here, handled below
    for (int i = 0; i < persisted.length - 1; i++) {
      var persistedId = objRef(persisted[i]);
      // An equal reference from an ambiguous write lacks the number of parts.
      state.allPersistedIds.remove(persistedId);
      state.allPersistedIds.add(persistedId);
    }
    @SuppressWarnings("unchecked")
    var persistedResultObj = (REF_OBJ) persisted[persisted.length - 1];

    var persistedResultObjRef = objRef(persistedResultObj);
    var commitResult = resultOf(state, persistedResultObj);

    // For testing purposes only
    randomDelay();

    Optional<Reference> newReference;
    try {
      newReference = persistence.updateReferencePointer(reference, persistedResultObjRef);
    } catch (RuntimeException e) {
      // The reference update may have been applied, or may still be applied, whatever the exception
      // is: backends do not report every ambiguous failure as an UnknownOperationResultException.
      state.unknownAttempts.put(
          persistedResultObj.id(),
          new UnknownAttempt<>(
              persistedResultObjRef,
              persistedResultObj.seq(),
              state.idsOfHead(persistedResultObjRef),
              commitResult));
      throw e;
    }
    if (newReference.isEmpty()) {
      state.deleteIds.add(persistedResultObjRef);
      LOGGER.debug(
          "Unsuccessful commit attempt (will retry, if possible) from {} to {}",
          reference,
          persistedResultObjRef);
    } else {
      state.attemptApplied(state.idsOfHead(persistedResultObjRef));
    }
    return newReference.map(newRef -> {
      LOGGER.debug("Successfully committed change from {} to {}", reference, newRef);
      return commitResult;
    });
  }

  private UnknownOperationResultException earlierAttemptMayStillBeApplied(
      CommitterStateImpl<REF_OBJ, RESULT> state, @Nullable RuntimeException cause) {
    return new UnknownOperationResultException(
        "The retry of a commit to reference '%s' did not commit, but earlier attempts can still be applied: %s"
            .formatted(refName, state.unknownAttempts.values()),
        cause);
  }

  private void checkHasResult(CommitterStateImpl<REF_OBJ, RESULT> state) {
    checkState(
        state.result != null || resultType.isAssignableFrom(referenceType),
        "CommitRetryable.attempt() did not set a non-null result via CommitterState.commitResult and the result type %s cannot be casted to the reference obj type %s",
        resultType.getName(),
        referenceType.getName());
  }

  private RESULT resultOf(CommitterStateImpl<REF_OBJ, RESULT> state, REF_OBJ resultObj) {
    checkHasResult(state);
    return state.result != null ? state.result : resultType.cast(resultObj);
  }

  /**
   * Finds the attempt whose commit is {@code head} or one of its ancestors, in a single walk that
   * stops at the oldest attempt.
   */
  private @Nullable UnknownAttempt<RESULT> findAppliedAttempt(
      Map<Long, UnknownAttempt<RESULT>> attempts, REF_OBJ head) {
    var minSeq = attempts.values().stream().mapToLong(UnknownAttempt::seq).min().orElseThrow();
    var applied = attempts.get(head.id());
    var current = head;
    // The ancestors of a commit have lower sequence numbers than the commit.
    while (applied == null && current.seq() > minSeq) {
      var tail = current.tail();
      for (var ancestorId : tail) {
        applied = attempts.get(ancestorId);
        if (applied != null) {
          return applied;
        }
      }
      checkState(
          tail.length > 0,
          "Commit %s of reference '%s' has seq %s, but has no parents",
          current.id(),
          refName,
          current.seq());
      if (current.seq() - tail.length <= minSeq) {
        return null;
      }

      // The tail has no number of parts, but fetching does not need it.
      var oldest = objRef(current.type(), tail[tail.length - 1]);
      var next = persistence.fetch(oldest, referenceType);
      checkState(
          next != null,
          "Commit %s of reference '%s' does not exist, required to verify whether earlier commit attempts with an unknown result were applied: %s",
          oldest,
          refName,
          attempts.values());
      checkState(
          next.seq() < current.seq(),
          "Commit %s of reference '%s' has seq %s, which is not lower than seq %s of its descendant %s",
          oldest,
          refName,
          next.seq(),
          current.seq(),
          current.id());
      current = next;
    }
    return applied;
  }
}
