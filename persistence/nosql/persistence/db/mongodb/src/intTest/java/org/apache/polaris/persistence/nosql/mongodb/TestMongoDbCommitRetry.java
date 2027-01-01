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
package org.apache.polaris.persistence.nosql.mongodb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import com.mongodb.MongoCommandException;
import com.mongodb.MongoSocketReadTimeoutException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.ServerAddress;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;
import java.net.SocketTimeoutException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.polaris.persistence.nosql.api.Persistence;
import org.apache.polaris.persistence.nosql.api.backend.Backend;
import org.apache.polaris.persistence.nosql.api.exceptions.ReferenceNotFoundException;
import org.apache.polaris.persistence.nosql.api.obj.AnotherTestObj;
import org.apache.polaris.persistence.nosql.api.obj.CommitTestObj;
import org.apache.polaris.persistence.nosql.testextension.BackendSpec;
import org.apache.polaris.persistence.nosql.testextension.PersistenceTestExtension;
import org.apache.polaris.persistence.nosql.testextension.PolarisPersistence;
import org.bson.BsonDocument;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Commits against a real database, with a client that fails once. */
@ExtendWith(PersistenceTestExtension.class)
@BackendSpec(name = MongoDbBackendFactory.NAME)
public class TestMongoDbCommitRetry {
  @PolarisPersistence(fastRetries = true)
  Persistence persistence;

  @PolarisPersistence Backend backend;

  private String referenceName;

  @BeforeEach
  void createReference() throws Exception {
    referenceName = "commit-retry-" + persistence.generateId();
    persistence.createReference(referenceName, Optional.empty());
    commit(backend, referenceName);
  }

  private long headSeq() {
    return persistence.fetchReferenceHead(referenceName, CommitTestObj.class).orElseThrow().seq();
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void commitIsRetriedAfterReadTimeout(boolean referenceRead) throws Exception {
    var timeout =
        new MongoSocketReadTimeoutException(
            "read timed out", new ServerAddress(), new SocketTimeoutException());

    var attempts = commit(failingOnce(referenceRead, timeout), referenceName);

    assertThat(attempts).isEqualTo(2);
    assertThat(headSeq()).isEqualTo(2L);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void commitIsNotRetriedAfterPermanentReadFailure(boolean referenceRead) {
    var unauthorized =
        new MongoCommandException(
            BsonDocument.parse("{ok: 0, code: 13, codeName: 'Unauthorized'}"), new ServerAddress());
    var attempts = new AtomicInteger();

    assertThatThrownBy(
            () -> commit(failingOnce(referenceRead, unauthorized), referenceName, attempts))
        .isSameAs(unauthorized);

    assertThat(attempts).hasValue(1);
    assertThat(headSeq()).isEqualTo(1L);
  }

  @Test
  void commitIsRetriedAfterLostRaceAndReadTimeout() throws Exception {
    var attempts =
        commit(timeoutAfterRejectedUpdate(() -> commit(backend, referenceName)), referenceName);

    assertThat(attempts).isEqualTo(2);
    // The concurrent commit is the second one.
    assertThat(headSeq()).isEqualTo(3L);
  }

  @Test
  void commitNoticesDroppedReferenceAfterReadTimeout() {
    var attempts = new AtomicInteger();
    var failing =
        timeoutAfterRejectedUpdate(
            () -> backend.batchDeleteRefs(Map.of(persistence.realmId(), Set.of(referenceName))));

    assertThatThrownBy(() -> commit(failing, referenceName, attempts))
        .isInstanceOf(ReferenceNotFoundException.class);

    assertThat(attempts).hasValue(2);
  }

  /**
   * Runs the given change right before the first reference update, which is then rejected, and lets
   * the read that follows the rejected update time out.
   */
  private Backend timeoutAfterRejectedUpdate(Executable concurrentChange) {
    var refs = ((MongoDbBackend) backend).refs();
    MongoCollection<Document> failingRefs = mock(delegatesTo(refs));
    var updates = new AtomicInteger();
    var failNextFind = new AtomicBoolean();
    doAnswer(
            invocation -> {
              var first = updates.incrementAndGet() == 1;
              if (first) {
                concurrentChange.execute();
              }
              Bson filter = invocation.getArgument(0);
              List<Bson> update = invocation.getArgument(1);
              var result = refs.updateOne(filter, update);
              if (first) {
                assertThat(result.getMatchedCount()).isZero();
                failNextFind.set(true);
              }
              return result;
            })
        .when(failingRefs)
        .updateOne(any(Bson.class), anyList());
    var timedOut = failingFind(new MongoTimeoutException("no server available"));
    doAnswer(invocation ->
            failNextFind.getAndSet(false) ? timedOut : refs.find(invocation.<Bson>getArgument(0)))
        .when(failingRefs)
        .find(any(Bson.class));

    var failing = spy((MongoDbBackend) backend);
    doReturn(failingRefs).when(failing).refs();
    return failing;
  }

  private static FindIterable<Document> failingFind(RuntimeException failure) {
    FindIterable<Document> find = mock();
    when(find.first()).thenThrow(failure);
    when(find.iterator()).thenThrow(failure);
    return find;
  }

  /** The first query for a reference, or for objects, fails when its result is read. */
  private Backend failingOnce(boolean referenceRead, RuntimeException failure) {
    var find = failingFind(failure);
    MongoCollection<Document> collection = mock();
    when(collection.find(any(Bson.class))).thenReturn(find);

    var failing = spy((MongoDbBackend) backend);
    var calls = new AtomicInteger();
    var stub =
        doAnswer(invocation ->
                calls.incrementAndGet() == 1 ? collection : invocation.callRealMethod())
            .when(failing);
    if (referenceRead) {
      stub.refs();
    } else {
      stub.objs();
    }
    return failing;
  }

  /** Runs a commit that writes a child object, and returns the number of attempts. */
  private int commit(Backend backend, String referenceName) throws Exception {
    var attempts = new AtomicInteger();
    commit(backend, referenceName, attempts);
    return attempts.get();
  }

  private void commit(Backend backend, String referenceName, AtomicInteger attempts)
      throws Exception {
    var committing =
        backend.newPersistence(
            b -> b,
            persistence.params(),
            persistence.realmId(),
            persistence.monotonicClock(),
            persistence.idGenerator());
    var result =
        committing
            .createCommitter(referenceName, CommitTestObj.class, String.class)
            .commit((state, refObjSupplier) -> {
              attempts.incrementAndGet();
              var refObj = refObjSupplier.get();
              state.writeOrReplace(
                  "child",
                  AnotherTestObj.builder().id(persistence.generateId()).text("child").build());
              return state.commitResult("committed", CommitTestObj.builder(), refObj);
            });
    assertThat(result).contains("committed");
  }
}
