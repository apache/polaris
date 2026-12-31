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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

import com.mongodb.MongoCommandException;
import com.mongodb.MongoCredential;
import com.mongodb.MongoSecurityException;
import com.mongodb.MongoSocketReadException;
import com.mongodb.MongoSocketReadTimeoutException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.ServerAddress;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoCursor;
import com.mongodb.client.result.UpdateResult;
import java.net.SocketTimeoutException;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;
import org.apache.polaris.persistence.nosql.api.backend.PersistId;
import org.apache.polaris.persistence.nosql.api.exceptions.UnknownOperationResultException;
import org.apache.polaris.persistence.nosql.api.ref.Reference;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.bson.BsonDocument;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

class MongoDbBackendReadTest {
  private static final Reference REFERENCE =
      Reference.builder()
          .name("ref")
          .createdAtMicros(1L)
          .previousPointers(new long[0])
          .pointer(Optional.empty())
          .build();

  /** The driver sends the query when its result is read, not when it is created. */
  @ParameterizedTest
  @MethodSource("transientReadExceptions")
  void readsMapTransientFailures(RuntimeException exception) {
    assertThat(readsWithFailure(exception))
        .allSatisfy(read ->
            assertThatThrownBy(read)
                .isInstanceOf(UnknownOperationResultException.class)
                .hasCause(exception));
  }

  private static Stream<RuntimeException> transientReadExceptions() {
    var serverAddress = new ServerAddress();
    return Stream.of(
        new MongoTimeoutException("no server available"),
        new MongoSocketReadException("connection reset", serverAddress),
        new MongoSocketReadTimeoutException(
            "read timed out", serverAddress, new SocketTimeoutException()));
  }

  @ParameterizedTest
  @MethodSource("permanentReadExceptions")
  void readsKeepPermanentFailures(RuntimeException exception) {
    assertThat(readsWithFailure(exception))
        .allSatisfy(read -> assertThatThrownBy(read).isSameAs(exception));
  }

  private static Stream<RuntimeException> permanentReadExceptions() {
    return Stream.of(
        new MongoSecurityException(
            MongoCredential.createCredential("user", "admin", "secret".toCharArray()),
            "authentication failed"),
        new MongoCommandException(
            BsonDocument.parse("{ok: 0, code: 13, codeName: 'Unauthorized'}"),
            new ServerAddress()));
  }

  /** The failed read does not make the outcome of the update unknown: it was not applied. */
  @ParameterizedTest
  @MethodSource("transientReadExceptions")
  void updateReferenceIsRejectedIfFollowingReadFailsForTransientReason(RuntimeException exception) {
    var backend = backendWithRejectedUpdate(exception);

    assertThat(backend.updateReference("realm", REFERENCE, Optional.empty())).isFalse();
  }

  @ParameterizedTest
  @MethodSource("permanentReadExceptions")
  void updateReferenceKeepsPermanentFailureOfReadAfterRejectedUpdate(RuntimeException exception) {
    var backend = backendWithRejectedUpdate(exception);

    assertThatThrownBy(() -> backend.updateReference("realm", REFERENCE, Optional.empty()))
        .isSameAs(exception);
  }

  /** Corrupt data must not cause a retry. */
  @Test
  void fetchKeepsDecodingFailure() {
    MongoCursor<Document> cursor = mock();
    when(cursor.hasNext()).thenReturn(true, false);
    when(cursor.next()).thenReturn(new Document());
    FindIterable<Document> find = mock();
    when(find.iterator()).thenReturn(cursor);
    var backend = backendWithFind(find);

    assertThatThrownBy(() -> backend.fetch("realm", Set.of(PersistId.persistId(1L, 0))))
        .isExactlyInstanceOf(NullPointerException.class);
  }

  private static MongoDbBackend backendWithRejectedUpdate(RuntimeException readFailure) {
    var backend = backendWithFailingReads(readFailure);
    when(backend.refs().updateOne(any(Bson.class), anyList()))
        .thenReturn(UpdateResult.acknowledged(0, 0L, null));
    return backend;
  }

  private static Stream<ThrowingCallable> readsWithFailure(RuntimeException exception) {
    var backend = backendWithFailingReads(exception);
    return Stream.of(
        () -> backend.fetchReference("realm", "ref"),
        () -> backend.fetch("realm", Set.of(PersistId.persistId(1L, 0))));
  }

  private static MongoDbBackend backendWithFailingReads(RuntimeException exception) {
    FindIterable<Document> find = mock();
    when(find.first()).thenThrow(exception);
    when(find.iterator()).thenThrow(exception);
    return backendWithFind(find);
  }

  private static MongoDbBackend backendWithFind(FindIterable<Document> find) {
    MongoCollection<Document> collection = mock();
    when(collection.find(any(Bson.class))).thenReturn(find);

    var backend =
        spy(
            new MongoDbBackend(
                new MongoDbBackendConfig("test", mock(MongoClient.class), false, false)));
    doReturn(collection).when(backend).refs();
    doReturn(collection).when(backend).objs();
    return backend;
  }
}
