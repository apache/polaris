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
package org.apache.polaris.persistence.nosql.dynamodb;

import static org.apache.polaris.persistence.nosql.dynamodb.DynamoDbBackend.MAX_BATCH_GET_STALLED_ROUNDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.polaris.persistence.nosql.api.Persistence;
import org.apache.polaris.persistence.nosql.api.backend.Backend;
import org.apache.polaris.persistence.nosql.api.obj.AnotherTestObj;
import org.apache.polaris.persistence.nosql.api.obj.CommitTestObj;
import org.apache.polaris.persistence.nosql.testextension.BackendSpec;
import org.apache.polaris.persistence.nosql.testextension.PersistenceTestExtension;
import org.apache.polaris.persistence.nosql.testextension.PolarisPersistence;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.exception.ApiCallTimeoutException;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.BatchGetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchGetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.DynamoDbException;
import software.amazon.awssdk.services.dynamodb.model.ProvisionedThroughputExceededException;

/** Commits against a real database, with a client that fails once. */
@ExtendWith(PersistenceTestExtension.class)
@BackendSpec(name = DynamoDbBackendTestFactory.NAME)
public class TestDynamoDbCommitRetry {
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
  void commitIsRetriedAfterTimeout(boolean read) throws Exception {
    var attempts = commit(failingOnce(read, ApiCallTimeoutException.create(1)), referenceName);

    assertThat(attempts).isEqualTo(2);
    assertThat(headSeq()).isEqualTo(2L);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void commitIsRetriedAfterThrottling(boolean read) throws Exception {
    var throttled =
        ProvisionedThroughputExceededException.builder()
            .awsErrorDetails(
                AwsErrorDetails.builder()
                    .errorCode("ProvisionedThroughputExceededException")
                    .build())
            .build();

    var attempts = commit(failingOnce(read, throttled), referenceName);

    assertThat(attempts).isEqualTo(2);
    assertThat(headSeq()).isEqualTo(2L);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void commitIsNotRetriedAfterPermanentFailure(boolean read) {
    var denied =
        DynamoDbException.builder()
            .awsErrorDetails(AwsErrorDetails.builder().errorCode("AccessDeniedException").build())
            .build();
    var attempts = new AtomicInteger();

    assertThatThrownBy(() -> commit(failingOnce(read, denied), referenceName, attempts))
        .isSameAs(denied);

    assertThat(attempts).hasValue(1);
    assertThat(headSeq()).isEqualTo(1L);
  }

  /** The first batch read gives up, because DynamoDB returns all keys as unprocessed. */
  @Test
  void commitIsRetriedAfterUnprocessedKeys() throws Exception {
    var client = ((DynamoDbBackend) backend).client;
    var throttling = mock(DynamoDbClient.class, delegatesTo(client));
    var calls = new AtomicInteger();
    doAnswer(
            invocation -> {
              BatchGetItemRequest request = invocation.getArgument(0);
              return calls.incrementAndGet() <= MAX_BATCH_GET_STALLED_ROUNDS
                  ? BatchGetItemResponse.builder().unprocessedKeys(request.requestItems()).build()
                  : client.batchGetItem(request);
            })
        .when(throttling)
        .batchGetItem(any(BatchGetItemRequest.class));
    var failing =
        spy(new DynamoDbBackend(new DynamoDbBackendConfig(false, throttling, Optional.empty())));
    doNothing().when(failing).sleepBeforeBatchGetRetry(anyInt());

    var attempts = commit(failing, referenceName);

    assertThat(attempts).isEqualTo(2);
    assertThat(headSeq()).isEqualTo(2L);
  }

  /** The first batch read, or the first batch write, fails. */
  private Backend failingOnce(boolean read, RuntimeException failure) {
    var client = ((DynamoDbBackend) backend).client;
    var failing = mock(DynamoDbClient.class, delegatesTo(client));
    var calls = new AtomicInteger();
    var stub =
        doAnswer(
                invocation -> {
                  if (calls.incrementAndGet() == 1) {
                    throw failure;
                  }
                  return invocation.getMethod().invoke(client, invocation.getArguments());
                })
            .when(failing);
    if (read) {
      stub.batchGetItem(any(BatchGetItemRequest.class));
    } else {
      stub.batchWriteItem(any(BatchWriteItemRequest.class));
    }
    return new DynamoDbBackend(new DynamoDbBackendConfig(false, failing, Optional.empty()));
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
