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

import static java.util.Collections.singletonMap;
import static org.apache.polaris.persistence.nosql.dynamodb.DynamoDbConstants.KEY_NAME;
import static org.apache.polaris.persistence.nosql.impl.Identifiers.COL_OBJ_CREATED_AT;
import static org.apache.polaris.persistence.nosql.impl.Identifiers.COL_OBJ_REAL_PART_NUM;
import static org.apache.polaris.persistence.nosql.impl.Identifiers.COL_OBJ_TYPE;
import static org.apache.polaris.persistence.nosql.impl.Identifiers.COL_OBJ_VALUE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.polaris.persistence.nosql.api.backend.FetchedObj;
import org.apache.polaris.persistence.nosql.api.backend.PersistId;
import org.apache.polaris.persistence.nosql.api.backend.WriteObj;
import org.apache.polaris.persistence.nosql.api.exceptions.ReferenceNotFoundException;
import org.apache.polaris.persistence.nosql.api.exceptions.UnknownOperationResultException;
import org.apache.polaris.persistence.nosql.api.ref.Reference;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.core.exception.ApiCallAttemptTimeoutException;
import software.amazon.awssdk.core.exception.ApiCallTimeoutException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.BatchGetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchGetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.BatchWriteItemResponse;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.DynamoDbException;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.KeysAndAttributes;
import software.amazon.awssdk.services.dynamodb.model.ProvisionedThroughputExceededException;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.PutRequest;
import software.amazon.awssdk.services.dynamodb.model.ResourceNotFoundException;
import software.amazon.awssdk.services.dynamodb.model.ReturnValuesOnConditionCheckFailure;
import software.amazon.awssdk.services.dynamodb.model.WriteRequest;

class DynamoDbBackendTest {

  @Test
  void conditionalCheckFailureAfterRetryHasUnknownOutcome() {
    var exception = ConditionalCheckFailedException.builder().numAttempts(2).build();

    var thrown =
        catchThrowable(() -> DynamoDbBackend.throwIfAmbiguousConditionalCheckFailure(exception));

    assertThat(thrown).isInstanceOf(UnknownOperationResultException.class);
    assertThat(thrown.getCause()).isSameAs(exception);
  }

  @Test
  void singleAttemptConditionalCheckFailureHasKnownOutcome() {
    var exception = ConditionalCheckFailedException.builder().numAttempts(1).build();

    assertThatCode(() -> DynamoDbBackend.throwIfAmbiguousConditionalCheckFailure(exception))
        .doesNotThrowAnyException();
  }

  @Test
  void batchWriteItemWithRetryResendsUnprocessedItems() {
    var client = mock(DynamoDbClient.class);
    var backend =
        spy(new DynamoDbBackend(new DynamoDbBackendConfig(false, client, Optional.empty())));
    doNothing().when(backend).sleepBeforeBatchWriteRetry(anyInt());

    var requestItems = singletonMap("objs", List.of(sampleWriteRequest("k1")));
    var unprocessed = singletonMap("objs", List.of(sampleWriteRequest("k1")));

    when(client.batchWriteItem(any(BatchWriteItemRequest.class)))
        .thenReturn(BatchWriteItemResponse.builder().unprocessedItems(unprocessed).build())
        .thenReturn(BatchWriteItemResponse.builder().unprocessedItems(Map.of()).build());

    backend.batchWriteItemWithRetry(requestItems);

    verify(client, times(2)).batchWriteItem(any(BatchWriteItemRequest.class));
    verify(backend).sleepBeforeBatchWriteRetry(0);
  }

  @Test
  void batchWriteItemWithRetryThrowsAfterMaxAttempts() {
    var client = mock(DynamoDbClient.class);
    var backend =
        spy(new DynamoDbBackend(new DynamoDbBackendConfig(false, client, Optional.empty())));
    doNothing().when(backend).sleepBeforeBatchWriteRetry(anyInt());

    var requestItems = singletonMap("objs", List.of(sampleWriteRequest("k1")));
    var unprocessed = singletonMap("objs", List.of(sampleWriteRequest("k1")));
    when(client.batchWriteItem(any(BatchWriteItemRequest.class)))
        .thenReturn(BatchWriteItemResponse.builder().unprocessedItems(unprocessed).build());

    assertThatThrownBy(() -> backend.batchWriteItemWithRetry(requestItems))
        .isInstanceOf(UnknownOperationResultException.class)
        .hasMessageContaining("unprocessed items");

    verify(client, times(DynamoDbBackend.MAX_BATCH_WRITE_ATTEMPTS))
        .batchWriteItem(any(BatchWriteItemRequest.class));
    verify(backend, times(DynamoDbBackend.MAX_BATCH_WRITE_ATTEMPTS - 1))
        .sleepBeforeBatchWriteRetry(anyInt());
  }

  @Test
  void fetchReferenceUsesConsistentRead() {
    var client = mock(DynamoDbClient.class);
    var backend = new DynamoDbBackend(new DynamoDbBackendConfig(false, client, Optional.empty()));
    when(client.getItem(anyGetItemRequestConsumer())).thenCallRealMethod();
    when(client.getItem(any(GetItemRequest.class))).thenReturn(GetItemResponse.builder().build());

    assertThatThrownBy(() -> backend.fetchReference("realm", "ref"))
        .isInstanceOf(ReferenceNotFoundException.class);

    var request = ArgumentCaptor.forClass(GetItemRequest.class);
    verify(client).getItem(request.capture());
    assertThat(request.getValue().consistentRead()).isTrue();
  }

  @Test
  void fetchUsesConsistentRead() {
    var client = mock(DynamoDbClient.class);
    var backend = new DynamoDbBackend(new DynamoDbBackendConfig(false, client, Optional.empty()));
    var id = PersistId.persistId(1L, 0);
    when(client.batchGetItem(any(BatchGetItemRequest.class)))
        .thenReturn(
            BatchGetItemResponse.builder()
                .responses(singletonMap(backend.tableObjs, List.of(sampleObjItem(id))))
                .build());

    assertThat(backend.fetch("realm", Set.of(id))).containsOnlyKeys(id);

    var request = ArgumentCaptor.forClass(BatchGetItemRequest.class);
    verify(client).batchGetItem(request.capture());
    assertThat(request.getValue().requestItems().get(backend.tableObjs).consistentRead()).isTrue();
  }

  @ParameterizedTest
  @CsvSource({"true, 1", "false, 1", "true, 2", "false, 2"})
  void updateReferenceConditionFailure(boolean referenceExists, int numAttempts) {
    var client = mock(DynamoDbClient.class);
    var backend = new DynamoDbBackend(new DynamoDbBackendConfig(false, client, Optional.empty()));
    var failure = ConditionalCheckFailedException.builder().numAttempts(numAttempts);
    if (referenceExists) {
      failure.item(Map.of("k", AttributeValue.builder().s("ref").build()));
    }
    when(client.putItem(anyPutItemRequestConsumer())).thenCallRealMethod();
    when(client.putItem(any(PutItemRequest.class))).thenThrow(failure.build());

    var ref =
        Reference.builder()
            .name("ref")
            .createdAtMicros(1L)
            .previousPointers(new long[0])
            .pointer(Optional.empty())
            .build();
    if (numAttempts > 1) {
      // A retried attempt may have applied the update, whether the reference exists or not.
      assertThatThrownBy(() -> backend.updateReference("realm", ref, Optional.empty()))
          .isInstanceOf(UnknownOperationResultException.class);
    } else if (referenceExists) {
      assertThat(backend.updateReference("realm", ref, Optional.empty())).isFalse();
    } else {
      assertThatThrownBy(() -> backend.updateReference("realm", ref, Optional.empty()))
          .isInstanceOf(ReferenceNotFoundException.class);
    }

    var request = ArgumentCaptor.forClass(PutItemRequest.class);
    verify(client).putItem(request.capture());
    assertThat(request.getValue().returnValuesOnConditionCheckFailure())
        .isEqualTo(ReturnValuesOnConditionCheckFailure.ALL_OLD);
    verify(client, never()).getItem(any(GetItemRequest.class));
  }

  @Test
  void batchGetItemWithRetryResendsUnprocessedKeys() {
    var client = mock(DynamoDbClient.class);
    var backend =
        spy(new DynamoDbBackend(new DynamoDbBackendConfig(false, client, Optional.empty())));
    doNothing().when(backend).sleepBeforeBatchGetRetry(anyInt());

    var requestItems = singletonMap("objs", sampleKeys("k1"));
    var unprocessed = singletonMap("objs", sampleKeys("k1"));

    when(client.batchGetItem(any(BatchGetItemRequest.class)))
        .thenReturn(BatchGetItemResponse.builder().unprocessedKeys(unprocessed).build())
        .thenReturn(BatchGetItemResponse.builder().unprocessedKeys(Map.of()).build());

    backend.batchGetItemWithRetry(requestItems, new HashMap<>());

    verify(client, times(2)).batchGetItem(any(BatchGetItemRequest.class));
    verify(backend).sleepBeforeBatchGetRetry(0);
  }

  @Test
  void batchGetItemWithRetryThrowsAfterMaxStalledRounds() {
    var client = mock(DynamoDbClient.class);
    var backend =
        spy(new DynamoDbBackend(new DynamoDbBackendConfig(false, client, Optional.empty())));
    doNothing().when(backend).sleepBeforeBatchGetRetry(anyInt());

    var requestItems = singletonMap("objs", sampleKeys("k1"));
    var unprocessed = singletonMap("objs", sampleKeys("k1"));
    when(client.batchGetItem(any(BatchGetItemRequest.class)))
        .thenReturn(BatchGetItemResponse.builder().unprocessedKeys(unprocessed).build());

    assertThatThrownBy(() -> backend.batchGetItemWithRetry(requestItems, new HashMap<>()))
        .isInstanceOf(UnknownOperationResultException.class)
        .hasMessageContaining("unprocessed keys");

    verify(client, times(DynamoDbBackend.MAX_BATCH_GET_STALLED_ROUNDS))
        .batchGetItem(any(BatchGetItemRequest.class));
    verify(backend, times(DynamoDbBackend.MAX_BATCH_GET_STALLED_ROUNDS - 1))
        .sleepBeforeBatchGetRetry(anyInt());
  }

  @Test
  void batchGetItemWithRetryDoesNotCountRoundsWithProgressTowardTheCap() {
    var client = mock(DynamoDbClient.class);
    var backend =
        spy(new DynamoDbBackend(new DynamoDbBackendConfig(false, client, Optional.empty())));
    doNothing().when(backend).sleepBeforeBatchGetRetry(anyInt());

    var numKeys = DynamoDbBackend.MAX_BATCH_GET_STALLED_ROUNDS + 2;
    var keys = IntStream.range(0, numKeys).mapToObj(i -> "k" + i).toArray(String[]::new);

    // Each round returns one row and leaves the other requested keys unprocessed, so the fetch
    // needs more rounds than the cap, but every round makes progress.
    when(client.batchGetItem(any(BatchGetItemRequest.class)))
        .thenAnswer(invocation -> {
          BatchGetItemRequest request = invocation.getArgument(0);
          var requested = request.requestItems().get("objs").keys();
          var row = sampleObjItem(PersistId.persistId(numKeys - requested.size(), 0));
          var rest = requested.subList(1, requested.size());
          return BatchGetItemResponse.builder()
              .responses(singletonMap("objs", List.of(row)))
              .unprocessedKeys(
                  rest.isEmpty()
                      ? Map.of()
                      : singletonMap("objs", KeysAndAttributes.builder().keys(rest).build()))
              .build();
        });

    var result = new HashMap<PersistId, FetchedObj>();
    backend.batchGetItemWithRetry(singletonMap("objs", sampleKeys(keys)), result);

    verify(client, times(numKeys)).batchGetItem(any(BatchGetItemRequest.class));
    verify(backend, never()).sleepBeforeBatchGetRetry(anyInt());
    assertThat(result).hasSize(numKeys);
  }

  @Test
  void batchGetItemWithRetryAccumulatesRowsFromAllAttempts() {
    var client = mock(DynamoDbClient.class);
    var backend =
        spy(new DynamoDbBackend(new DynamoDbBackendConfig(false, client, Optional.empty())));
    doNothing().when(backend).sleepBeforeBatchGetRetry(anyInt());

    var id1 = PersistId.persistId(1L, 0);
    var id2 = PersistId.persistId(2L, 0);

    // First attempt returns id1 but leaves id2 unprocessed; the retry returns id2. Both rows must
    // land in the result map: the bug being fixed dropped rows carried by a later attempt.
    when(client.batchGetItem(any(BatchGetItemRequest.class)))
        .thenReturn(
            BatchGetItemResponse.builder()
                .responses(singletonMap("objs", List.of(sampleObjItem(id1))))
                .unprocessedKeys(singletonMap("objs", sampleKeys("k2")))
                .build())
        .thenReturn(
            BatchGetItemResponse.builder()
                .responses(singletonMap("objs", List.of(sampleObjItem(id2))))
                .unprocessedKeys(Map.of())
                .build());

    var result = new HashMap<PersistId, FetchedObj>();
    backend.batchGetItemWithRetry(singletonMap("objs", sampleKeys("k1", "k2")), result);

    verify(client, times(2)).batchGetItem(any(BatchGetItemRequest.class));
    verify(backend, never()).sleepBeforeBatchGetRetry(anyInt());
    assertThat(result).containsOnlyKeys(id1, id2);
  }

  @ParameterizedTest
  @MethodSource("transientExceptions")
  void batchOperationsMapTransientFailures(RuntimeException exception) {
    assertThat(batchOperationsWithFailure(exception))
        .allSatisfy(operation ->
            assertThatThrownBy(operation)
                .isInstanceOf(UnknownOperationResultException.class)
                .hasCause(exception));
  }

  private static Stream<RuntimeException> transientExceptions() {
    return Stream.of(
        ApiCallTimeoutException.create(1),
        ApiCallAttemptTimeoutException.create(1),
        ProvisionedThroughputExceededException.builder()
            .awsErrorDetails(errorCode("ProvisionedThroughputExceededException"))
            .build());
  }

  @ParameterizedTest
  @MethodSource("permanentExceptions")
  void batchOperationsKeepPermanentFailures(RuntimeException exception) {
    assertThat(batchOperationsWithFailure(exception))
        .allSatisfy(operation -> assertThatThrownBy(operation).isSameAs(exception));
  }

  private static Stream<RuntimeException> permanentExceptions() {
    return Stream.of(
        ResourceNotFoundException.builder()
            .awsErrorDetails(errorCode("ResourceNotFoundException"))
            .build(),
        DynamoDbException.builder().awsErrorDetails(errorCode("ValidationException")).build(),
        DynamoDbException.builder().awsErrorDetails(errorCode("AccessDeniedException")).build(),
        SdkClientException.create("Unable to load credentials"));
  }

  private static AwsErrorDetails errorCode(String errorCode) {
    return AwsErrorDetails.builder().errorCode(errorCode).build();
  }

  /** Read, write and delete, each with a client that fails with the given exception. */
  private static Stream<ThrowingCallable> batchOperationsWithFailure(RuntimeException exception) {
    var client = mock(DynamoDbClient.class);
    var backend = new DynamoDbBackend(new DynamoDbBackendConfig(false, client, Optional.empty()));
    when(client.batchGetItem(any(BatchGetItemRequest.class))).thenThrow(exception);
    when(client.batchWriteItem(any(BatchWriteItemRequest.class))).thenThrow(exception);
    var id = PersistId.persistId(1L, 0);
    return Stream.of(
        () -> backend.fetch("realm", Set.of(id)),
        () -> backend.write("realm", List.of(new WriteObj("type", 1L, 0, 1L, new byte[1], 1))),
        () -> backend.delete("realm", Set.of(id)));
  }

  @SuppressWarnings("unchecked")
  private static Consumer<GetItemRequest.Builder> anyGetItemRequestConsumer() {
    return any(Consumer.class);
  }

  @SuppressWarnings("unchecked")
  private static Consumer<PutItemRequest.Builder> anyPutItemRequestConsumer() {
    return any(Consumer.class);
  }

  private static Map<String, AttributeValue> sampleObjItem(PersistId persistId) {
    return Map.of(
        KEY_NAME,
        DynamoDbBackend.objKey("realm", persistId),
        COL_OBJ_TYPE,
        AttributeValue.builder().s("test-type").build(),
        COL_OBJ_REAL_PART_NUM,
        AttributeValue.builder().n("1").build(),
        COL_OBJ_CREATED_AT,
        AttributeValue.builder().n("42").build(),
        COL_OBJ_VALUE,
        AttributeValue.builder().b(SdkBytes.fromByteArray(new byte[] {1, 2, 3})).build());
  }

  private static WriteRequest sampleWriteRequest(String key) {
    return WriteRequest.builder()
        .putRequest(
            PutRequest.builder().item(Map.of("k", AttributeValue.builder().s(key).build())).build())
        .build();
  }

  private static KeysAndAttributes sampleKeys(String... keys) {
    return KeysAndAttributes.builder()
        .keys(Stream.of(keys).map(k -> Map.of("k", AttributeValue.builder().s(k).build())).toList())
        .build();
  }
}
