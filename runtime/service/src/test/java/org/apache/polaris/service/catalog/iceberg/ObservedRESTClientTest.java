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
package org.apache.polaris.service.catalog.iceberg;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.function.Consumer;
import org.apache.iceberg.rest.ErrorHandler;
import org.apache.iceberg.rest.RESTClient;
import org.apache.iceberg.rest.responses.ErrorResponse;
import org.apache.iceberg.rest.responses.ListNamespacesResponse;
import org.apache.polaris.service.catalog.iceberg.ObservedRESTClient.Failure;
import org.apache.polaris.service.catalog.iceberg.ObservedRESTClient.Stage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ObservedRESTClientTest {
  @Test
  void delegatesGetWithResponseHeadersAndPlainConsumer() {
    RESTClient delegate = mock(RESTClient.class);
    List<Failure> failures = new ArrayList<>();
    RESTClient client = new ObservedRESTClient(delegate, failures::add);
    ListNamespacesResponse response = ListNamespacesResponse.builder().build();
    Consumer<ErrorResponse> errorHandler = error -> {};
    List<Map<String, String>> receivedHeaders = new ArrayList<>();
    Consumer<Map<String, String>> responseHeaders = receivedHeaders::add;
    Map<String, String> headers = Map.of("X-Test", "value");

    when(delegate.get(
            "namespaces",
            Map.of(),
            ListNamespacesResponse.class,
            Map.of(),
            errorHandler,
            responseHeaders))
        .thenAnswer(invocation -> {
          invocation.<Consumer<Map<String, String>>>getArgument(5).accept(headers);
          return response;
        });

    assertThat(
            client.get(
                "namespaces",
                Map.of(),
                ListNamespacesResponse.class,
                Map.of(),
                errorHandler,
                responseHeaders))
        .isSameAs(response);
    assertThat(receivedHeaders).containsExactly(headers);
    assertThat(failures).isEmpty();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void delegatesWhenIcebergSuppliesAnErrorWithoutCallingTheParser(boolean observerThrows) {
    RESTClient delegate = mock(RESTClient.class);
    ErrorHandler errorHandler = mock(ErrorHandler.class);
    ErrorResponse error = ErrorResponse.builder().responseCode(401).withMessage("Denied").build();
    RuntimeException originalFailure = new IllegalStateException("Iceberg handler failure");
    List<Failure> failures = new ArrayList<>();
    RESTClient client =
        new ObservedRESTClient(
            delegate,
            failure -> {
              failures.add(failure);
              if (observerThrows) {
                throw new IllegalStateException("Observer failure");
              }
            });

    doThrow(originalFailure).when(errorHandler).accept(error);
    when(delegate.get(
            eq("namespaces"), eq(Map.of()), eq(ListNamespacesResponse.class), eq(Map.of()), any()))
        .thenAnswer(invocation -> {
          invocation.<Consumer<ErrorResponse>>getArgument(4).accept(error);
          return null;
        });

    assertThatThrownBy(() ->
            client.get(
                "namespaces", Map.of(), ListNamespacesResponse.class, Map.of(), errorHandler))
        .isSameAs(originalFailure);
    assertThat(failures)
        .containsExactly(new Failure(Stage.CATALOG_OPERATION, OptionalInt.empty(), error));
    verify(errorHandler).accept(error);
    verifyNoMoreInteractions(errorHandler);
  }
}
