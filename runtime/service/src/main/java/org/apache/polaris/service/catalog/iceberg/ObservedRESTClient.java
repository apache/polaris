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

import java.io.IOException;
import java.util.Map;
import java.util.OptionalInt;
import java.util.function.Consumer;
import org.apache.iceberg.rest.ErrorHandler;
import org.apache.iceberg.rest.ParserContext;
import org.apache.iceberg.rest.RESTClient;
import org.apache.iceberg.rest.RESTRequest;
import org.apache.iceberg.rest.RESTResponse;
import org.apache.iceberg.rest.auth.AuthSession;
import org.apache.iceberg.rest.responses.ConfigResponse;
import org.apache.iceberg.rest.responses.ErrorResponse;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Observes and optionally maps upstream errors before delegating to Iceberg. */
record ObservedRESTClient(
    RESTClient delegate,
    @Nullable FailureObserver failureObserver,
    @Nullable FailureMapper failureMapper)
    implements RESTClient {
  private static final Logger LOGGER = LoggerFactory.getLogger(ObservedRESTClient.class);

  enum Stage {
    OAUTH,
    CONFIG,
    CATALOG_OPERATION
  }

  /** The wire status is present when Iceberg supplies it to the error parser. */
  record Failure(Stage stage, OptionalInt wireStatus, ErrorResponse error) {}

  @FunctionalInterface
  interface FailureObserver {
    void onFailure(Failure failure);
  }

  @FunctionalInterface
  interface FailureMapper {
    /** Returns the exception to throw, or null to let Iceberg handle the error. */
    @Nullable RuntimeException map(Failure failure);
  }

  private Consumer<ErrorResponse> observeErrors(
      Class<?> responseType, Consumer<ErrorResponse> errorHandler) {
    Stage stage = responseType == ConfigResponse.class ? Stage.CONFIG : Stage.CATALOG_OPERATION;
    return observeErrors(stage, errorHandler);
  }

  private Consumer<ErrorResponse> observeErrors(Stage stage, Consumer<ErrorResponse> errorHandler) {
    if (!(errorHandler instanceof ErrorHandler handler)) {
      return errorHandler;
    }
    // HTTPClient only calls parseResponse on an ErrorHandler, so the wrapper must be one too.
    return new ErrorHandler() {
      private OptionalInt wireStatus = OptionalInt.empty();

      @Override
      public ErrorResponse parseResponse(int code, String json) {
        wireStatus = OptionalInt.of(code);
        return handler.parseResponse(code, json);
      }

      @Override
      public void accept(ErrorResponse error) {
        Failure failure = new Failure(stage, wireStatus, error);
        if (failureObserver != null) {
          try {
            failureObserver.onFailure(failure);
          } catch (RuntimeException e) {
            LOGGER.warn("Federated REST failure observer threw an exception", e);
          }
        }
        if (failureMapper != null) {
          RuntimeException mapped = failureMapper.map(failure);
          if (mapped != null) {
            throw mapped;
          }
        }
        handler.accept(error);
      }
    };
  }

  @Override
  public RESTClient withAuthSession(AuthSession session) {
    return new ObservedRESTClient(
        delegate.withAuthSession(session), failureObserver, failureMapper);
  }

  @Override
  public void close() throws IOException {
    delegate.close();
  }

  @Override
  public void head(String path, Map<String, String> headers, Consumer<ErrorResponse> errorHandler) {
    delegate.head(path, headers, observeErrors(Stage.CATALOG_OPERATION, errorHandler));
  }

  @Override
  public <T extends RESTResponse> T delete(
      String path,
      Class<T> responseType,
      Map<String, String> headers,
      Consumer<ErrorResponse> errorHandler) {
    return delegate.delete(path, responseType, headers, observeErrors(responseType, errorHandler));
  }

  @Override
  public <T extends RESTResponse> T delete(
      String path,
      Map<String, String> queryParams,
      Class<T> responseType,
      Map<String, String> headers,
      Consumer<ErrorResponse> errorHandler) {
    return delegate.delete(
        path, queryParams, responseType, headers, observeErrors(responseType, errorHandler));
  }

  @Override
  public <T extends RESTResponse> T get(
      String path,
      Map<String, String> queryParams,
      Class<T> responseType,
      Map<String, String> headers,
      Consumer<ErrorResponse> errorHandler) {
    return delegate.get(
        path, queryParams, responseType, headers, observeErrors(responseType, errorHandler));
  }

  @Override
  public <T extends RESTResponse> T get(
      String path,
      Map<String, String> queryParams,
      Class<T> responseType,
      Map<String, String> headers,
      Consumer<ErrorResponse> errorHandler,
      ParserContext parserContext) {
    return delegate.get(
        path,
        queryParams,
        responseType,
        headers,
        observeErrors(responseType, errorHandler),
        parserContext);
  }

  @Override
  public <T extends RESTResponse> T get(
      String path,
      Map<String, String> queryParams,
      Class<T> responseType,
      Map<String, String> headers,
      Consumer<ErrorResponse> errorHandler,
      Consumer<Map<String, String>> responseHeaders) {
    return delegate.get(
        path,
        queryParams,
        responseType,
        headers,
        observeErrors(responseType, errorHandler),
        responseHeaders);
  }

  @Override
  public <T extends RESTResponse> T post(
      String path,
      RESTRequest body,
      Class<T> responseType,
      Map<String, String> headers,
      Consumer<ErrorResponse> errorHandler) {
    return delegate.post(
        path, body, responseType, headers, observeErrors(responseType, errorHandler));
  }

  @Override
  public <T extends RESTResponse> T post(
      String path,
      RESTRequest body,
      Class<T> responseType,
      Map<String, String> headers,
      Consumer<ErrorResponse> errorHandler,
      Consumer<Map<String, String>> responseHeaders) {
    return delegate.post(
        path,
        body,
        responseType,
        headers,
        observeErrors(responseType, errorHandler),
        responseHeaders);
  }

  @Override
  public <T extends RESTResponse> T post(
      String path,
      RESTRequest body,
      Class<T> responseType,
      Map<String, String> headers,
      Consumer<ErrorResponse> errorHandler,
      Consumer<Map<String, String>> responseHeaders,
      ParserContext parserContext) {
    return delegate.post(
        path,
        body,
        responseType,
        headers,
        observeErrors(responseType, errorHandler),
        responseHeaders,
        parserContext);
  }

  @Override
  public <T extends RESTResponse> T postForm(
      String path,
      Map<String, String> formData,
      Class<T> responseType,
      Map<String, String> headers,
      Consumer<ErrorResponse> errorHandler) {
    // Iceberg 1.12 uses postForm only for OAuth token requests.
    return delegate.postForm(
        path, formData, responseType, headers, observeErrors(Stage.OAUTH, errorHandler));
  }
}
