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
package org.apache.polaris.service.context;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Scope;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.quarkus.arc.Arc;
import io.quarkus.arc.InjectableContext.ContextState;
import io.quarkus.security.identity.CurrentIdentityAssociation;
import io.quarkus.security.runtime.QuarkusSecurityIdentity;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.enterprise.inject.IllegalProductException;
import jakarta.inject.Inject;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import org.apache.polaris.core.auth.PolarisPrincipal;
import org.apache.polaris.core.collection.AttributeMap;
import org.apache.polaris.core.context.RealmContext;
import org.apache.polaris.nosql.async.AsyncExec;
import org.apache.polaris.service.context.catalog.RealmContextHolder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@QuarkusTest
class AsyncExecContextPropagationTest {
  @Inject AsyncExec async;
  @Inject RealmContextHolder realmContextHolder;
  @Inject RealmContext realmContext;
  @Inject CurrentIdentityAssociation identity;
  @Inject PolarisPrincipal principal;

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void sharedResultPreservesEachCallersRequestContext(boolean fail) throws Exception {
    var shared = new CompletableFuture<String>();
    var gate = new CompletableFuture<Void>();

    var tracing = SdkTracerProvider.builder().build();
    var tracer = tracing.get("async-context-test");
    var firstSpan = tracer.spanBuilder("first").setNoParent().startSpan();
    var secondSpan = tracer.spanBuilder("second").setNoParent().startSpan();
    var completingSpan = tracer.spanBuilder("completing").setNoParent().startSpan();

    var context = Arc.container().requestContext();
    ContextState original = context.isActive() ? context.getState() : null;
    context.deactivate();
    ContextState first = null;
    ContextState second = null;
    try {
      context.activate();
      first = context.getState();
      Observation firstExpected;
      CompletionStage<Observation> firstResult;
      try (Scope ignored = firstSpan.makeCurrent()) {
        setCaller("first");
        firstExpected = observe();
        firstResult =
            async
                .contextualize(shared)
                .handle((result, failure) -> {
                  assertThat(failure != null).isEqualTo(fail);
                  return observe();
                });
      }
      context.deactivate();

      context.activate();
      second = context.getState();
      Observation secondExpected;
      CompletionStage<Observation> secondResult;
      try (Scope ignored = secondSpan.makeCurrent()) {
        setCaller("second");
        secondExpected = observe();
        secondResult =
            async
                .contextualize(shared)
                .handle((result, failure) -> {
                  assertThat(failure != null).isEqualTo(fail);
                  assertThat(observe()).isEqualTo(secondExpected);
                  return result;
                })
                .thenCompose(result -> gate)
                .thenApply(ignoredResult -> observe());
      }
      context.deactivate();

      // Complete the shared result outside both requests, as a shared task execution would.
      try (Scope ignored = completingSpan.makeCurrent()) {
        if (fail) {
          shared.completeExceptionally(new IllegalStateException("shared result failed"));
        } else {
          shared.complete("result");
        }
        assertThat(firstResult.toCompletableFuture().get(10, SECONDS)).isEqualTo(firstExpected);
        assertThat(context.isActive()).isFalse();
        assertThat(Span.current().getSpanContext()).isEqualTo(completingSpan.getSpanContext());
      }

      context.activate(first);
      context.terminate();
      first = null;

      // The second request is still alive; its delayed continuation must survive the first
      // request ending.
      try (Scope ignored = completingSpan.makeCurrent()) {
        gate.complete(null);
        assertThat(secondResult.toCompletableFuture().get(10, SECONDS)).isEqualTo(secondExpected);
        assertThat(context.isActive()).isFalse();
        assertThat(Span.current().getSpanContext()).isEqualTo(completingSpan.getSpanContext());
      }
    } finally {
      // Restore the pre-test request state even when an assertion fails.
      context.deactivate();
      if (first != null) {
        context.activate(first);
        context.terminate();
      }
      if (second != null) {
        context.activate(second);
        context.terminate();
      }
      firstSpan.end();
      secondSpan.end();
      completingSpan.end();
      tracing.close();
      if (original != null) {
        context.activate(original);
      }
    }
  }

  @Test
  void continuationAfterCallerRequestEndedRunsInNewRequestContext() throws Exception {
    var shared = new CompletableFuture<String>();

    var tracing = SdkTracerProvider.builder().build();
    var callerSpan =
        tracing.get("async-context-test").spanBuilder("caller").setNoParent().startSpan();

    var context = Arc.container().requestContext();
    ContextState original = context.isActive() ? context.getState() : null;
    context.deactivate();
    try {
      context.activate();
      CompletionStage<String> result;
      try (Scope ignored = callerSpan.makeCurrent()) {
        setCaller("caller");
        result =
            async
                .contextualize(shared)
                .thenApply(value -> {
                  // ArC replaces the terminated request state with a new, empty one.
                  assertThat(context.isActive()).isTrue();
                  assertThatThrownBy(realmContext::getRealmIdentifier)
                      .isInstanceOf(IllegalProductException.class);
                  return Span.current().getSpanContext().getTraceId();
                });
      }
      context.terminate();

      shared.complete("result");
      // Contexts other than CDI are still propagated.
      assertThat(result.toCompletableFuture().get(10, SECONDS))
          .isEqualTo(callerSpan.getSpanContext().getTraceId());
      assertThat(context.isActive()).isFalse();
    } finally {
      context.deactivate();
      callerSpan.end();
      tracing.close();
      if (original != null) {
        context.activate(original);
      }
    }
  }

  private void setCaller(String name) {
    realmContextHolder.set(() -> name + "-realm");
    identity.setIdentity(
        QuarkusSecurityIdentity.builder()
            .setPrincipal(PolarisPrincipal.of(name, AttributeMap.EMPTY, Set.of()))
            .build());
  }

  private Observation observe() {
    return new Observation(
        realmContext.getRealmIdentifier(),
        principal.getName(),
        Span.current().getSpanContext().getTraceId());
  }

  private record Observation(String realm, String principal, String traceId) {}
}
