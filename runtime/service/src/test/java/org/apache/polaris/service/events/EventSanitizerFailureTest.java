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

package org.apache.polaris.service.events;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.quarkus.runtime.StartupEvent;
import io.vertx.core.Handler;
import io.vertx.core.eventbus.EventBus;
import io.vertx.core.eventbus.Message;
import jakarta.enterprise.inject.Instance;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.polaris.service.events.listeners.PolarisEventListener;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

/**
 * A sanitizer that fails for one event must not hold back the events queued behind it. The test
 * calls the event bus handler itself, so that the order of the events is fixed.
 */
class EventSanitizerFailureTest {

  private final ExecutorService executor = Executors.newSingleThreadExecutor();
  private final CountDownLatch sanitizing = new CountDownLatch(1);
  private final CountDownLatch othersQueued = new CountDownLatch(1);
  private final List<PolarisEventType> received = new CopyOnWriteArrayList<>();

  @AfterEach
  void stopExecutor() {
    executor.shutdownNow();
  }

  @Test
  void shouldDeliverEventsQueuedBehindAFailedOne() throws Exception {
    Handler<Message<PolarisEvent>> handler = startListener();

    handler.handle(message(PolarisEventType.BEFORE_LIST_CATALOGS));
    assertThat(sanitizing.await(30, TimeUnit.SECONDS)).isTrue();

    // The delivery of the first event is now in progress, so these two wait in the queue.
    handler.handle(message(PolarisEventType.AFTER_LIST_CATALOGS));
    handler.handle(message(PolarisEventType.BEFORE_GET_CATALOG));
    othersQueued.countDown();

    await()
        .untilAsserted(() ->
            assertThat(received)
                .containsExactly(
                    PolarisEventType.AFTER_LIST_CATALOGS, PolarisEventType.BEFORE_GET_CATALOG));
  }

  /** Fails for {@code BEFORE_LIST_CATALOGS}, after the test has queued the other events. */
  private PolarisEvent sanitize(PolarisEvent event) {
    if (event.type() == PolarisEventType.BEFORE_LIST_CATALOGS) {
      sanitizing.countDown();
      try {
        assertThat(othersQueued.await(30, TimeUnit.SECONDS)).isTrue();
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      throw new IllegalStateException("expected by the test");
    }
    return event;
  }

  private class Listener implements PolarisEventListener {
    @Override
    public void onEvent(PolarisEvent event) {
      received.add(event.type());
    }
  }

  /** Runs the startup code with one listener and returns its event bus handler. */
  private Handler<Message<PolarisEvent>> startListener() {
    PolarisEventListenerConfiguration configuration =
        mock(PolarisEventListenerConfiguration.class, RETURNS_DEEP_STUBS);
    when(configuration.types()).thenReturn(Optional.of(Set.of("test-listener")));
    when(configuration.listenerConfig()).thenReturn(Map.of());
    when(configuration.listenerBacklog().queueSize()).thenReturn(-1);
    Instance<PolarisEventListener> eventListeners = mock(RETURNS_DEEP_STUBS);
    when(eventListeners.select(any()).get()).thenReturn(new Listener());

    PolarisEventListeners listeners = new PolarisEventListeners();
    listeners.configuration = configuration;
    listeners.eventSanitizer = this::sanitize;
    listeners.eventListeners = eventListeners;
    listeners.eventBus = mock(EventBus.class);
    listeners.sharedExecutor = executor;
    listeners.init(new StartupEvent());

    // All event types of a listener have the same handler.
    ArgumentCaptor<Handler<Message<PolarisEvent>>> handler = ArgumentCaptor.captor();
    verify(listeners.eventBus, atLeastOnce()).localConsumer(any(), handler.capture());
    return handler.getValue();
  }

  private static Message<PolarisEvent> message(PolarisEventType type) {
    Message<PolarisEvent> message = mock();
    when(message.body()).thenReturn(new PolarisEvent(type, null));
    return message;
  }
}
