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

import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.smallrye.common.annotation.Identifier;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Alternative;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.polaris.service.events.listeners.PolarisEventListener;
import org.junit.jupiter.api.Test;

/** A sanitizer that fails for one event must not hold back the events queued behind it. */
@QuarkusTest
@TestProfile(EventSanitizerFailureTest.Profile.class)
class EventSanitizerFailureTest {

  public static class Profile implements QuarkusTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      return Map.of("polaris.event-listener.types", "sanitizer-failure-listener");
    }

    @Override
    public Set<Class<?>> getEnabledAlternatives() {
      return Set.of(FailingSanitizer.class);
    }
  }

  /** Fails for {@code BEFORE_LIST_CATALOGS}, after the test has sent all events. */
  @Alternative
  @ApplicationScoped
  public static class FailingSanitizer implements EventSanitizer {
    static final CountDownLatch ALL_SENT = new CountDownLatch(1);

    @Override
    public PolarisEvent sanitize(PolarisEvent event) {
      if (event.type() == PolarisEventType.BEFORE_LIST_CATALOGS) {
        try {
          assertThat(ALL_SENT.await(30, TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
        }
        throw new IllegalStateException("expected by the test");
      }
      return event;
    }
  }

  @Singleton
  @Identifier("sanitizer-failure-listener")
  public static class Listener implements PolarisEventListener {
    final List<PolarisEventType> received = new CopyOnWriteArrayList<>();

    @Override
    public void onEvent(PolarisEvent event) {
      received.add(event.type());
    }
  }

  @Inject PolarisEventDispatcher eventDispatcher;

  @Inject
  @Identifier("sanitizer-failure-listener")
  PolarisEventListener listener;

  @Test
  void shouldDeliverEventsQueuedBehindAFailedOne() {
    eventDispatcher.dispatch(new PolarisEvent(PolarisEventType.BEFORE_LIST_CATALOGS, null));
    eventDispatcher.dispatch(new PolarisEvent(PolarisEventType.AFTER_LIST_CATALOGS, null));
    eventDispatcher.dispatch(new PolarisEvent(PolarisEventType.BEFORE_GET_CATALOG, null));
    FailingSanitizer.ALL_SENT.countDown();

    List<PolarisEventType> received = ((Listener) listener).received;
    await()
        .untilAsserted(() ->
            assertThat(received)
                .containsExactly(
                    PolarisEventType.AFTER_LIST_CATALOGS, PolarisEventType.BEFORE_GET_CATALOG));
  }
}
