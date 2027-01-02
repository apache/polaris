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

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.quarkus.runtime.StartupEvent;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import io.smallrye.common.annotation.Identifier;
import io.vertx.core.eventbus.EventBus;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.polaris.service.events.listeners.PolarisEventListener;
import org.junit.jupiter.api.Test;

/**
 * An unknown name in the denylist must fail the startup, not the delivery of every event. The
 * server of this test starts, because it has no event listeners. The test then runs the startup
 * code with a listener, and with the sanitizer that the server injects.
 */
@QuarkusTest
@TestProfile(EventDenylistStartupTest.Profile.class)
class EventDenylistStartupTest {

  public static class Profile implements QuarkusTestProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      return Map.of("polaris.event-listener.denylisted-attributes", "table_name, no_such_name, ");
    }
  }

  @Singleton
  @Identifier("denylist-startup-listener")
  public static class Listener implements PolarisEventListener {
    @Override
    public void onEvent(PolarisEvent event) {}
  }

  @Inject EventSanitizer eventSanitizer;
  @Inject @Any Instance<PolarisEventListener> eventListeners;

  @Test
  void shouldFailStartupOnUnknownName() {
    PolarisEventListenerConfiguration configuration =
        mock(PolarisEventListenerConfiguration.class, RETURNS_DEEP_STUBS);
    when(configuration.types()).thenReturn(Optional.of(Set.of("denylist-startup-listener")));
    when(configuration.listenerConfig()).thenReturn(Map.of());
    when(configuration.listenerBacklog().queueSize()).thenReturn(-1);

    PolarisEventListeners listeners = new PolarisEventListeners();
    listeners.configuration = configuration;
    listeners.eventSanitizer = eventSanitizer;
    listeners.eventListeners = eventListeners;
    listeners.eventBus = mock(EventBus.class);
    listeners.sharedExecutor = Runnable::run;

    assertThatThrownBy(() -> listeners.init(new StartupEvent()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Unknown event attributes in denylist configuration: [no_such_name]");
    verify(listeners.eventBus, never()).localConsumer(any(), any());
  }
}
