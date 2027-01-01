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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.quarkus.arc.ClientProxy;
import io.quarkus.arc.InjectableBean;
import io.quarkus.runtime.StartupEvent;
import io.vertx.core.eventbus.EventBus;
import jakarta.enterprise.inject.Instance;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executor;
import org.apache.polaris.service.events.listeners.PolarisEventListener;
import org.junit.jupiter.api.Test;

/**
 * {@link PolarisEventListeners#init} must unwrap the CDI client proxy so {@code @PostConstruct}
 * runs at process start. Without that, an {@code @ApplicationScoped} listener is created on the
 * first event and invalid config only ERROR-drops deliveries.
 */
class PolarisEventListenersStartupUnwrapTest {

  private static final String HTTPS_REQUIRED =
      "The webhook event listener is enabled but quarkus.rest-client.polaris-webhook.url"
          + " must use https";

  @Test
  void initFailsStartupWhenListenerPostConstructRejectsConfig() {
    PolarisEventListeners listeners = new PolarisEventListeners();
    EventBus eventBus = mock(EventBus.class);
    listeners.eventBus = eventBus;
    listeners.eventSanitizer = mock(EventSanitizer.class);
    listeners.sharedExecutor = mock(Executor.class);
    listeners.configuration = configuration("webhook");

    @SuppressWarnings("unchecked")
    Instance<PolarisEventListener> eventListeners = mock(Instance.class);
    @SuppressWarnings("unchecked")
    Instance<PolarisEventListener> selected = mock(Instance.class);
    when(eventListeners.select(any())).thenReturn(selected);
    when(selected.get()).thenReturn(new FailingListenerProxy());
    listeners.eventListeners = eventListeners;

    assertThatThrownBy(() -> listeners.init(mock(StartupEvent.class)))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage(HTTPS_REQUIRED);
    verify(eventBus, never()).localConsumer(any(), any());
  }

  private static PolarisEventListenerConfiguration configuration(String listenerId) {
    PolarisEventListenerConfiguration configuration = mock(PolarisEventListenerConfiguration.class);
    PolarisEventListenerConfiguration.ListenerBacklog backlog =
        mock(PolarisEventListenerConfiguration.ListenerBacklog.class);
    when(configuration.types()).thenReturn(Optional.of(Set.of(listenerId)));
    when(configuration.listenerConfig()).thenReturn(Map.of());
    when(configuration.listenerBacklog()).thenReturn(backlog);
    when(backlog.queueSize()).thenReturn(-1);
    return configuration;
  }

  /** Stand-in for an {@code @ApplicationScoped} listener whose {@code @PostConstruct} fails. */
  private static final class FailingListenerProxy implements PolarisEventListener, ClientProxy {
    @Override
    public Object arc_contextualInstance() {
      throw new IllegalStateException(HTTPS_REQUIRED);
    }

    @Override
    public InjectableBean<?> arc_bean() {
      return null;
    }

    @Override
    public void onEvent(PolarisEvent event) {}
  }
}
