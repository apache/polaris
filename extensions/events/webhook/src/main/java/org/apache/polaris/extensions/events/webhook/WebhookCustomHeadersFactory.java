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
package org.apache.polaris.extensions.events.webhook;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.ws.rs.core.MultivaluedHashMap;
import jakarta.ws.rs.core.MultivaluedMap;
import org.eclipse.microprofile.rest.client.ext.ClientHeadersFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Adds {@code polaris.event-listener.webhook.headers} to each request, skipping reserved names. */
@ApplicationScoped
public class WebhookCustomHeadersFactory implements ClientHeadersFactory {
  private static final Logger LOGGER = LoggerFactory.getLogger(WebhookCustomHeadersFactory.class);

  private final WebhookEventListenerConfiguration config;

  @Inject
  public WebhookCustomHeadersFactory(WebhookEventListenerConfiguration config) {
    this.config = config;
  }

  @Override
  public MultivaluedMap<String, String> update(
      MultivaluedMap<String, String> incomingHeaders,
      MultivaluedMap<String, String> clientOutgoingHeaders) {
    MultivaluedMap<String, String> headers = new MultivaluedHashMap<>();
    config
        .headers()
        .forEach((name, value) -> {
          if (name == null) {
            return;
          }
          if (WebhookEventListener.isReservedHeader(name)) {
            LOGGER.debug("Ignoring reserved custom webhook header '{}'", name);
            return;
          }
          headers.putSingle(name, value);
        });
    return headers;
  }
}
