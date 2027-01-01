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

import io.quarkus.rest.client.reactive.ClientExceptionMapper;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.HeaderParam;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.core.Response;
import org.eclipse.microprofile.rest.client.annotation.RegisterClientHeaders;
import org.eclipse.microprofile.rest.client.inject.RegisterRestClient;

/**
 * Declarative REST client for the webhook endpoint. The URL, timeouts, and redirect policy come
 * from {@code quarkus.rest-client.polaris-webhook.*}. A {@code null} signature omits {@code
 * Polaris-Signature-256}. Structured-mode CloudEvents use {@link #CLOUD_EVENTS_JSON}.
 */
@RegisterRestClient(configKey = "polaris-webhook")
@RegisterClientHeaders(WebhookCustomHeadersFactory.class)
@Path("")
public interface WebhookHttpClient {
  /** CloudEvents structured-mode JSON HTTP content type. */
  String CLOUD_EVENTS_JSON = "application/cloudevents+json";

  @POST
  @Consumes(CLOUD_EVENTS_JSON)
  void post(
      @HeaderParam(WebhookEventListener.EVENT_TYPE_HEADER) String eventType,
      @HeaderParam(WebhookEventListener.SIGNATURE_HEADER) String signature,
      String payload);

  /**
   * Maps non-2xx responses to the listener's retry exceptions. Returning an exception here replaces
   * the MicroProfile default mapper, which would otherwise hide the status.
   */
  @ClientExceptionMapper
  static RuntimeException toException(Response response) {
    int status = response.getStatus();
    if (status >= 200 && status < 300) {
      return null;
    }
    String message = "Webhook delivery failed with status " + status;
    if (WebhookEventListener.isTransient(status, null)) {
      return new WebhookEventListener.TransientWebhookDeliveryException(message);
    }
    return new WebhookEventListener.PermanentWebhookDeliveryException(message);
  }
}
