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
package org.apache.polaris.core.exceptions;

import com.google.errorprone.annotations.FormatMethod;
import jakarta.ws.rs.core.Response;

/**
 * Signals a transient failure that the client may resolve by retrying. Mapped to HTTP 503 (Service
 * Unavailable) with a {@code Retry-After} header whose value is {@link #getRetryAfterSeconds()}.
 *
 * <p>{@code Retry-After} admits only a non-negative delay, so a negative {@code retryAfterSeconds}
 * is stored as {@code 0}.
 *
 * <p>Choosing the value: if Polaris knows when the condition will clear, pass the remaining delay
 * in seconds. Otherwise pass {@code 0}, which makes Iceberg Java clients use their own exponential
 * backoff. Iceberg Java clients retry a 503 on a non-idempotent request only when a {@code
 * Retry-After} header is present, so always send the header, even with {@code 0}.
 */
public class PolarisServiceUnavailableException extends PolarisException {

  private final int retryAfterSeconds;

  @FormatMethod
  public PolarisServiceUnavailableException(int retryAfterSeconds, String message, Object... args) {
    super(String.format(message, args));
    this.retryAfterSeconds = Math.max(0, retryAfterSeconds);
  }

  public int getRetryAfterSeconds() {
    return retryAfterSeconds;
  }

  @Override
  public int httpStatusCode() {
    return Response.Status.SERVICE_UNAVAILABLE.getStatusCode();
  }
}
