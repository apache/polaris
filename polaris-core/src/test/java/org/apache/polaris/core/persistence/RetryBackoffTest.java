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
package org.apache.polaris.core.persistence;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

public class RetryBackoffTest {

  @AfterEach
  public void clearInterruptStatus() {
    Thread.interrupted();
  }

  @ParameterizedTest
  @CsvSource({"1, 10", "2, 20", "3, 40", "4, 80", "5, 100", "9, 100", "2147483647, 100"})
  public void testDelayIsJitteredAndBounded(int failedAttempts, long maxDelay) {
    List<Long> delays = new ArrayList<>();
    try (RetryBackoff backoff = new RetryBackoff(delays::add)) {
      for (int i = 0; i < 200; i++) {
        assertThat(backoff.sleep(failedAttempts)).isTrue();
      }
    }

    assertThat(delays)
        .hasSize(200)
        .allSatisfy(d -> assertThat(d).isBetween(maxDelay / 2, maxDelay));
    assertThat(Thread.currentThread().isInterrupted()).isFalse();
  }

  @Test
  public void testInterruptStopsWaitingAndIsRestoredOnClose() {
    List<Long> delays = new ArrayList<>();
    try (RetryBackoff backoff =
        new RetryBackoff(millis -> {
          delays.add(millis);
          throw new InterruptedException();
        })) {
      assertThat(backoff.sleep(1)).isFalse();
      assertThat(backoff.sleep(1)).isFalse();
      assertThat(Thread.currentThread().isInterrupted()).isFalse();
    }

    assertThat(delays).hasSize(1);
    assertThat(Thread.currentThread().isInterrupted()).isTrue();
  }
}
