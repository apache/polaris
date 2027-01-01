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

import java.util.concurrent.ThreadLocalRandom;

/**
 * Short waits between the attempts of an operation that is retried after concurrent modifications.
 * The waits grow exponentially up to {@value #MAX_DELAY_MILLIS} ms, and are randomized so that
 * competing requests don't retry in lockstep.
 *
 * <p>An interrupt ends the waiting, but the interrupt status of the thread is only restored by
 * {@link #close()}: persistence calls can fail on an interrupted thread, so restoring it earlier
 * could abort the steps that remain to be done after the retries.
 *
 * <p>An instance is used by one thread, for one operation.
 */
final class RetryBackoff implements AutoCloseable {

  /** Waits for the given time, like {@link Thread#sleep(long)}. */
  @FunctionalInterface
  interface Sleeper {
    void sleep(long millis) throws InterruptedException;
  }

  static final long INITIAL_DELAY_MILLIS = 10;
  static final long MAX_DELAY_MILLIS = 100;

  private final Sleeper sleeper;
  private boolean interrupted;

  RetryBackoff(Sleeper sleeper) {
    this.sleeper = sleeper;
  }

  /**
   * Waits before the next attempt.
   *
   * @param failedAttempts the number of attempts that failed so far, at least 1
   * @return false if this or an earlier wait was interrupted, in which case the caller should stop
   *     retrying
   */
  boolean sleep(int failedAttempts) {
    if (interrupted) {
      return false;
    }
    long maxDelay = INITIAL_DELAY_MILLIS;
    for (int i = 1; i < failedAttempts && maxDelay < MAX_DELAY_MILLIS; i++) {
      maxDelay *= 2;
    }
    maxDelay = Math.min(maxDelay, MAX_DELAY_MILLIS);
    try {
      sleeper.sleep(ThreadLocalRandom.current().nextLong(maxDelay / 2, maxDelay + 1));
      return true;
    } catch (InterruptedException e) {
      interrupted = true;
      return false;
    }
  }

  /** Restores the interrupt status of the thread if a wait was interrupted. */
  @Override
  public void close() {
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }
}
