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
package org.apache.polaris.tasks.spi;

import java.util.Optional;
import org.apache.polaris.tasks.api.TaskId;

/** Information about one execution of a task, passed to {@link TaskFunction#execute}. */
public interface TaskExecutionContext {
  TaskId taskId();

  /**
   * Sequence number of this execution, unique per task.
   *
   * <p>The value increases with every execution of the task, including restarts of lost tasks, and
   * is never reset. Behaviors can use it to fence their side effects: a write tagged with a lower
   * value than an already applied one comes from an outdated execution.
   */
  long runSeq();

  /** Execution attempts including this execution, see {@link TaskAttempts}. */
  TaskAttempts attempts();

  /**
   * Opaque token proving ownership of this execution.
   *
   * <p>Reserved for remote executions. Local executions do not have a lease token.
   */
  Optional<String> leaseToken();

  /**
   * Whether this execution shall stop.
   *
   * <p>An execution is cancelled when the node shuts down or when it lost ownership of the task,
   * for example because its state could not be updated in time and another node restarted the task.
   * Long-running task functions should check this regularly and stop as soon as possible, see
   * {@link #checkCancelled()}.
   */
  boolean isCancelled();

  /**
   * Throws a {@link TaskCancelledException} if this execution {@linkplain #isCancelled() shall
   * stop}.
   */
  default void checkCancelled() {
    if (isCancelled()) {
      throw new TaskCancelledException(taskId());
    }
  }
}
