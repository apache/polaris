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

import jakarta.enterprise.context.ApplicationScoped;
import java.time.Instant;
import java.util.Optional;
import org.apache.polaris.tasks.api.TaskBehaviorId;
import org.apache.polaris.tasks.api.TaskId;
import org.apache.polaris.tasks.api.TaskParameter;
import org.apache.polaris.tasks.api.TaskResult;
import org.apache.polaris.tasks.api.Tasks;

/**
 * Task behaviors provide/define how tasks behave and how tasks are handled.
 *
 * <p>Implementations are provided as {@link ApplicationScoped @ApplicationScoped} beans.
 *
 * <p>Each behavior must define its {@linkplain TaskParameter input parameter} and {@linkplain
 * TaskResult result} types.
 */
public interface TaskBehavior<PARAM extends TaskParameter, RESULT extends TaskResult> {
  /** Human-readable name. */
  String name();

  /** Globally unique ID of the task behavior. */
  TaskBehaviorId id();

  /** Behavior-specific type implementing the {@link TaskParameter} interface. */
  Class<PARAM> paramType();

  /** Behavior-specific type implementing the {@link TaskResult} interface. */
  Class<RESULT> resultType();

  /**
   * Provides the task function that can perform the task behavior's operation.
   *
   * <p>No guarantees are made about whether CDI is available and which scope is active.
   *
   * <p>Implementations must <em>never</em> assume that any values or context information from a
   * "scheduling" context (think: CDI request context, even propagated) is available. This is
   * neither supported by the CDI specification nor practically doable, especially considering that
   * task functions are executed "far" in the future and/or on a different node.
   *
   * <p>Task executions follow at-least-once semantics, see {@link TaskFunction#execute}.
   */
  TaskFunction<PARAM, RESULT> function();

  /**
   * Generate a task ID.
   *
   * <p>Task behavior implementations produce either new, globally unique task IDs per submission or
   * deterministic task IDs based on the task parameters.
   *
   * <p>The returned task ID must have the given {@code realmId} as its {@linkplain TaskId#realm()
   * realm}. Global tasks, which are not related to a particular realm, use {@link
   * TaskId#GLOBAL_REALM_ID}.
   *
   * @param taskIdGenerator task ID generator to use to generate task IDs
   * @param realmId realm ID for which the task ID shall be generated
   * @param param task parameter
   */
  TaskId generateTaskId(TaskIdGenerator taskIdGenerator, String realmId, PARAM param);

  /**
   * Provides the instant at which a newly submitted task shall be executed, default to immediate
   * execution.
   *
   * @param param task parameter
   * @param now instant to assume for "now"
   */
  default Instant initialDelay(PARAM param, Instant now) {
    return now;
  }

  /**
   * Called after a task execution finished successfully to optionally reschedule.
   *
   * <p>If no rescheduling is desired, return {@link Optional#empty()}.
   *
   * <p>Otherwise return an {@link Optional} containing the {@link Instant} for the proposed
   * rescheduling instant.
   *
   * @param param task parameter
   * @param result result of the task execution
   * @param now instant to assume for "now"
   */
  default Optional<Instant> rescheduleAfterSuccessAt(PARAM param, RESULT result, Instant now) {
    return Optional.empty();
  }

  /**
   * Called after a task execution finished with a failure to optionally reschedule.
   *
   * <p>If no rescheduling is desired, return {@link Optional#empty()}.
   *
   * <p>Otherwise return an {@link Optional} containing the {@link Instant} for the proposed
   * rescheduling instant.
   *
   * <p>Implementations should limit the retries by the number of attempts or their total duration
   * and should increase the delay between retries.
   *
   * @param param task parameter
   * @param error value describing the error that happened.
   * @param attempts execution attempts including the failed one
   * @param now instant to assume for "now"
   */
  default Optional<Instant> rescheduleAfterFailureAt(
      PARAM param, TaskExecutionError error, TaskAttempts attempts, Instant now) {
    return Optional.empty();
  }

  /**
   * Called when an execution of a task is considered lost, to decide whether the task is restarted.
   *
   * <p>A lost execution did not update its task state in time, typically because the node running
   * it crashed. A task that repeatedly crashes the node running it should not be restarted forever.
   * If the task is not restarted, it fails with the error code {@code LOST}.
   *
   * <p>Independent of this function, a lost task is not restarted once its attempts reached the
   * configured maximum number of lost attempts.
   *
   * <p>The default implementation restarts the task.
   *
   * @param param task parameter
   * @param attempts execution attempts including the lost one
   * @param now instant to assume for "now"
   */
  default boolean restartLostTask(PARAM param, TaskAttempts attempts, Instant now) {
    return true;
  }

  /**
   * Combines the task parameters when a task is submitted with the ID of a task that is scheduled
   * but not running, typically a task with a deterministic task ID.
   *
   * <p>The combined parameter is persisted and used by the next execution of the task. This
   * function is not called for running tasks, see {@link Tasks#submit}.
   *
   * <p>The default implementation returns the previous, persisted task parameter value.
   *
   * @param previousParam the persisted task parameter
   * @param submitParam the task parameter passed to {@link Tasks#submit(TaskBehaviorId, String,
   *     TaskParameter, Class)}
   */
  default PARAM combinePersistedAndRequestedParam(PARAM previousParam, PARAM submitParam) {
    return previousParam;
  }
}
