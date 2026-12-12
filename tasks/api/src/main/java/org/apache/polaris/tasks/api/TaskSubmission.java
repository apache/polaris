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
package org.apache.polaris.tasks.api;

import java.util.concurrent.CompletionStage;

/**
 * Represents the result of a {@linkplain Tasks#submit(TaskBehaviorId, String, TaskParameter, Class)
 * task submission}.
 *
 * @param <RESULT> task execution result type.
 */
public interface TaskSubmission<RESULT> extends AutoCloseable {
  TaskId taskId();

  /**
   * Returns a completion stage to subscribe to the final outcome of a task execution.
   *
   * <p>The stage completes when the task finished without being rescheduled, with the result of the
   * successful execution or with the error of the last failed execution. Executions that failed but
   * are retried, executions that are released because their node shuts down, and executions that
   * are restarted because they were considered lost do not complete the stage. The stage completes
   * exceptionally if the node that monitors the task shuts down before the task finished.
   *
   * <p>This should only be used for tasks that will execute soon. Do not use this for tasks
   * scheduled far in the future or for recurring tasks.
   *
   * <p>It only makes sense to subscribe to the execution of a non-repeating task. The behavior of
   * the returned completion stage is undefined for tasks that are rescheduled after a successful
   * execution. Implementations may return the result of the current or next task run or may not
   * yield a result as long as the task gets rescheduled.
   *
   * <p>Where the runtime supports context propagation, dependent actions capture the context of the
   * caller registering each action. This does not extend that context's lifetime. Cancelling the
   * returned stage's completable future does not cancel shared task execution or other callers'
   * results. Use {@link #close()} to release this submission's monitoring resources.
   */
  CompletionStage<RESULT> completionStage();

  @Override
  void close();
}
