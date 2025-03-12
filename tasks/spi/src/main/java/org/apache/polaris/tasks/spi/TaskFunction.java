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

import org.apache.polaris.tasks.api.TaskParameter;
import org.apache.polaris.tasks.api.TaskResult;

/** Functional interface for {@link TaskBehavior#function()}. */
@FunctionalInterface
public interface TaskFunction<PARAM extends TaskParameter, RESULT extends TaskResult> {
  /**
   * Performs one execution of a task.
   *
   * <p>Executions follow at-least-once semantics: the same task may be executed more than once, for
   * example after a node running it was considered lost. Implementations must be idempotent or
   * fence their side effects, for example using {@link TaskExecutionContext#runSeq()}.
   *
   * @param context information about this execution, including the cancellation signal
   * @param param task parameter
   */
  RESULT execute(TaskExecutionContext context, PARAM param);
}
