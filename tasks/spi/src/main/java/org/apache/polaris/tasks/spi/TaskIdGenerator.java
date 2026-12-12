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

import java.util.function.Consumer;
import org.apache.polaris.tasks.api.TaskId;
import org.apache.polaris.tasks.api.TaskParameter;
import org.apache.polaris.tasks.api.Tasks;

public interface TaskIdGenerator {

  /** Used to generate a non-deterministic and unique task ID. */
  TaskId generateNonDeterministicUniqueId(String realmId);

  /**
   * Used to generate a deterministic task ID.
   *
   * <p>Call sites usually include relevant parameters of the respective attributes of a {@linkplain
   * TaskParameter task parameter} used to generate deterministic task IDs.
   *
   * <p>Deterministic task IDs are useful to converge requests for the same task to a single task
   * execution while that task is scheduled or running. See {@link Tasks#submit} for the behavior
   * when a task with the same ID already exists.
   *
   * <p>Implementations include the given {@code realmId} and the task behavior ID in the task ID
   * calculation. The behavior ID is not a parameter, because the generator passed to {@link
   * TaskBehavior#generateTaskId} is specific to that behavior.
   */
  TaskId generateDeterministicId(String realmId, Consumer<TaskIdFunnel> funnel);
}
