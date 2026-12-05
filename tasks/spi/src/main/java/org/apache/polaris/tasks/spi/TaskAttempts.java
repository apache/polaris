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

import java.time.Instant;

/**
 * Consecutive execution attempts of a task.
 *
 * <p>Failed and lost executions count as attempts. An execution that was cancelled because its node
 * shut down does not count. The count is reset after a successful execution and for newly scheduled
 * tasks.
 *
 * @param attempt number of the current or latest execution attempt, starting at {@code 1}
 * @param attemptsStartedAt start of the first execution attempt, allows limiting retries by the
 *     total duration
 */
public record TaskAttempts(int attempt, Instant attemptsStartedAt) {}
