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
package org.apache.polaris.tasks.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import java.time.Instant;
import java.util.Optional;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;
import org.apache.polaris.tasks.api.TaskBehaviorId;
import org.apache.polaris.tasks.api.TaskId;
import org.apache.polaris.tasks.api.TaskParameter.EmptyTaskParameter;
import org.apache.polaris.tasks.api.TaskResult.EmptyTaskResult;
import org.apache.polaris.tasks.spi.TaskExecutionError;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import tools.jackson.databind.json.JsonMapper;

class TestTaskState {
  private static final Instant NOW = Instant.parse("2026-11-02T00:00:00Z");
  private static final Instant EARLIER = NOW.minusSeconds(60);
  private static final Instant LATER = NOW.plusSeconds(60);
  private static final TaskExecutionError ERROR =
      TaskExecutionError.builder().retryable(true).technicalErrorCode("CODE").build();

  @ParameterizedTest
  @MethodSource
  void canBeScheduled(TaskState state, boolean expected) {
    assertThat(state.canBeScheduled(NOW)).isEqualTo(expected);
  }

  static Stream<Arguments> canBeScheduled() {
    return Stream.of(
        arguments(scheduled().scheduleNotBefore(EARLIER).build(), true),
        arguments(scheduled().scheduleNotBefore(NOW).build(), true),
        arguments(scheduled().scheduleNotBefore(LATER).build(), false),
        arguments(running().lostNotBefore(NOW).build(), true),
        arguments(running().lostNotBefore(LATER).build(), false),
        arguments(succeeded().build(), false),
        arguments(succeeded().scheduleNotBefore(EARLIER).build(), true),
        arguments(succeeded().scheduleNotBefore(LATER).build(), false),
        arguments(failed().build(), false),
        arguments(failed().scheduleNotBefore(EARLIER).build(), true),
        arguments(failed().scheduleNotBefore(LATER).build(), false));
  }

  @ParameterizedTest
  @MethodSource
  void invalidStates(UnaryOperator<ImmutableTaskState.Builder> invalid, String message) {
    assertThatIllegalStateException()
        .isThrownBy(() -> invalid.apply(TaskState.builder()).build())
        .withMessage(message);
  }

  static Stream<Arguments> invalidStates() {
    return Stream.of(
        arguments(op(b -> b.from(scheduled().build()).runSeq(-1L)), "runSeq must not be negative"),
        arguments(op(b -> b.from(scheduled().build()).attempt(-1)), "attempt must not be negative"),
        arguments(
            op(b -> b.from(scheduled().build()).attempt(1)),
            "attemptsStartedAt must be present if and only if attempt is positive"),
        arguments(
            op(b -> b.from(scheduled().build()).leaseToken("lease")),
            "leaseToken must be absent for status SCHEDULED"),
        arguments(
            op(b -> b.from(scheduled().build()).scheduleNotBefore(Optional.empty())),
            "scheduleNotBefore must be present for status SCHEDULED"),
        arguments(
            op(b -> b.from(scheduled().build()).executedAt(NOW)),
            "executedAt must be absent for status SCHEDULED"),
        arguments(
            op(b -> b.from(scheduled().build()).taskResult(new EmptyTaskResult())),
            "taskResult must be absent for status SCHEDULED"),
        arguments(
            op(b -> b.from(running().lostNotBefore(NOW).build()).lostNotBefore(EARLIER)),
            "lostNotBefore must be present and greater than executedAt for status RUNNING"),
        arguments(
            op(b -> b.from(running().lostNotBefore(NOW).build()).runSeq(0L)),
            "runSeq and attempt must be positive for status RUNNING"),
        arguments(
            op(b -> b.from(running().lostNotBefore(NOW).build()).error(ERROR)),
            "error must be absent for status RUNNING"),
        arguments(
            op(b -> b.from(succeeded().build()).taskResult(Optional.empty())),
            "taskResult must be present for status SUCCESS"),
        arguments(
            op(b -> b.from(succeeded().build()).error(ERROR)),
            "error must be absent for status SUCCESS"),
        arguments(
            op(b -> b.from(failed().build()).error(Optional.empty())),
            "error must be present for status FAILURE"),
        arguments(
            op(b -> b.from(failed().build()).taskResult(new EmptyTaskResult())),
            "taskResult must be absent for status FAILURE"));
  }

  @ParameterizedTest
  @MethodSource
  void jsonRoundTrip(TaskState state) {
    var mapper =
        JsonMapper.builder()
            .registerSubtypes(EmptyTaskParameter.class, EmptyTaskResult.class)
            .build();
    var json = mapper.writeValueAsString(state);
    assertThat(mapper.readValue(json, TaskState.class)).isEqualTo(state);
  }

  static Stream<TaskState> jsonRoundTrip() {
    return Stream.of(
        scheduled().scheduleNotBefore(NOW).build(),
        running().lostNotBefore(LATER).leaseToken("lease").build(),
        succeeded().scheduleNotBefore(LATER).build(),
        failed().build());
  }

  private static UnaryOperator<ImmutableTaskState.Builder> op(
      UnaryOperator<ImmutableTaskState.Builder> op) {
    return op;
  }

  private static ImmutableTaskState.Builder base(TaskStatus status) {
    return TaskState.builder()
        .taskId(TaskId.taskId("realm", "task"))
        .behaviorId(TaskBehaviorId.taskBehaviorId("testing"))
        .taskParam(new EmptyTaskParameter())
        .status(status);
  }

  private static ImmutableTaskState.Builder scheduled() {
    return base(TaskStatus.SCHEDULED).scheduleNotBefore(NOW);
  }

  private static ImmutableTaskState.Builder running() {
    return base(TaskStatus.RUNNING)
        .executedAt(EARLIER)
        .runSeq(3L)
        .attempt(2)
        .attemptsStartedAt(EARLIER);
  }

  private static ImmutableTaskState.Builder succeeded() {
    return base(TaskStatus.SUCCESS)
        .executedAt(EARLIER)
        .runSeq(3L)
        .attempt(1)
        .attemptsStartedAt(EARLIER)
        .taskResult(new EmptyTaskResult());
  }

  private static ImmutableTaskState.Builder failed() {
    return base(TaskStatus.FAILURE)
        .executedAt(EARLIER)
        .runSeq(3L)
        .attempt(2)
        .attemptsStartedAt(EARLIER)
        .error(ERROR);
  }
}
