<!--
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at
 
   http://www.apache.org/licenses/LICENSE-2.0
 
  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Apache Polaris Asynchronous & Reliable Tasks

Cluster-wide task execution plus delayed and recurring scheduling, including restarts of "lost" and retries of failed
tasks.

The "caller facing" API is literally just a single `submit()` function that is called with the _kind_ of operation and
the parameters. The returned value provides a `CompletionStage`, which can be used - it is not required to subscribe to
it (fire and forget).

## Design

Task operations are called _task behaviors_.
_Task behaviors_ define the kind of operation that happens, the uniqueness of actual task executions,
the request and response parameter type and how retries are handled.

For example, "purging a table" is a _task behavior_, but also "cleanup the backend database" can be a _task behavior_.
The most important distinction between the two former examples is that there can be multiple "purge table" operations
(against different tables) but only one "cleanup the backend database" task instance.

A task is submitted via the `Tasks` interface, giving the `submit()` function the _task behavior_ and _task
parameters_. The returned object contains the _task ID_ and a `CompletionStage` to which call sites can subscribe to.
_Task functions_ can return a ("non-void") result, which can be further processed via the `CompletionStage`.
Task functions without a result return `TaskResult.EmptyTaskResult`.

Every task belongs to a realm. Tasks that are not related to a particular realm, for example maintenance of the
backend database, belong to the reserved global realm (`TaskId.GLOBAL_REALM_ID`). Only Polaris internal code may
submit global tasks.

Task behaviors define failure/retry handling.
Failure handling happens when the JVM that started running a task did not write the execution result.
Such failures can happen when the executing node died or crashed.
Retry handling happens when a task execution failed, the task behavior defines the exact behavior of such retries.
Task behaviors may also define that a successful task is rescheduled (repeating task).

Despite that even successful tasks can be rescheduled, it is **not** a goal of this framework to have a fully-fledged
scheduling implementation with various repetition patterns (think: `cron`).

All tasks have an ID that is unique within their realm, which can be deterministic (i.e., computed from task
parameters) for tasks that depend on other values, or non-deterministic for one-off tasks. For example, a task that
performs a maintenance operation against a single global resource must have a deterministic, unique ID to ensure that
no two instances of such a task are scheduled concurrently. The _task behavior_ defines how the ID is generated.

When a task is submitted with the ID of an existing task:

* if no task with that ID is scheduled or running, including tasks that finished without being rescheduled, a new task
  is created (a submission that races with the completion of the task may refer to that completed execution instead),
* if the task is scheduled but not running, the task parameters are combined via the task behavior and the task is
  scheduled at the earlier of the persisted and the newly requested instant,
* if the task is running, nothing changes and the submission refers to the running execution.

### Execution semantics

Task executions follow **at-least-once** semantics.
Exactly-once execution is not provided: a task may be executed more than once, for example when the node executing it
is considered lost while it is actually still running.
Task behaviors must therefore be idempotent or fence their side effects.

Every execution has a _run sequence number_ (`runSeq`), which increases with every execution of a task, including
restarts of lost tasks, and is never reset.
State updates of a running task (the regular "still running" updates and the final result) are only applied if the
persisted `runSeq` matches the one of the execution performing the update.
This prevents an outdated execution from overwriting the state of a newer execution.
Task functions receive the `runSeq` to fence their own side effects.

Every execution also has an _attempt number_, which counts consecutive failed or lost executions, and the time the
first of these attempts started.
The attempt number increases when a failed task is rescheduled or a lost task is restarted, and is reset after a
successful execution.
Task behaviors receive both values when deciding whether to reschedule a failed task (`rescheduleAfterFailureAt`) or
to restart a lost task (`restartLostTask`), so they can limit retries by count or by total duration.
Independently of the behavior, a lost task whose attempt number has reached the configured maximum
(`maxLostAttempts`, default 10) is not restarted, so a task that repeatedly crashes nodes is not restarted forever.
A lost task that is not restarted fails with the error code `LOST`.

Task functions also receive a cancellation signal, which is set when the node shuts down or when the execution lost
ownership of the task.
An execution that stops because it was cancelled is not recorded as failed and does not count as an attempt: a task
released during a graceful shutdown is rescheduled immediately and executed by another node.

Running tasks are coordinated via the persisted task state, and all state changes are applied atomically.
The coordination relies on the wall clock being synchronized across all Polaris instances and on the absence of a
"split brain" situation in the backend database.

### Task state

The task state is a composite of:

* the task ID (realm and ID)
* the behavior ID (reference to _how_ a task behaves)
* the task status (see below)
* the task parameter
* the task result (if successful)
* the error information (if failed)
* the next scheduled timestamp the task shall run
* the timestamp of the latest execution start
* the "lost not before" timestamp (see below)
* the run sequence number and the attempt number of the latest execution

The state of a task can be one of the following:

| Status      | Meaning                                                                  | Can transition to                                      |
|-------------|--------------------------------------------------------------------------|--------------------------------------------------------|
| `SCHEDULED` | The task is scheduled but has not been executed yet.                     | `RUNNING`                                              |
| `RUNNING`   | The task is currently running on a node.                                 | `SUCCESS`, `FAILURE`, or `RUNNING` (lost task restart) |
| `SUCCESS`   | The task finished successfully. Its result is recorded.                  | `RUNNING` (if rescheduled) or removed                  |
| `FAILURE`   | The task execution failed or was lost too often. The error is recorded.  | `RUNNING` (if rescheduled) or removed                  |

Tasks that are eligible for being executed have their _next scheduled timestamp_ attribute set.
This attribute is mandatory for `SCHEDULED` tasks and optional for `SUCCESS` and `FAILURE` states.
Tasks that finished without being rescheduled are removed from the set of scheduled tasks.

Polaris nodes regularly fetch the set of tasks that are eligible to be executed.

A task to be executed gets its status changed to `RUNNING`, its run sequence number incremented, and its "lost not
before" timestamp set.
The node executing the task regularly extends the "lost not before" timestamp until it transitions the status to
`SUCCESS` or `FAILURE`.
These updates must happen well before "lost not before", considering the expected wall-clock drift and internal delays.
The "lost not before" timestamp handles the case that a node that executes a task dies.
Another node that encounters a task with a "lost not before" timestamp in the past restarts the task.

A task is eligible for execution if one of the following conditions is true:

* `status in (SCHEDULED, FAILURE, SUCCESS) && scheduleNotBefore is present && scheduleNotBefore <= now()`
  (`scheduleNotBefore` is mandatory for `SCHEDULED`)
* `status == RUNNING && lostNotBefore <= now()`

### Optimization for locally created tasks

Implementations _may_ opt to not persist the `SCHEDULED` status for tasks that shall be executed immediately, but
instead persist the `RUNNING` state directly. This prevents other nodes from picking up the task.

## Requirements

As with probably all systems that rely on the wall-clock, it is essential that all Polaris nodes have their wall clock being
synchronized. Some reasonable amount of wall clock drift must be considered in every implementation.

## Code structure

The code is structured into multiple modules. Consuming code should almost always pull in only the API module.

* `polaris-tasks-api` provides the necessary Java interfaces and immutable types.
* `polaris-tasks-spi` behavior implementation interfaces.
* `polaris-tasks-store` storage-implementation, persistence agnostic.
* `polaris-tasks-store-meta` provides the storage implementation optimized for JDBC et al.
* `polaris-tasks-store-nosql` provides the storage implementation optimized for NoSQL.
* `polaris-tasks-impl-base` common code for client and server implementations.
* `polaris-tasks-impl-server` server side implementation, which can submit and execute tasks.
* `polaris-tasks-impl-client` client side implementation, which can only submit but not execute tasks.
* `polaris-tasks-impl-remote` a "execute remotely" implementation could go here.

## Persona

### Task requestor ("caller", "user")

1. Create a _task request_ that describes the task, the behavior (think: which implementation performs the work)
   and parameters.
2. Submit the _task request_, optionally subscribe to the result.

### Implementer

* Create a _behavior ID_
* Define task _parameter_ value type (Jackson serializable)
* Optional: Define task _result_ value type (Jackson serializable)
* Implement `TaskBehavior` and the `TaskFunction`

### Service instance

Provides a `Tasks` implementation, which can submit tasks and execute tasks.

### Client instance

Provides a `Tasks` implementation, which can submit tasks but not execute tasks. This kind is intended for client
application use cases, which should not run task executions from other (Polaris service) instances.
