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
package org.apache.polaris.service.task;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.quarkus.runtime.Startup;
import io.smallrye.common.annotation.Identifier;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.context.control.ActivateRequestContext;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.commons.lang3.function.TriConsumer;
import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.StructuredLogKeys;
import org.apache.polaris.core.auth.ImmutablePolarisPrincipal;
import org.apache.polaris.core.auth.PolarisPrincipal;
import org.apache.polaris.core.collection.ImmutableAttributeMap;
import org.apache.polaris.core.config.RealmConfigurationSource;
import org.apache.polaris.core.context.CallContext;
import org.apache.polaris.core.entity.PolarisBaseEntity;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.entity.TaskEntity;
import org.apache.polaris.core.persistence.MetaStoreManagerFactory;
import org.apache.polaris.core.persistence.PolarisMetaStoreManager;
import org.apache.polaris.core.persistence.dao.entity.BaseResult;
import org.apache.polaris.core.persistence.dao.entity.EntityResult;
import org.apache.polaris.service.context.catalog.PolarisPrincipalHolder;
import org.apache.polaris.service.context.catalog.RealmContextHolder;
import org.apache.polaris.service.events.EventAttributes;
import org.apache.polaris.service.events.PolarisEvent;
import org.apache.polaris.service.events.PolarisEventDispatcher;
import org.apache.polaris.service.events.PolarisEventMetadata;
import org.apache.polaris.service.events.PolarisEventMetadataFactory;
import org.apache.polaris.service.events.PolarisEventType;
import org.apache.polaris.service.tracing.TracingFilter;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Given a list of registered {@link TaskHandler}s, execute tasks asynchronously in the realm of the
 * provided {@link CallContext}, each attempt with its own persistence session.
 */
@ApplicationScoped
public class TaskExecutorImpl implements TaskExecutor {
  private static final Logger LOGGER = LoggerFactory.getLogger(TaskExecutorImpl.class);
  private static final long TASK_RETRY_DELAY = 1000;
  private static final int MAX_ATTEMPTS = 3;

  private final Executor executor;
  private final Clock clock;
  private final MetaStoreManagerFactory metaStoreManagerFactory;
  private final TaskFileIOSupplier fileIOSupplier;
  private final RealmContextHolder realmContextHolder;
  private final PolarisPrincipalHolder polarisPrincipalHolder;
  private final PolarisPrincipal polarisPrincipal;
  private final List<TaskHandler> taskHandlers = new CopyOnWriteArrayList<>();
  private final Optional<TriConsumer<Long, Boolean, Throwable>> errorHandler;
  private final PolarisEventDispatcher polarisEventDispatcher;
  private final PolarisEventMetadataFactory eventMetadataFactory;
  @Nullable private final Tracer tracer;
  private final TaskHandlerConfiguration taskConfiguration;
  private final RealmConfigurationSource configurationSource;

  @SuppressWarnings("unused") // Required by CDI
  protected TaskExecutorImpl() {
    this(null, null, null, null, null, null, null, null, null, null, null, null, null);
  }

  @Inject
  public TaskExecutorImpl(
      @Identifier("task-executor") Executor executor,
      @Identifier("task-error-handler")
          Instance<TriConsumer<Long, Boolean, Throwable>> errorHandler,
      Clock clock,
      MetaStoreManagerFactory metaStoreManagerFactory,
      TaskFileIOSupplier fileIOSupplier,
      RealmContextHolder realmContextHolder,
      PolarisEventDispatcher polarisEventDispatcher,
      PolarisEventMetadataFactory eventMetadataFactory,
      @Nullable Tracer tracer,
      PolarisPrincipalHolder polarisPrincipalHolder,
      PolarisPrincipal polarisPrincipal,
      TaskHandlerConfiguration taskConfiguration,
      RealmConfigurationSource configurationSource) {
    this.executor = executor;
    this.clock = clock;
    this.metaStoreManagerFactory = metaStoreManagerFactory;
    this.fileIOSupplier = fileIOSupplier;
    this.realmContextHolder = realmContextHolder;
    this.polarisEventDispatcher = polarisEventDispatcher;
    this.eventMetadataFactory = eventMetadataFactory;
    this.tracer = tracer;
    this.polarisPrincipalHolder = polarisPrincipalHolder;
    this.polarisPrincipal = polarisPrincipal;
    this.taskConfiguration = taskConfiguration;
    this.configurationSource = configurationSource;

    if (errorHandler != null && errorHandler.isResolvable()) {
      this.errorHandler = Optional.of(errorHandler.get());
    } else {
      this.errorHandler = Optional.empty();
    }
  }

  @Startup
  public void init() {
    addTaskHandler(
        new TableCleanupTaskHandler(this, clock, metaStoreManagerFactory, fileIOSupplier));
    addTaskHandler(
        new ManifestFileCleanupTaskHandler(
            fileIOSupplier,
            Executors.newVirtualThreadPerTaskExecutor(),
            taskConfiguration.fileDeletionTimeout()));
    addTaskHandler(
        new BatchFileCleanupTaskHandler(
            fileIOSupplier,
            Executors.newVirtualThreadPerTaskExecutor(),
            taskConfiguration.fileDeletionTimeout()));
  }

  /**
   * Add a {@link TaskHandler}. {@link TaskEntity}s will be tested against the {@link
   * TaskHandler#canHandleTask(TaskEntity)} method and will be handled by the first handler that
   * responds true.
   */
  public void addTaskHandler(TaskHandler taskHandler) {
    taskHandlers.add(taskHandler);
  }

  /**
   * Register a {@link CallContext} for a specific task id. That task will be loaded and executed
   * asynchronously in the realm of the provided {@link CallContext}, each attempt with its own
   * persistence session.
   */
  @Override
  @SuppressWarnings("FutureReturnValueIgnored") // it _should_ be okay in this particular case
  public void addTaskHandlerContext(long taskEntityId, CallContext callContext) {
    errorHandler.ifPresent(h -> h.accept(taskEntityId, true, null));
    // Unfortunately CallContext is a request-scoped bean and must be cloned now,
    // because its usage inside the TaskExecutor thread pool will outlive its
    // lifespan, so the original CallContext will eventually be closed while
    // the task is still running.
    // Only the realm of the clone is used, each task attempt uses its own persistence session.
    // FIXME replace with context propagation?
    CallContext clone = callContext.copy();
    PolarisPrincipal principalClone =
        ImmutablePolarisPrincipal.builder().from(polarisPrincipal).build();

    // Capture the metadata now in order to capture the principal and request ID, if any.
    PolarisEventMetadata eventMetadata = eventMetadataFactory.create();
    tryHandleTask(taskEntityId, clone, principalClone, eventMetadata)
        .exceptionally(t -> {
          LOGGER.error("Task entity id {} was not handled", taskEntityId, t);
          return null;
        });
  }

  // A retry re-enters this code on a thread whose CDI context is cleared, so it must use only
  // what it is passed, never polarisPrincipal or another request-scoped field.
  @NonNull CompletableFuture<Void> tryHandleTask(
      long taskEntityId,
      CallContext callContext,
      PolarisPrincipal principal,
      PolarisEventMetadata eventMetadata) {
    CompletableFuture<Void> result = new CompletableFuture<>();
    runAttempt(result, taskEntityId, callContext, principal, eventMetadata, null, 1, executor);
    return result;
  }

  @SuppressWarnings("FutureReturnValueIgnored") // 'result' is what completes, not this chain
  private void runAttempt(
      CompletableFuture<Void> result,
      long taskEntityId,
      CallContext callContext,
      PolarisPrincipal principal,
      PolarisEventMetadata eventMetadata,
      Throwable previousError,
      int attempt,
      Executor attemptExecutor) {
    String realmId = callContext.getRealmContext().getRealmIdentifier();

    CompletableFuture.runAsync(
            () -> {
              handleTaskWithTracing(
                  realmId, taskEntityId, callContext, principal, eventMetadata, attempt);
              errorHandler.ifPresent(h -> h.accept(taskEntityId, false, null));
            },
            attemptExecutor)
        .whenComplete((ignored, t) -> {
          if (t == null) {
            result.complete(null);
            return;
          }
          try {
            if (previousError != null) {
              t.addSuppressed(previousError);
            }
            errorHandler.ifPresent(h -> h.accept(taskEntityId, false, t));
            if (!isRetryable(t)) {
              LOGGER.warn(
                  "Task entity id {} failed with a terminal error; not retrying in-process."
                      + " The task entity stays persisted (the same end state as exhausting"
                      + " retries).",
                  taskEntityId,
                  t);
              result.completeExceptionally(t);
              return;
            }
            LOGGER.warn("Failed to handle task entity id {}", taskEntityId, t);
            if (attempt >= MAX_ATTEMPTS) {
              result.completeExceptionally(t);
              return;
            }
            // The JDK's delay scheduler is one thread for the whole JVM, so it must only
            // hand the retry over to 'executor'. A rejected hand-off is thrown on that thread
            // and would be lost, so it is caught here.
            Executor retryExecutor =
                CompletableFuture.delayedExecutor(
                    TASK_RETRY_DELAY * (long) attempt,
                    TimeUnit.MILLISECONDS,
                    command -> {
                      try {
                        executor.execute(command);
                      } catch (RejectedExecutionException e) {
                        t.addSuppressed(e);
                        LOGGER.warn(
                            "The executor rejected the retry of task entity id {}",
                            taskEntityId,
                            e);
                        // Complete before calling the handler: an exception from it would be
                        // lost on this thread and 'result' would never complete.
                        result.completeExceptionally(t);
                        errorHandler.ifPresent(h -> h.accept(taskEntityId, false, e));
                      }
                    });
            runAttempt(
                result,
                taskEntityId,
                callContext,
                principal,
                eventMetadata,
                t,
                attempt + 1,
                retryExecutor);
          } catch (Throwable e) {
            // An exception cannot suppress itself, e.g. when the error handler rethrows 't'.
            if (e != t) {
              e.addSuppressed(t);
            }
            result.completeExceptionally(e);
          }
        });
  }

  /**
   * Determines whether a failed task attempt should be retried in-process. Most failures are
   * transient and worth retrying, but a {@link FileDeletionTimeoutException} means an object-store
   * deletion is stalled; retrying would only stack more (uncancellable) deletions onto the same
   * endpoint, so such failures are treated as terminal for the current execution.
   */
  static boolean isRetryable(Throwable t) {
    for (Throwable cause = t; cause != null; cause = cause.getCause()) {
      if (cause instanceof FileDeletionTimeoutException) {
        return false;
      }
    }
    return true;
  }

  protected void handleTask(
      long taskEntityId, CallContext ctx, PolarisEventMetadata eventMetadata, int attempt) {
    if (polarisEventDispatcher.hasListeners(PolarisEventType.BEFORE_ATTEMPT_TASK)) {
      polarisEventDispatcher.dispatch(
          new PolarisEvent(
              PolarisEventType.BEFORE_ATTEMPT_TASK,
              eventMetadataFactory.copy(eventMetadata),
              ImmutableAttributeMap.builder()
                  .put(EventAttributes.TASK_ENTITY_ID, taskEntityId)
                  .put(EventAttributes.TASK_ATTEMPT, attempt)
                  .build()));
    }

    boolean success = false;
    PolarisBaseEntity taskEntity = null;
    try {
      LOGGER.info("Handling task entity id {}", taskEntityId);
      // Each attempt uses its own persistence session. Only the realm is taken from the given
      // context: the session of the request that submitted the task must not be used beyond that
      // request, it may hold state for that request only.
      var realmContext = ctx.getRealmContext();
      var attemptContext =
          new PolarisCallContext(
              realmContext,
              metaStoreManagerFactory.getOrCreateSession(realmContext),
              configurationSource);
      PolarisMetaStoreManager metaStoreManager =
          metaStoreManagerFactory.getOrCreateMetaStoreManager(realmContext);
      EntityResult loadResult =
          metaStoreManager.loadEntity(attemptContext, 0L, taskEntityId, PolarisEntityType.TASK);
      if (loadResult.getReturnStatus() == BaseResult.ReturnStatus.ENTITY_NOT_FOUND) {
        // The task entity is gone, so an earlier attempt already handled it and dropped the
        // entity. A retry reaches this point when the handler completed but the subsequent
        // dropEntityIfExists failed and was rethrown (see below). There is no work left to do,
        // so report the attempt as successful.
        success = true;
        LOGGER
            .atInfo()
            .addKeyValue(StructuredLogKeys.TASK_ENTITY_ID, taskEntityId)
            .log("Task entity no longer exists; treating the task as already completed");
        return;
      }
      if (!loadResult.isSuccess()) {
        // Every other non-success status is a load failure, not evidence that the task is done.
        // EntityResult carries a null entity for all of them, so the status is what distinguishes
        // "already dropped" from "could not be read"; some, such as
        // TARGET_ENTITY_CONCURRENTLY_MODIFIED, are explicitly retryable. Fail the attempt so it is
        // retried instead of being recorded as a success and dropped.
        throw new IllegalStateException(
            String.format(
                "Failed to load task entity id %d: %s",
                taskEntityId, loadResult.getReturnStatus()));
      }
      taskEntity = loadResult.getEntity();
      if (!PolarisEntityType.TASK.equals(taskEntity.getType())) {
        throw new IllegalArgumentException("Provided taskId must be a task entity type");
      }
      TaskEntity task = TaskEntity.of(taskEntity);
      Optional<TaskHandler> handlerOpt =
          taskHandlers.stream().filter(th -> th.canHandleTask(task)).findFirst();
      if (handlerOpt.isEmpty()) {
        LOGGER
            .atWarn()
            .addKeyValue(StructuredLogKeys.TASK_ENTITY_ID, taskEntityId)
            .addKeyValue(StructuredLogKeys.TASK_TYPE, task.getTaskType())
            .log("Unable to find handler for task type");
        throw new TaskHandlerNotFoundException(
            "Unable to find handler for task type "
                + task.getTaskType()
                + " for task entity id "
                + taskEntityId);
      }
      TaskHandler handler = handlerOpt.get();
      // Normal return from handleTask means the task work completed successfully. Set success
      // before dropEntityIfExists so a later cleanup failure still reports TASK_SUCCESS=true
      // (the exception is rethrown for retry/logging, but the attempt is not a handler failure).
      handler.handleTask(task, attemptContext);
      success = true;
      LOGGER
          .atInfo()
          .addKeyValue(StructuredLogKeys.TASK_ENTITY_ID, taskEntityId)
          .addKeyValue(StructuredLogKeys.HANDLER_CLASS, handler.getClass())
          .log("Task successfully handled");
      metaStoreManager.dropEntityIfExists(attemptContext, null, taskEntity, Map.of(), false);
    } catch (TaskHandlerNotFoundException e) {
      // success stays false (never set true). Re-throw without the generic failure log below.
      throw e;
    } catch (Exception e) {
      // Do not force success=false: handleTask may already have completed (success=true) and the
      // failure may be from post-completion cleanup (e.g. dropEntityIfExists).
      if (!success) {
        LOGGER
            .atWarn()
            .addKeyValue(StructuredLogKeys.TASK_ENTITY_ID, taskEntityId)
            .addKeyValue(
                StructuredLogKeys.TASK_ENTITY_NAME, taskEntity != null ? taskEntity.getName() : "")
            .log("Unable to execute async task");
      }
      throw e;
    } finally {
      if (polarisEventDispatcher.hasListeners(PolarisEventType.AFTER_ATTEMPT_TASK)) {
        polarisEventDispatcher.dispatch(
            new PolarisEvent(
                PolarisEventType.AFTER_ATTEMPT_TASK,
                eventMetadataFactory.copy(eventMetadata),
                ImmutableAttributeMap.builder()
                    .put(EventAttributes.TASK_ENTITY_ID, taskEntityId)
                    .put(EventAttributes.TASK_ATTEMPT, attempt)
                    .put(EventAttributes.TASK_SUCCESS, success)
                    .build()));
      }
    }
  }

  @ActivateRequestContext
  protected void handleTaskWithTracing(
      String realmId,
      long taskEntityId,
      CallContext callContext,
      PolarisPrincipal principal,
      PolarisEventMetadata eventMetadata,
      int attempt) {
    // Note: each call to this method runs in a new CDI request context

    realmContextHolder.set(() -> realmId);
    // since this is now a different context we store clone of the principal in a holder object
    // which essentially reauthenticates the principal. PolarisPrincipal bean always looks for a
    // principal set in PolarisPrincipalHolder first and assumes that identity if set.
    polarisPrincipalHolder.set(principal);

    if (tracer == null) {
      handleTask(taskEntityId, callContext, eventMetadata, attempt);
    } else {
      Span span =
          tracer
              .spanBuilder("polaris.task")
              .setParent(Context.current())
              .setAttribute(
                  TracingFilter.REALM_ID_ATTRIBUTE,
                  callContext.getRealmContext().getRealmIdentifier())
              .setAttribute("polaris.task.entity.id", taskEntityId)
              .setAttribute("polaris.task.attempt", attempt)
              .startSpan();
      try (Scope ignored = span.makeCurrent()) {
        handleTask(taskEntityId, callContext, eventMetadata, attempt);
      } finally {
        span.end();
      }
    }
  }

  private static final class TaskHandlerNotFoundException extends RuntimeException {
    TaskHandlerNotFoundException(String message) {
      super(message);
    }
  }
}
