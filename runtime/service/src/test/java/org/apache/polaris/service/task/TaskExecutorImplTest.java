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

import static org.apache.polaris.service.task.TaskTestUtils.TASK_LOCATION;
import static org.apache.polaris.service.task.TaskTestUtils.addTaskLocation;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import jakarta.enterprise.inject.Instance;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.commons.lang3.function.TriConsumer;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.context.CallContext;
import org.apache.polaris.core.context.RealmContext;
import org.apache.polaris.core.entity.AsyncTaskType;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.entity.TaskEntity;
import org.apache.polaris.core.persistence.BasePersistence;
import org.apache.polaris.core.persistence.MetaStoreManagerFactory;
import org.apache.polaris.core.persistence.PolarisMetaStoreManager;
import org.apache.polaris.core.persistence.bootstrap.RootCredentialsSet;
import org.apache.polaris.core.persistence.cache.EntityCache;
import org.apache.polaris.core.persistence.dao.entity.BaseResult;
import org.apache.polaris.core.persistence.dao.entity.EntityResult;
import org.apache.polaris.core.persistence.dao.entity.PrincipalSecretsResult;
import org.apache.polaris.service.TestServices;
import org.apache.polaris.service.context.catalog.PolarisPrincipalHolder;
import org.apache.polaris.service.context.catalog.RealmContextHolder;
import org.apache.polaris.service.events.EventAttributes;
import org.apache.polaris.service.events.PolarisEvent;
import org.apache.polaris.service.events.PolarisEventMetadata;
import org.apache.polaris.service.events.PolarisEventType;
import org.apache.polaris.service.events.listeners.InMemoryEventCollector;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

/** Unit tests for TaskExecutorImpl */
public class TaskExecutorImplTest {

  private static TaskHandlerConfiguration taskHandlerConfiguration() {
    return new TaskHandlerConfiguration() {
      @Override
      public int maxConcurrentTasks() {
        return -1;
      }

      @Override
      public int maxQueuedTasks() {
        return -1;
      }

      @Override
      public Duration fileDeletionTimeout() {
        return Duration.ofHours(1);
      }
    };
  }

  @Test
  void testEventsAreEmitted() {
    String realm = "myrealm";
    RealmContext realmContext = () -> realm;

    TestServices testServices = TestServices.builder().realmContext(realmContext).build();

    InMemoryEventCollector testPolarisEventDispatcher =
        (InMemoryEventCollector) testServices.polarisEventDispatcher();

    PolarisMetaStoreManager metaStoreManager = testServices.metaStoreManager();

    PolarisCallContext polarisCallCtx = testServices.newCallContext();

    // This task doesn't have a type so it won't be handle-able by a real handler. We register a
    // test TaskHandler below that can handle any task.
    TaskEntity taskEntity =
        new TaskEntity.Builder()
            .setName("mytask")
            .setId(metaStoreManager.generateNewEntityId(polarisCallCtx).getId())
            .setCreateTimestamp(testServices.clock().millis())
            .build();
    metaStoreManager.createEntityIfNotExists(polarisCallCtx, null, taskEntity);

    int attempt = 1;

    TaskExecutorImpl executor =
        new TaskExecutorImpl(
            Runnable::run,
            null,
            testServices.clock(),
            testServices.metaStoreManagerFactory(),
            new TaskFileIOSupplier(
                testServices.fileIOFactory(), testServices.storageAccessConfigProvider()),
            new RealmContextHolder(),
            testServices.polarisEventDispatcher(),
            testServices.eventMetadataFactory(),
            null,
            new PolarisPrincipalHolder(),
            testServices.principal(),
            taskHandlerConfiguration(),
            testServices.configurationSource());

    executor.addTaskHandler(
        new TaskHandler() {
          @Override
          public boolean canHandleTask(TaskEntity task) {
            return true;
          }

          @Override
          public void handleTask(TaskEntity task, CallContext callContext) {
            PolarisEvent beforeTaskAttemptedEvent =
                testPolarisEventDispatcher.getLatest(PolarisEventType.BEFORE_ATTEMPT_TASK);
            Assertions.assertEquals(
                taskEntity.getId(),
                beforeTaskAttemptedEvent.attributes().getRequired(EventAttributes.TASK_ENTITY_ID));
            Assertions.assertEquals(
                attempt,
                beforeTaskAttemptedEvent.attributes().getRequired(EventAttributes.TASK_ATTEMPT));
          }
        });

    executor.handleTask(
        taskEntity.getId(),
        polarisCallCtx,
        PolarisEventMetadata.builder().realmId(realm).build(),
        attempt);

    PolarisEvent afterAttemptTaskEvent =
        testPolarisEventDispatcher.getLatest(PolarisEventType.AFTER_ATTEMPT_TASK);
    Assertions.assertEquals(
        taskEntity.getId(),
        afterAttemptTaskEvent.attributes().getRequired(EventAttributes.TASK_ENTITY_ID));
    Assertions.assertEquals(
        attempt, afterAttemptTaskEvent.attributes().getRequired(EventAttributes.TASK_ATTEMPT));
    Assertions.assertEquals(
        true, afterAttemptTaskEvent.attributes().getRequired(EventAttributes.TASK_SUCCESS));
  }

  @Test
  void taskAttemptUsesItsOwnPersistenceSession() {
    String realm = "myrealm";
    RealmContext realmContext = () -> realm;

    TestServices testServices = TestServices.builder().realmContext(realmContext).build();

    PolarisMetaStoreManager metaStoreManager = testServices.metaStoreManager();
    PolarisCallContext polarisCallCtx = testServices.newCallContext();

    TaskEntity taskEntity =
        new TaskEntity.Builder()
            .setName("session-task")
            .setId(metaStoreManager.generateNewEntityId(polarisCallCtx).getId())
            .setCreateTimestamp(testServices.clock().millis())
            .build();
    metaStoreManager.createEntityIfNotExists(polarisCallCtx, null, taskEntity);

    TaskExecutorImpl executor =
        new TaskExecutorImpl(
            Runnable::run,
            null,
            testServices.clock(),
            testServices.metaStoreManagerFactory(),
            new TaskFileIOSupplier(
                testServices.fileIOFactory(), testServices.storageAccessConfigProvider()),
            new RealmContextHolder(),
            testServices.polarisEventDispatcher(),
            testServices.eventMetadataFactory(),
            null,
            new PolarisPrincipalHolder(),
            testServices.principal(),
            taskHandlerConfiguration(),
            testServices.configurationSource());

    List<CallContext> handledContexts = new ArrayList<>();
    executor.addTaskHandler(
        new TaskHandler() {
          @Override
          public boolean canHandleTask(TaskEntity task) {
            return true;
          }

          @Override
          public void handleTask(TaskEntity task, CallContext callContext) {
            handledContexts.add(callContext);
          }
        });

    executor.addTaskHandlerContext(taskEntity.getId(), polarisCallCtx);

    assertThat(handledContexts)
        .singleElement()
        .satisfies(ctx -> {
          assertThat(ctx.getRealmContext().getRealmIdentifier()).isEqualTo(realm);
          assertThat(ctx.getPolarisCallContext().getMetaStore())
              .isNotNull()
              .isNotSameAs(polarisCallCtx.getMetaStore());
        });
  }

  @Test
  void handleTaskThrowsWhenNoHandlerFound() {
    String realm = "myrealm";
    RealmContext realmContext = () -> realm;

    TestServices testServices = TestServices.builder().realmContext(realmContext).build();

    PolarisMetaStoreManager metaStoreManager = testServices.metaStoreManager();
    PolarisCallContext polarisCallCtx = testServices.newCallContext();

    TaskEntity taskEntity =
        new TaskEntity.Builder()
            .setName("no-handler-task")
            .withTaskType(AsyncTaskType.MANIFEST_FILE_CLEANUP)
            .setId(metaStoreManager.generateNewEntityId(polarisCallCtx).getId())
            .setCreateTimestamp(testServices.clock().millis())
            .build();
    metaStoreManager.createEntityIfNotExists(polarisCallCtx, null, taskEntity);

    TaskExecutorImpl executor =
        new TaskExecutorImpl(
            Runnable::run,
            null,
            testServices.clock(),
            testServices.metaStoreManagerFactory(),
            new TaskFileIOSupplier(
                testServices.fileIOFactory(), testServices.storageAccessConfigProvider()),
            new RealmContextHolder(),
            testServices.polarisEventDispatcher(),
            testServices.eventMetadataFactory(),
            null,
            new PolarisPrincipalHolder(),
            testServices.principal(),
            taskHandlerConfiguration(),
            testServices.configurationSource());

    // No handlers registered
    assertThatThrownBy(() ->
            executor.handleTask(
                taskEntity.getId(),
                polarisCallCtx,
                PolarisEventMetadata.builder().realmId(realm).build(),
                1))
        .isInstanceOf(RuntimeException.class)
        .hasMessageContaining("Unable to find handler for task type")
        .hasMessageContaining(String.valueOf(taskEntity.getId()));
  }

  @Test
  void handleTaskThrowsWhenHandlerThrows() {
    String realm = "myrealm";
    RealmContext realmContext = () -> realm;

    TestServices testServices = TestServices.builder().realmContext(realmContext).build();

    InMemoryEventCollector testPolarisEventDispatcher =
        (InMemoryEventCollector) testServices.polarisEventDispatcher();

    PolarisMetaStoreManager metaStoreManager = testServices.metaStoreManager();
    PolarisCallContext polarisCallCtx = testServices.newCallContext();

    TaskEntity taskEntity =
        new TaskEntity.Builder()
            .setName("failing-task")
            .setId(metaStoreManager.generateNewEntityId(polarisCallCtx).getId())
            .setCreateTimestamp(testServices.clock().millis())
            .build();
    metaStoreManager.createEntityIfNotExists(polarisCallCtx, null, taskEntity);

    TaskExecutorImpl executor =
        new TaskExecutorImpl(
            Runnable::run,
            null,
            testServices.clock(),
            testServices.metaStoreManagerFactory(),
            new TaskFileIOSupplier(
                testServices.fileIOFactory(), testServices.storageAccessConfigProvider()),
            new RealmContextHolder(),
            testServices.polarisEventDispatcher(),
            testServices.eventMetadataFactory(),
            null,
            new PolarisPrincipalHolder(),
            testServices.principal(),
            taskHandlerConfiguration(),
            testServices.configurationSource());

    executor.addTaskHandler(
        new TaskHandler() {
          @Override
          public boolean canHandleTask(TaskEntity task) {
            return true;
          }

          @Override
          public void handleTask(TaskEntity task, CallContext callContext) {
            throw new RuntimeException("simulate transient failure");
          }
        });

    assertThatThrownBy(() ->
            executor.handleTask(
                taskEntity.getId(),
                polarisCallCtx,
                PolarisEventMetadata.builder().realmId(realm).build(),
                1))
        .isInstanceOf(RuntimeException.class)
        .hasMessageContaining("simulate transient failure");

    // Event should have been emitted with TASK_SUCCESS=false even though we threw
    PolarisEvent afterEvent =
        testPolarisEventDispatcher.getLatest(PolarisEventType.AFTER_ATTEMPT_TASK);
    assertThat(afterEvent.attributes().getRequired(EventAttributes.TASK_SUCCESS)).isEqualTo(false);
  }

  @Test
  void handleTaskIsANoOpWhenTaskEntityNoLongerExists() {
    String realm = "myrealm";
    RealmContext realmContext = () -> realm;

    TestServices testServices = TestServices.builder().realmContext(realmContext).build();

    InMemoryEventCollector testPolarisEventDispatcher =
        (InMemoryEventCollector) testServices.polarisEventDispatcher();

    PolarisMetaStoreManager metaStoreManager = testServices.metaStoreManager();
    PolarisCallContext polarisCallCtx = testServices.newCallContext();

    // Reserve an id but never persist the entity, reproducing a retry that runs after an earlier
    // attempt already handled the task and dropped its entity.
    long droppedTaskId = metaStoreManager.generateNewEntityId(polarisCallCtx).getId();

    AtomicInteger handlerCalls = new AtomicInteger(0);

    TaskExecutorImpl executor =
        new TaskExecutorImpl(
            Runnable::run,
            null,
            testServices.clock(),
            testServices.metaStoreManagerFactory(),
            new TaskFileIOSupplier(
                testServices.fileIOFactory(), testServices.storageAccessConfigProvider()),
            new RealmContextHolder(),
            testServices.polarisEventDispatcher(),
            testServices.eventMetadataFactory(),
            null,
            new PolarisPrincipalHolder(),
            testServices.principal(),
            taskHandlerConfiguration(),
            testServices.configurationSource());

    executor.addTaskHandler(
        new TaskHandler() {
          @Override
          public boolean canHandleTask(TaskEntity task) {
            return true;
          }

          @Override
          public void handleTask(TaskEntity task, CallContext callContext) {
            handlerCalls.incrementAndGet();
          }
        });

    assertThatCode(() ->
            executor.handleTask(
                droppedTaskId,
                polarisCallCtx,
                PolarisEventMetadata.builder().realmId(realm).build(),
                2))
        .doesNotThrowAnyException();

    assertThat(handlerCalls.get()).isZero();

    PolarisEvent afterEvent =
        testPolarisEventDispatcher.getLatest(PolarisEventType.AFTER_ATTEMPT_TASK);
    assertThat(afterEvent.attributes().getRequired(EventAttributes.TASK_ENTITY_ID))
        .isEqualTo(droppedTaskId);
    assertThat(afterEvent.attributes().getRequired(EventAttributes.TASK_SUCCESS)).isEqualTo(true);
  }

  @Test
  void handleTaskFailsTheAttemptWhenLoadingTheTaskEntityFails() {
    String realm = "myrealm";
    RealmContext realmContext = () -> realm;

    TestServices testServices = TestServices.builder().realmContext(realmContext).build();

    InMemoryEventCollector testPolarisEventDispatcher =
        (InMemoryEventCollector) testServices.polarisEventDispatcher();

    PolarisMetaStoreManager metaStoreManager = testServices.metaStoreManager();
    PolarisCallContext polarisCallCtx = testServices.newCallContext();

    TaskEntity taskEntity =
        new TaskEntity.Builder()
            .setName("unreadable-task")
            .setId(metaStoreManager.generateNewEntityId(polarisCallCtx).getId())
            .setCreateTimestamp(testServices.clock().millis())
            .build();
    metaStoreManager.createEntityIfNotExists(polarisCallCtx, null, taskEntity);

    // The entity exists; the load fails for a reason other than "not found". EntityResult reports
    // every non-success status with a null entity, so only the status separates this case from an
    // entity an earlier attempt already dropped.
    PolarisMetaStoreManager failingMetaStoreManager = Mockito.spy(metaStoreManager);
    Mockito.doReturn(new EntityResult(BaseResult.ReturnStatus.UNEXPECTED_ERROR_SIGNALED, null))
        .when(failingMetaStoreManager)
        .loadEntity(Mockito.any(), Mockito.anyLong(), Mockito.anyLong(), Mockito.any());

    MetaStoreManagerFactory delegate = testServices.metaStoreManagerFactory();
    MetaStoreManagerFactory failingFactory =
        new MetaStoreManagerFactory() {
          @Override
          public PolarisMetaStoreManager getOrCreateMetaStoreManager(RealmContext realmContext) {
            return failingMetaStoreManager;
          }

          @Override
          public BasePersistence getOrCreateSession(RealmContext realmContext) {
            return delegate.getOrCreateSession(realmContext);
          }

          @Override
          public EntityCache getOrCreateEntityCache(
              RealmContext realmContext, RealmConfig realmConfig) {
            return delegate.getOrCreateEntityCache(realmContext, realmConfig);
          }

          @Override
          public Map<String, PrincipalSecretsResult> bootstrapRealms(
              Iterable<String> realms, RootCredentialsSet rootCredentialsSet) {
            return delegate.bootstrapRealms(realms, rootCredentialsSet);
          }

          @Override
          public Map<String, BaseResult> purgeRealms(Iterable<String> realms) {
            return delegate.purgeRealms(realms);
          }
        };

    AtomicInteger handlerCalls = new AtomicInteger(0);

    TaskExecutorImpl executor =
        new TaskExecutorImpl(
            Runnable::run,
            null,
            testServices.clock(),
            failingFactory,
            new TaskFileIOSupplier(
                testServices.fileIOFactory(), testServices.storageAccessConfigProvider()),
            new RealmContextHolder(),
            testServices.polarisEventDispatcher(),
            testServices.eventMetadataFactory(),
            null,
            new PolarisPrincipalHolder(),
            testServices.principal(),
            taskHandlerConfiguration(),
            testServices.configurationSource());

    executor.addTaskHandler(
        new TaskHandler() {
          @Override
          public boolean canHandleTask(TaskEntity task) {
            return true;
          }

          @Override
          public void handleTask(TaskEntity task, CallContext callContext) {
            handlerCalls.incrementAndGet();
          }
        });

    assertThatThrownBy(() ->
            executor.handleTask(
                taskEntity.getId(),
                polarisCallCtx,
                PolarisEventMetadata.builder().realmId(realm).build(),
                2))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("UNEXPECTED_ERROR_SIGNALED");

    assertThat(handlerCalls.get()).isZero();

    // The attempt must be reported as a failure so the retry logic runs again, rather than as a
    // success that silently abandons a task whose entity is still present.
    PolarisEvent afterEvent =
        testPolarisEventDispatcher.getLatest(PolarisEventType.AFTER_ATTEMPT_TASK);
    assertThat(afterEvent.attributes().getRequired(EventAttributes.TASK_ENTITY_ID))
        .isEqualTo(taskEntity.getId());
    assertThat(afterEvent.attributes().getRequired(EventAttributes.TASK_SUCCESS)).isEqualTo(false);
  }

  @Test
  void failedBatchCleanupCanBeRetriedManually() throws IOException {
    String realm = "myrealm";
    TestServices services = TestServices.builder().realmContext(() -> realm).build();
    PolarisCallContext context = services.newCallContext();
    PolarisMetaStoreManager store = services.metaStoreManager();
    AtomicBoolean failDeletion = new AtomicBoolean(true);
    InMemoryFileIO fileIO =
        new InMemoryFileIO() {
          @Override
          public void deleteFile(String path) {
            if (failDeletion.get()) {
              throw new IllegalStateException("delete failed");
            }
            super.deleteFile(path);
          }

          @Override
          public void close() {
            // Keep the files available across task attempts.
          }
        };
    String file = TASK_LOCATION + UUID.randomUUID() + ".metadata.json";
    fileIO.newOutputFile(file).create().close();
    TaskFileIOSupplier supplier = Mockito.mock(TaskFileIOSupplier.class);
    Mockito.when(supplier.apply(Mockito.any(), Mockito.any())).thenReturn(fileIO);
    TaskEntity task =
        new TaskEntity.Builder()
            .setName("batch-cleanup-task")
            .setId(store.generateNewEntityId(context).getId())
            .setCreateTimestamp(services.clock().millis())
            .withTaskType(AsyncTaskType.BATCH_FILE_CLEANUP)
            .withData(
                new BatchFileCleanupTaskHandler.BatchFileCleanupTask(
                    TableIdentifier.of("db", "table"),
                    List.of(file),
                    BatchFileCleanupTaskHandler.BatchFileType.TABLE_METADATA))
            .build();
    assertThat(store.createEntityIfNotExists(context, null, addTaskLocation(task)).isSuccess())
        .isTrue();
    InMemoryEventCollector events = (InMemoryEventCollector) services.polarisEventDispatcher();
    PolarisEventMetadata metadata = PolarisEventMetadata.builder().realmId(realm).build();

    try (var deletionExecutor = Executors.newSingleThreadExecutor()) {
      TaskExecutorImpl executor =
          new TaskExecutorImpl(
              Runnable::run,
              null,
              services.clock(),
              services.metaStoreManagerFactory(),
              supplier,
              new RealmContextHolder(),
              services.polarisEventDispatcher(),
              services.eventMetadataFactory(),
              null,
              new PolarisPrincipalHolder(),
              services.principal(),
              taskHandlerConfiguration(),
              services.configurationSource());
      executor.addTaskHandler(
          new BatchFileCleanupTaskHandler(supplier, deletionExecutor, Duration.ofMinutes(5)));

      assertThatThrownBy(() -> executor.handleTask(task.getId(), context, metadata, 1))
          .hasRootCauseInstanceOf(IllegalStateException.class)
          .hasRootCauseMessage("delete failed");
      assertThat(TaskUtils.exists(file, fileIO)).isTrue();
      assertThat(store.loadEntity(context, 0L, task.getId(), PolarisEntityType.TASK).getEntity())
          .isNotNull();
      assertThat(
              events
                  .getLatest(PolarisEventType.AFTER_ATTEMPT_TASK)
                  .attributes()
                  .getRequired(EventAttributes.TASK_SUCCESS))
          .isFalse();

      failDeletion.set(false);
      executor.handleTask(task.getId(), context, metadata, 2);

      assertThat(TaskUtils.exists(file, fileIO)).isFalse();
      assertThat(store.loadEntity(context, 0L, task.getId(), PolarisEntityType.TASK).getEntity())
          .isNull();
      assertThat(
              events
                  .getLatest(PolarisEventType.AFTER_ATTEMPT_TASK)
                  .attributes()
                  .getRequired(EventAttributes.TASK_SUCCESS))
          .isTrue();
    }
  }

  @Test
  void asyncRetryIsTriggeredWhenHandlerThrows() throws InterruptedException {
    String realm = "myrealm";
    RealmContext realmContext = () -> realm;

    TestServices testServices = TestServices.builder().realmContext(realmContext).build();

    PolarisMetaStoreManager metaStoreManager = testServices.metaStoreManager();
    PolarisCallContext polarisCallCtx = testServices.newCallContext();

    TaskEntity taskEntity =
        new TaskEntity.Builder()
            .setName("retry-task")
            .setId(metaStoreManager.generateNewEntityId(polarisCallCtx).getId())
            .setCreateTimestamp(testServices.clock().millis())
            .build();
    metaStoreManager.createEntityIfNotExists(polarisCallCtx, null, taskEntity);

    AtomicInteger handlerCalls = new AtomicInteger(0);

    TaskExecutorImpl executor =
        new TaskExecutorImpl(
            Runnable::run,
            null,
            testServices.clock(),
            testServices.metaStoreManagerFactory(),
            new TaskFileIOSupplier(
                testServices.fileIOFactory(), testServices.storageAccessConfigProvider()),
            new RealmContextHolder(),
            testServices.polarisEventDispatcher(),
            testServices.eventMetadataFactory(),
            null,
            new PolarisPrincipalHolder(),
            testServices.principal(),
            taskHandlerConfiguration(),
            testServices.configurationSource());

    executor.addTaskHandler(
        new TaskHandler() {
          @Override
          public boolean canHandleTask(TaskEntity task) {
            return true;
          }

          @Override
          public void handleTask(TaskEntity task, CallContext callContext) {
            int call = handlerCalls.incrementAndGet();
            // Fail first 2 attempts (transient), succeed on 3rd
            if (call < 3) {
              throw new RuntimeException("transient failure " + call);
            }
          }
        });

    // This starts the async processing. With Runnable::run the first handleTask runs
    // synchronously in the current thread (so handler is called immediately), throws
    // -> the exception path is taken, which is what we verify.
    executor.addTaskHandlerContext(taskEntity.getId(), polarisCallCtx);

    // We verify at least the first call happened (throw leads to exception path).
    assertThat(handlerCalls.get()).isGreaterThanOrEqualTo(1);
  }

  @Test
  @SuppressWarnings("unchecked")
  void rejectedRetryHandOffIsReportedToErrorHandler() throws Exception {
    String realm = "myrealm";
    RealmContext realmContext = () -> realm;

    TestServices testServices = TestServices.builder().realmContext(realmContext).build();

    PolarisMetaStoreManager metaStoreManager = testServices.metaStoreManager();
    PolarisCallContext polarisCallCtx = testServices.newCallContext();

    TaskEntity taskEntity =
        new TaskEntity.Builder()
            .setName("rejected-retry-task")
            .setId(metaStoreManager.generateNewEntityId(polarisCallCtx).getId())
            .setCreateTimestamp(testServices.clock().millis())
            .build();
    metaStoreManager.createEntityIfNotExists(polarisCallCtx, null, taskEntity);

    // Accepts the first submit (the first attempt) and rejects every later one, like a bounded
    // executor whose queue is full by the time the retry is submitted.
    AtomicInteger submits = new AtomicInteger(0);
    Executor rejectingAfterFirstSubmit =
        command -> {
          if (submits.incrementAndGet() > 1) {
            throw new RejectedExecutionException("queue is full");
          }
          command.run();
        };

    CountDownLatch rejectionReported = new CountDownLatch(1);
    TriConsumer<Long, Boolean, Throwable> errorHandler =
        (taskId, started, error) -> {
          if (error != null
              && ExceptionUtils.throwableOfType(error, RejectedExecutionException.class) != null) {
            rejectionReported.countDown();
          }
        };
    Instance<TriConsumer<Long, Boolean, Throwable>> errorHandlerInstance =
        Mockito.mock(Instance.class);
    Mockito.when(errorHandlerInstance.isResolvable()).thenReturn(true);
    Mockito.when(errorHandlerInstance.get()).thenReturn(errorHandler);

    TaskExecutorImpl executor =
        new TaskExecutorImpl(
            rejectingAfterFirstSubmit,
            errorHandlerInstance,
            testServices.clock(),
            testServices.metaStoreManagerFactory(),
            new TaskFileIOSupplier(
                testServices.fileIOFactory(), testServices.storageAccessConfigProvider()),
            new RealmContextHolder(),
            testServices.polarisEventDispatcher(),
            testServices.eventMetadataFactory(),
            null,
            new PolarisPrincipalHolder(),
            testServices.principal(),
            taskHandlerConfiguration(),
            testServices.configurationSource());

    executor.addTaskHandler(
        new TaskHandler() {
          @Override
          public boolean canHandleTask(TaskEntity task) {
            return true;
          }

          @Override
          public void handleTask(TaskEntity task, CallContext callContext) {
            throw new RuntimeException("transient failure");
          }
        });

    // The first attempt runs inline and fails. The retry is scheduled after TASK_RETRY_DELAY
    // (1s) and is then rejected by the executor.
    CompletableFuture<Void> result =
        executor.tryHandleTask(
            taskEntity.getId(),
            polarisCallCtx.copy(),
            testServices.principal(),
            testServices.eventMetadataFactory().create());

    assertThat(rejectionReported.await(5, TimeUnit.SECONDS))
        .as("the rejected retry must be reported to the error handler, not silently lost")
        .isTrue();

    // The task's own failure is the primary failure of the result; the rejected retry is attached
    // to it as a suppressed exception.
    Throwable failure = result.handle((ignored, error) -> error).get(5, TimeUnit.SECONDS);
    assertThat(ExceptionUtils.getRootCause(failure)).hasMessage("transient failure");
    assertThat(failure.getSuppressed()).anyMatch(RejectedExecutionException.class::isInstance);
  }

  @Test
  @SuppressWarnings("unchecked")
  void errorHandlerThrowingOnRejectedRetryStillCompletesTheResult() throws Exception {
    String realm = "myrealm";
    RealmContext realmContext = () -> realm;

    TestServices testServices = TestServices.builder().realmContext(realmContext).build();

    PolarisMetaStoreManager metaStoreManager = testServices.metaStoreManager();
    PolarisCallContext polarisCallCtx = testServices.newCallContext();

    TaskEntity taskEntity =
        new TaskEntity.Builder()
            .setName("throwing-handler-rejected-retry-task")
            .setId(metaStoreManager.generateNewEntityId(polarisCallCtx).getId())
            .setCreateTimestamp(testServices.clock().millis())
            .build();
    metaStoreManager.createEntityIfNotExists(polarisCallCtx, null, taskEntity);

    // Accepts the first submit (the first attempt) and rejects every later one, like a bounded
    // executor whose queue is full by the time the retry is submitted.
    AtomicInteger submits = new AtomicInteger(0);
    Executor rejectingAfterFirstSubmit =
        command -> {
          if (submits.incrementAndGet() > 1) {
            throw new RejectedExecutionException("queue is full");
          }
          command.run();
        };

    CountDownLatch handlerCalledForRejection = new CountDownLatch(1);
    TriConsumer<Long, Boolean, Throwable> errorHandler =
        (taskId, started, error) -> {
          if (error != null
              && ExceptionUtils.throwableOfType(error, RejectedExecutionException.class) != null) {
            handlerCalledForRejection.countDown();
            throw new IllegalStateException("error handler failed");
          }
        };
    Instance<TriConsumer<Long, Boolean, Throwable>> errorHandlerInstance =
        Mockito.mock(Instance.class);
    Mockito.when(errorHandlerInstance.isResolvable()).thenReturn(true);
    Mockito.when(errorHandlerInstance.get()).thenReturn(errorHandler);

    TaskExecutorImpl executor =
        new TaskExecutorImpl(
            rejectingAfterFirstSubmit,
            errorHandlerInstance,
            testServices.clock(),
            testServices.metaStoreManagerFactory(),
            new TaskFileIOSupplier(
                testServices.fileIOFactory(), testServices.storageAccessConfigProvider()),
            new RealmContextHolder(),
            testServices.polarisEventDispatcher(),
            testServices.eventMetadataFactory(),
            null,
            new PolarisPrincipalHolder(),
            testServices.principal(),
            taskHandlerConfiguration(),
            testServices.configurationSource());

    executor.addTaskHandler(
        new TaskHandler() {
          @Override
          public boolean canHandleTask(TaskEntity task) {
            return true;
          }

          @Override
          public void handleTask(TaskEntity task, CallContext callContext) {
            throw new RuntimeException("transient failure");
          }
        });

    // The first attempt runs inline and fails. The retry is scheduled after TASK_RETRY_DELAY
    // (1s) and is then rejected by the executor.
    CompletableFuture<Void> result =
        executor.tryHandleTask(
            taskEntity.getId(),
            polarisCallCtx.copy(),
            testServices.principal(),
            testServices.eventMetadataFactory().create());

    assertThat(handlerCalledForRejection.await(5, TimeUnit.SECONDS)).isTrue();

    // The handler throws on the delay-scheduler thread, so the result must still be completed.
    Throwable failure = result.handle((ignored, error) -> error).get(5, TimeUnit.SECONDS);
    assertThat(ExceptionUtils.getRootCause(failure)).hasMessage("transient failure");
    assertThat(failure.getSuppressed()).anyMatch(RejectedExecutionException.class::isInstance);
  }

  @Test
  @SuppressWarnings("unchecked")
  void errorHandlerRethrowingTheFailureStillCompletesTheResult() throws Exception {
    String realm = "myrealm";
    RealmContext realmContext = () -> realm;

    TestServices testServices = TestServices.builder().realmContext(realmContext).build();

    PolarisMetaStoreManager metaStoreManager = testServices.metaStoreManager();
    PolarisCallContext polarisCallCtx = testServices.newCallContext();

    TaskEntity taskEntity =
        new TaskEntity.Builder()
            .setName("rethrowing-handler-task")
            .setId(metaStoreManager.generateNewEntityId(polarisCallCtx).getId())
            .setCreateTimestamp(testServices.clock().millis())
            .build();
    metaStoreManager.createEntityIfNotExists(polarisCallCtx, null, taskEntity);

    // An error handler that rethrows the very exception it was given.
    TriConsumer<Long, Boolean, Throwable> errorHandler =
        (taskId, started, error) -> {
          if (error != null) {
            throw (RuntimeException) error;
          }
        };
    Instance<TriConsumer<Long, Boolean, Throwable>> errorHandlerInstance =
        Mockito.mock(Instance.class);
    Mockito.when(errorHandlerInstance.isResolvable()).thenReturn(true);
    Mockito.when(errorHandlerInstance.get()).thenReturn(errorHandler);

    TaskExecutorImpl executor =
        new TaskExecutorImpl(
            Runnable::run,
            errorHandlerInstance,
            testServices.clock(),
            testServices.metaStoreManagerFactory(),
            new TaskFileIOSupplier(
                testServices.fileIOFactory(), testServices.storageAccessConfigProvider()),
            new RealmContextHolder(),
            testServices.polarisEventDispatcher(),
            testServices.eventMetadataFactory(),
            null,
            new PolarisPrincipalHolder(),
            testServices.principal(),
            taskHandlerConfiguration(),
            testServices.configurationSource());

    executor.addTaskHandler(
        new TaskHandler() {
          @Override
          public boolean canHandleTask(TaskEntity task) {
            return true;
          }

          @Override
          public void handleTask(TaskEntity task, CallContext callContext) {
            throw new RuntimeException("transient failure");
          }
        });

    CompletableFuture<Void> result =
        executor.tryHandleTask(
            taskEntity.getId(),
            polarisCallCtx.copy(),
            testServices.principal(),
            testServices.eventMetadataFactory().create());

    // Adding an exception as suppressed to itself is not allowed, so a handler that rethrows the
    // failure must not leave the result incomplete.
    Throwable failure = result.handle((ignored, error) -> error).get(5, TimeUnit.SECONDS);
    assertThat(failure).isNotNull();
    assertThat(ExceptionUtils.getRootCause(failure)).hasMessage("transient failure");
  }

  @Test
  @SuppressWarnings("unchecked")
  void failedAttemptsAreHandledOnTheTaskExecutorNotOnTheSharedDelayScheduler() throws Exception {
    String realm = "myrealm";
    RealmContext realmContext = () -> realm;

    TestServices testServices = TestServices.builder().realmContext(realmContext).build();

    PolarisMetaStoreManager metaStoreManager = testServices.metaStoreManager();
    PolarisCallContext polarisCallCtx = testServices.newCallContext();

    TaskEntity taskEntity =
        new TaskEntity.Builder()
            .setName("retry-thread-task")
            .setId(metaStoreManager.generateNewEntityId(polarisCallCtx).getId())
            .setCreateTimestamp(testServices.clock().millis())
            .build();
    metaStoreManager.createEntityIfNotExists(polarisCallCtx, null, taskEntity);

    AtomicInteger threadCounter = new AtomicInteger();
    ExecutorService taskPool =
        Executors.newFixedThreadPool(
            2,
            runnable -> {
              Thread thread =
                  new Thread(runnable, "test-task-executor-" + threadCounter.incrementAndGet());
              thread.setDaemon(true);
              return thread;
            });
    try {
      List<String> reportingThreads = new CopyOnWriteArrayList<>();
      TriConsumer<Long, Boolean, Throwable> errorHandler =
          (taskId, started, error) -> {
            if (error != null) {
              reportingThreads.add(Thread.currentThread().getName());
            }
          };
      Instance<TriConsumer<Long, Boolean, Throwable>> errorHandlerInstance =
          Mockito.mock(Instance.class);
      Mockito.when(errorHandlerInstance.isResolvable()).thenReturn(true);
      Mockito.when(errorHandlerInstance.get()).thenReturn(errorHandler);

      TaskExecutorImpl executor =
          new TaskExecutorImpl(
              taskPool,
              errorHandlerInstance,
              testServices.clock(),
              testServices.metaStoreManagerFactory(),
              new TaskFileIOSupplier(
                  testServices.fileIOFactory(), testServices.storageAccessConfigProvider()),
              new RealmContextHolder(),
              testServices.polarisEventDispatcher(),
              testServices.eventMetadataFactory(),
              null,
              new PolarisPrincipalHolder(),
              testServices.principal(),
              taskHandlerConfiguration(),
              testServices.configurationSource());

      // The first attempt waits until tryHandleTask has returned. Otherwise it could fail before
      // the failure callback is attached, and that callback would then run on the calling thread.
      CountDownLatch handedBack = new CountDownLatch(1);
      executor.addTaskHandler(
          new TaskHandler() {
            @Override
            public boolean canHandleTask(TaskEntity task) {
              return true;
            }

            @Override
            public void handleTask(TaskEntity task, CallContext callContext) {
              try {
                handedBack.await(5, TimeUnit.SECONDS);
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              }
              throw new RuntimeException("transient failure");
            }
          });

      CompletableFuture<Void> result =
          executor.tryHandleTask(
              taskEntity.getId(),
              polarisCallCtx.copy(),
              testServices.principal(),
              testServices.eventMetadataFactory().create());
      handedBack.countDown();

      // All 3 attempts fail, with a delay of 1s and then 2s between them.
      result.handle((ignored, error) -> error).get(30, TimeUnit.SECONDS);

      // The JDK's delay scheduler is one thread for the whole JVM and also drives every other
      // delayed future, so the error handler must never run there.
      assertThat(reportingThreads)
          .hasSize(3)
          .allSatisfy(name -> assertThat(name).startsWith("test-task-executor-"));
    } finally {
      taskPool.shutdownNow();
    }
  }

  @Test
  void fileDeletionTimeoutIsTerminalAndNotRetried() {
    // Ordinary failures are retried; a stalled-deletion timeout is terminal for the current
    // execution so it is not retried in-process against the still-stalled endpoint.
    assertThat(TaskExecutorImpl.isRetryable(new RuntimeException("transient"))).isTrue();
    assertThat(
            TaskExecutorImpl.isRetryable(
                new FileDeletionTimeoutException("timed out", new TimeoutException())))
        .isFalse();
    // The timeout may be wrapped by the CompletableFuture machinery before reaching the retry path.
    assertThat(
            TaskExecutorImpl.isRetryable(
                new CompletionException(
                    new FileDeletionTimeoutException("timed out", new TimeoutException()))))
        .isFalse();
  }
}
