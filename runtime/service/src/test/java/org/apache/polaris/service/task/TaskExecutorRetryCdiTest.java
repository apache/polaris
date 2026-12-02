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

import static org.assertj.core.api.Assertions.assertThat;

import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.smallrye.common.annotation.Identifier;
import jakarta.inject.Inject;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import org.apache.polaris.core.auth.PolarisPrincipal;
import org.apache.polaris.core.collection.ImmutableAttributeMap;
import org.apache.polaris.core.context.CallContext;
import org.apache.polaris.core.context.RealmContext;
import org.apache.polaris.core.entity.TaskEntity;
import org.apache.polaris.core.persistence.MetaStoreManagerFactory;
import org.apache.polaris.core.persistence.PolarisMetaStoreManager;
import org.apache.polaris.core.persistence.dao.entity.EntityResult;
import org.apache.polaris.service.Profiles;
import org.apache.polaris.service.context.RealmContextConfiguration;
import org.apache.polaris.service.context.catalog.PolarisPrincipalHolder;
import org.apache.polaris.service.context.catalog.RealmContextHolder;
import org.apache.polaris.service.events.EventAttributes;
import org.apache.polaris.service.events.PolarisEventType;
import org.apache.polaris.service.events.listeners.TestPolarisEventListener;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

/**
 * Covers the retry path of {@link TaskExecutorImpl} through the real CDI container. {@link
 * TaskExecutorImplTest} constructs the task executor directly, so the principal it holds there is
 * an ordinary instance rather than a request-scoped client proxy, and its retries never resolve
 * anything through CDI.
 */
@QuarkusTest
@TestProfile(Profiles.DefaultProfile.class)
public class TaskExecutorRetryCdiTest {

  @Inject TaskExecutorImpl taskExecutor;
  @Inject RealmContextHolder realmContextHolder;
  @Inject PolarisPrincipalHolder polarisPrincipalHolder;
  @Inject RealmContextConfiguration realmContextConfiguration;
  @Inject MetaStoreManagerFactory metaStoreManagerFactory;
  @Inject CallContext callContext;

  @Inject
  @Identifier("test")
  TestPolarisEventListener eventListener;

  @Test
  public void everyAttemptOfAFailingTaskIsExecuted() {
    String realm = realmContextConfiguration.realms().getFirst();
    RealmContext realmContext = () -> realm;
    realmContextHolder.set(realmContext);
    polarisPrincipalHolder.set(
        PolarisPrincipal.of(
            "task-retry-principal", ImmutableAttributeMap.builder().build(), Set.of()));
    eventListener.clear();

    PolarisMetaStoreManager metaStoreManager =
        metaStoreManagerFactory.getOrCreateMetaStoreManager(realmContext);

    // A task entity carrying no task type makes every attempt fail while the handlers are matched
    // against it. What the attempts fail on does not matter here, only how many of them run.
    TaskEntity taskEntity =
        new TaskEntity.Builder()
            .setName("cdi-retry-task")
            .setId(
                metaStoreManager.generateNewEntityId(callContext.getPolarisCallContext()).getId())
            .setCreateTimestamp(System.currentTimeMillis())
            .build();
    EntityResult created =
        metaStoreManager.createEntityIfNotExists(
            callContext.getPolarisCallContext(), null, taskEntity);
    assertThat(created.isSuccess())
        .describedAs("task entity create: %s", created.getReturnStatus())
        .isTrue();

    try {
      taskExecutor.addTaskHandlerContext(taskEntity.getId(), callContext);

      // Each attempt reports itself when it completes, so the last one recorded is the highest
      // attempt that ran.
      Awaitility.await()
          .atMost(Duration.ofSeconds(30))
          .untilAsserted(() -> {
            assertThat(eventListener.hasEvent(PolarisEventType.AFTER_ATTEMPT_TASK)).isTrue();
            assertThat(
                    eventListener
                        .getLatest(PolarisEventType.AFTER_ATTEMPT_TASK)
                        .attributes()
                        .getRequired(EventAttributes.TASK_ATTEMPT))
                .isEqualTo(3);
          });
    } finally {
      // A task that exhausts its attempts stays persisted, and this profile's store is shared
      // with the other tests running in the same application.
      metaStoreManager.dropEntityIfExists(
          callContext.getPolarisCallContext(), null, taskEntity, Map.of(), false);
    }
  }
}
