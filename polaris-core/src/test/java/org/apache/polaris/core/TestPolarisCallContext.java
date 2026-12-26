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
package org.apache.polaris.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import java.util.concurrent.atomic.AtomicInteger;
import org.apache.polaris.core.config.RealmConfigurationSource;
import org.apache.polaris.core.context.RealmContext;
import org.apache.polaris.core.persistence.BasePersistence;
import org.junit.jupiter.api.Test;

class TestPolarisCallContext {
  @Test
  void lazyPersistenceIsOpenedOnceAndSharedWithCopies() {
    BasePersistence persistence = mock(BasePersistence.class);
    AtomicInteger opens = new AtomicInteger();
    RealmContext realm = () -> "realm";
    var context =
        new PolarisCallContext(
            realm,
            () -> {
              opens.incrementAndGet();
              return persistence;
            },
            RealmConfigurationSource.EMPTY_CONFIG);

    assertThat(context.getRealmContext().getRealmIdentifier()).isEqualTo("realm");
    assertThat(opens).hasValue(0);
    assertThat(context.getMetaStore()).isSameAs(persistence);
    assertThat(context.copy().getMetaStore()).isSameAs(persistence);
    assertThat(opens).hasValue(1);
  }

  @Test
  void failedPersistenceInitializationIsNotRetried() {
    var failure = new IllegalStateException("failure");
    AtomicInteger opens = new AtomicInteger();
    var context =
        new PolarisCallContext(
            () -> "realm",
            () -> {
              opens.incrementAndGet();
              throw failure;
            },
            RealmConfigurationSource.EMPTY_CONFIG);

    assertThatThrownBy(context::getMetaStore).isSameAs(failure);
    assertThatThrownBy(context::getMetaStore).isSameAs(failure);
    assertThatThrownBy(context::copy).isSameAs(failure);
    assertThat(opens).hasValue(1);
  }

  @Test
  void failedPersistenceInitializationDoesNotWrapErrors() {
    var failure = new AssertionError("failure");
    AtomicInteger opens = new AtomicInteger();
    var context =
        new PolarisCallContext(
            () -> "realm",
            () -> {
              opens.incrementAndGet();
              throw failure;
            },
            RealmConfigurationSource.EMPTY_CONFIG);

    assertThatThrownBy(context::getMetaStore).isSameAs(failure);
    assertThatThrownBy(context::getMetaStore).isSameAs(failure);
    assertThat(opens).hasValue(1);
  }
}
