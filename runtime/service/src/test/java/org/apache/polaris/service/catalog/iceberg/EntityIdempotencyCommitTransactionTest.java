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
package org.apache.polaris.service.catalog.iceberg;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.polaris.core.persistence.MetaStoreManagerFactory;
import org.apache.polaris.service.TestServices;
import org.junit.jupiter.api.Test;

public class EntityIdempotencyCommitTransactionTest
    extends AbstractEntityIdempotencyCommitTransactionTest {

  @Override
  protected MetaStoreManagerFactory createMetaStoreManagerFactory(String realm) {
    return TestServices.builder().realmContext(() -> realm).build().metaStoreManagerFactory();
  }

  /**
   * The first request commits when the retry has already written the metadata of the first table,
   * so the retry finds the key on the second one. A NoSQL session does not see the key at that
   * point.
   */
  @Test
  void retryRecognizedAtTheSecondTableCleansUpOnce() {
    FirstRequest first = new FirstRequest(transaction(Change.SET_PROPERTIES, TABLE, OTHER_TABLE));
    List<String> deletedFiles = new ArrayList<>();
    AtomicBoolean committed = new AtomicBoolean();
    TestServices retry =
        withoutNewSessionsWhen(
                committed,
                withHookOnFirstMetadataWrite(
                    requestBuilder(),
                    () -> {
                      first.run();
                      committed.set(true);
                    },
                    deletedFiles))
            .build();

    try {
      commit(retry, first.request, KEY);
    } finally {
      assertThat(deletedFiles).hasSize(1);
    }

    first.assertRetryLeftNoTrace();
  }
}
