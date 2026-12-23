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

import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import io.quarkus.test.junit.mockito.InjectSpy;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.polaris.core.persistence.bootstrap.RootCredentialsSet;
import org.apache.polaris.persistence.nosql.api.backend.Backend;
import org.apache.polaris.persistence.nosql.api.exceptions.UnknownOperationResultException;
import org.apache.polaris.service.Profiles;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

@QuarkusTest
@TestProfile(Profiles.NoSqlIcebergCatalogProfile.class)
public class LocalIcebergCatalogNoSqlInMemTest extends AbstractLocalIcebergCatalogTest {
  @InjectSpy Backend backend;

  @Override
  protected void bootstrapRealm(String realmName) {
    metaStoreManagerFactory
        .bootstrapRealms(
            List.of(realmName),
            RootCredentialsSet.fromList(List.of(realmName + ",aClientId,aSecret")))
        .get(realmName);
  }

  @Override
  protected Class<? extends RuntimeException> concurrentDropOnCommitException() {
    return NoSuchTableException.class;
  }

  /** The database applies the commit, but its reply is lost. */
  @Test
  public void tableCommitWithLostReplyKeepsMetadataReadable() {
    catalog().createNamespace(NS);
    catalog().buildTable(TABLE, SCHEMA).create();

    var lost = new AtomicBoolean();
    Mockito.doAnswer(
            invocation -> {
              var result = invocation.callRealMethod();
              if (lost.compareAndSet(false, true)) {
                Assertions.assertThat(result).isEqualTo(true);
                throw new UnknownOperationResultException("simulated lost reply", null);
              }
              return result;
            })
        .when(backend)
        .updateReference(Mockito.any(), Mockito.any(), Mockito.any());

    try {
      catalog().loadTable(TABLE).updateProperties().set("lost-reply", "test").commit();
      Assertions.assertThat(lost).isTrue();
    } finally {
      // Never lose the reply of an update by the cleanup after the test
      lost.set(true);
    }

    Assertions.assertThat(catalog().loadTable(TABLE).properties())
        .containsEntry("lost-reply", "test");
  }
}
