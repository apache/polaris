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
import jakarta.inject.Inject;
import java.util.List;
import org.apache.iceberg.exceptions.NoSuchViewException;
import org.apache.polaris.core.persistence.MetaStoreManagerFactory;
import org.apache.polaris.core.persistence.bootstrap.RootCredentialsSet;
import org.apache.polaris.service.Profiles;

@QuarkusTest
@TestProfile(Profiles.NoSqlIcebergCatalogProfile.class)
public class LocalIcebergViewCatalogNoSqlInMemTest extends AbstractLocalIcebergCatalogViewTest {

  @Inject MetaStoreManagerFactory metaStoreManagerFactory;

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
    return NoSuchViewException.class;
  }
}
