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
package org.apache.polaris.service.catalog.policy;

import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import jakarta.inject.Inject;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.polaris.core.persistence.MetaStoreManagerFactory;
import org.apache.polaris.core.persistence.bootstrap.RootCredentialsSet;
import org.apache.polaris.service.Profiles;

/** Runs the policy catalog tests against the relational-jdbc metastore (H2). */
@QuarkusTest
@TestProfile(PolicyCatalogJdbcTest.JdbcProfile.class)
public class PolicyCatalogJdbcTest extends AbstractPolicyCatalogTest {

  public static class JdbcProfile extends Profiles.DefaultProfile {
    @Override
    public Map<String, String> getConfigOverrides() {
      Map<String, String> overrides = new HashMap<>(super.getConfigOverrides());
      overrides.put("polaris.persistence.type", "relational-jdbc");
      overrides.put("quarkus.datasource.db-kind", "h2");
      overrides.put(
          "quarkus.datasource.jdbc.url",
          "jdbc:h2:mem:policy;DB_CLOSE_DELAY=-1;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;INIT=CREATE SCHEMA IF NOT EXISTS POLARIS_SCHEMA");
      // H2 ignores the currentSchema connection property, so select POLARIS_SCHEMA on every
      // connection, matching the schema the persistence layer expects.
      overrides.put("quarkus.datasource.jdbc.new-connection-sql", "SET SCHEMA POLARIS_SCHEMA");
      return overrides;
    }
  }

  @Inject MetaStoreManagerFactory metaStoreManagerFactory;

  @Override
  protected void bootstrapRealm(String realmName) {
    metaStoreManagerFactory.bootstrapRealms(
        List.of(realmName), RootCredentialsSet.fromList(List.of(realmName + ",aClientId,aSecret")));
  }
}
