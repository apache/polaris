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
package org.apache.polaris.persistence.relational.jdbc;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Clock;
import java.util.List;
import java.util.Map;
import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.PolarisDefaultDiagServiceImpl;
import org.apache.polaris.core.context.RealmContext;
import org.apache.polaris.core.entity.PolarisEntityConstants;
import org.apache.polaris.core.entity.PolarisPrivilege;
import org.apache.polaris.core.entity.PrincipalEntity;
import org.apache.polaris.core.entity.PrincipalRoleEntity;
import org.apache.polaris.core.persistence.PolarisMetaStoreManager;
import org.apache.polaris.core.persistence.bootstrap.RootCredentialsSet;
import org.apache.polaris.core.persistence.dao.entity.PrincipalSecretsResult;
import org.h2.jdbcx.JdbcConnectionPool;
import org.junit.jupiter.api.Test;

class JdbcMetaStoreManagerFactoryTest {

  private static final String REALM = "bootstrapRepairRealm";

  /**
   * A realm the factory has already verified, whose bootstrap is incomplete, must still be repaired
   * by a bootstrap on that same factory.
   */
  @Test
  void bootstrapRepairsAVerifiedRealmThatIsMissingAGrant() {
    JdbcConnectionPool dataSource =
        JdbcConnectionPool.create(
            "jdbc:h2:mem:bootstrap_repair_" + System.nanoTime() + ";DB_CLOSE_DELAY=-1", "sa", "");
    JdbcMetaStoreManagerFactory factory = new JdbcMetaStoreManagerFactory();
    factory.clock = Clock.systemUTC();
    factory.diagnostics = new PolarisDefaultDiagServiceImpl();
    factory.datasourceOperations =
        new DatasourceOperations(
            dataSource, SimpleRelationalJdbcConfiguration.forDatabaseType(DatabaseType.H2));

    Map<String, PrincipalSecretsResult> firstBootstrap =
        factory.bootstrapRealms(List.of(REALM), RootCredentialsSet.EMPTY);
    assertThat(firstBootstrap.get(REALM).isSuccess()).isTrue();

    // the first bootstrap left the realm verified on this factory; take it back to the state an
    // interrupted bootstrap leaves behind
    RealmContext realmContext = () -> REALM;
    PolarisMetaStoreManager metaStoreManager = factory.getOrCreateMetaStoreManager(realmContext);
    PolarisCallContext callContext =
        new PolarisCallContext(realmContext, factory.getOrCreateSession(realmContext));
    PrincipalEntity rootPrincipal = metaStoreManager.findRootPrincipal(callContext).orElseThrow();
    PrincipalRoleEntity serviceAdmin =
        metaStoreManager
            .findPrincipalRoleByName(
                callContext, PolarisEntityConstants.getNameOfPrincipalServiceAdminRole())
            .orElseThrow();
    assertThat(
            metaStoreManager
                .revokePrivilegeOnSecurableFromRole(
                    callContext,
                    rootPrincipal,
                    null,
                    serviceAdmin,
                    PolarisPrivilege.PRINCIPAL_ROLE_USAGE)
                .isSuccess())
        .isTrue();

    Map<String, PrincipalSecretsResult> secondBootstrap =
        factory.bootstrapRealms(List.of(REALM), RootCredentialsSet.EMPTY);

    assertThat(secondBootstrap).containsKey(REALM);
    assertThat(secondBootstrap.get(REALM).alreadyExists()).isTrue();
    assertThat(metaStoreManager.loadGrantsToGrantee(callContext, rootPrincipal).getGrantRecords())
        .anySatisfy(record -> {
          assertThat(record.getSecurableId()).isEqualTo(serviceAdmin.getId());
          assertThat(record.getPrivilegeCode())
              .isEqualTo(PolarisPrivilege.PRINCIPAL_ROLE_USAGE.getCode());
        });
  }
}
