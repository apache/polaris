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
package org.apache.polaris.core.persistence;

import static org.apache.polaris.core.persistence.PrincipalSecretsGenerator.RANDOM_SECRETS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;

import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.PolarisDefaultDiagServiceImpl;
import org.apache.polaris.core.PolarisDiagnostics;
import org.apache.polaris.core.config.FeatureConfiguration;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.context.RealmContext;
import org.apache.polaris.core.entity.PolarisEntityConstants;
import org.apache.polaris.core.entity.PolarisPrivilege;
import org.apache.polaris.core.entity.PrincipalEntity;
import org.apache.polaris.core.entity.PrincipalRoleEntity;
import org.apache.polaris.core.persistence.bootstrap.RootCredentialsSet;
import org.apache.polaris.core.persistence.cache.EntityCache;
import org.apache.polaris.core.persistence.dao.entity.BaseResult;
import org.apache.polaris.core.persistence.dao.entity.PrincipalSecretsResult;
import org.apache.polaris.core.persistence.dao.entity.PrivilegeResult;
import org.apache.polaris.core.persistence.transactional.TransactionalPersistence;
import org.apache.polaris.core.persistence.transactional.TreeMapMetaStore;
import org.apache.polaris.core.persistence.transactional.TreeMapTransactionalPersistenceImpl;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

class LocalPolarisMetaStoreManagerFactoryTest {

  private static final PolarisDiagnostics DIAG = new PolarisDefaultDiagServiceImpl();

  static class TestFactory extends LocalPolarisMetaStoreManagerFactory<TreeMapMetaStore> {

    TestFactory() {
      super(Clock.systemDefaultZone(), DIAG);
    }

    @Override
    protected TreeMapMetaStore createBackingStore(@NonNull PolarisDiagnostics diagnostics) {
      return new TreeMapMetaStore(diagnostics);
    }

    @Override
    protected TransactionalPersistence createMetaStoreSession(
        @NonNull TreeMapMetaStore store,
        @NonNull RealmContext realmContext,
        @Nullable RootCredentialsSet rootCredentialsSet,
        @NonNull PolarisDiagnostics diagnostics) {
      return new TreeMapTransactionalPersistenceImpl(
          diagnostics, store, Mockito.mock(), RANDOM_SECRETS);
    }
  }

  /** a bootstrap that failed part way through must be completed by a retry on the same factory */
  @Test
  void bootstrapRealmsCanBeRetriedAfterAFailedAttempt() {
    AtomicBoolean grantsFail = new AtomicBoolean(true);
    TestFactory factory =
        new TestFactory() {
          private TreeMapMetaStore retainedStore;

          @Override
          protected TreeMapMetaStore createBackingStore(@NonNull PolarisDiagnostics diagnostics) {
            if (retainedStore == null) {
              retainedStore = super.createBackingStore(diagnostics);
            }
            return retainedStore;
          }

          @Override
          protected PolarisMetaStoreManager createNewMetaStoreManager(
              Clock clock, PolarisDiagnostics diagnostics) {
            PolarisMetaStoreManager manager =
                Mockito.spy(super.createNewMetaStoreManager(clock, diagnostics));
            Mockito.doAnswer(invocation ->
                    grantsFail.get()
                        ? new PrivilegeResult(
                            BaseResult.ReturnStatus.ENTITY_CANNOT_BE_RESOLVED, null)
                        : invocation.callRealMethod())
                .when(manager)
                .grantPrivilegeOnSecurableToRole(any(), any(), any(), any(), any());
            return manager;
          }
        };
    String realm = "retried-realm";
    RootCredentialsSet creds =
        RootCredentialsSet.fromList(List.of(realm + ",clientId,clientSecret"));

    // the first attempt writes the root container, the root principal and the service admin role,
    // then fails on the grants; the backing store keeps that partial state
    assertThatThrownBy(() -> factory.bootstrapRealms(List.of(realm), creds))
        .isInstanceOf(IllegalStateException.class);

    grantsFail.set(false);
    Map<String, PrincipalSecretsResult> results = factory.bootstrapRealms(List.of(realm), creds);

    assertThat(results).containsKey(realm);
    assertThat(results.get(realm).alreadyExists()).isTrue();

    RealmContext realmContext = () -> realm;
    PolarisMetaStoreManager metaStoreManager = factory.getOrCreateMetaStoreManager(realmContext);
    PolarisCallContext callContext =
        new PolarisCallContext(realmContext, factory.getOrCreateSession(realmContext));
    PrincipalEntity rootPrincipal = metaStoreManager.findRootPrincipal(callContext).orElseThrow();
    PrincipalRoleEntity serviceAdmin =
        metaStoreManager
            .findPrincipalRoleByName(
                callContext, PolarisEntityConstants.getNameOfPrincipalServiceAdminRole())
            .orElseThrow();
    assertThat(metaStoreManager.loadGrantsToGrantee(callContext, rootPrincipal).getGrantRecords())
        .anySatisfy(record -> {
          assertThat(record.getSecurableId()).isEqualTo(serviceAdmin.getId());
          assertThat(record.getPrivilegeCode())
              .isEqualTo(PolarisPrivilege.PRINCIPAL_ROLE_USAGE.getCode());
        });
  }

  @Test
  void purgeRealmsClearsEntityCache() {
    TestFactory factory = new TestFactory();
    String realm = "test-realm";
    RootCredentialsSet creds =
        RootCredentialsSet.fromList(List.of(realm + ",clientId,clientSecret"));

    factory.bootstrapRealms(List.of(realm), creds);

    RealmContext realmContext = () -> realm;
    RealmConfig realmConfig = Mockito.mock(RealmConfig.class);
    Mockito.when(realmConfig.getConfig(FeatureConfiguration.ENTITY_CACHE_WEIGHER_TARGET))
        .thenReturn(100_000L);
    Mockito.when(realmConfig.getConfig(FeatureConfiguration.ENTITY_CACHE_SOFT_VALUES))
        .thenReturn(false);

    // Get the entity cache — this populates entityCacheMap
    EntityCache cacheBeforePurge = factory.getOrCreateEntityCache(realmContext, realmConfig);
    assertThat(cacheBeforePurge).isNotNull();

    // Purge the realm
    factory.purgeRealms(List.of(realm));

    // Re-bootstrap the realm
    factory.bootstrapRealms(List.of(realm), creds);

    // Get entity cache again — should be a fresh instance, not the stale one
    EntityCache cacheAfterPurge = factory.getOrCreateEntityCache(realmContext, realmConfig);
    assertThat(cacheAfterPurge).isNotNull();
    assertThat(cacheAfterPurge).isNotSameAs(cacheBeforePurge);
  }
}
