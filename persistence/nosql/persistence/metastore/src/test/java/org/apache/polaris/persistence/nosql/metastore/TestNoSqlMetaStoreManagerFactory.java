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
package org.apache.polaris.persistence.nosql.metastore;

import static org.apache.polaris.persistence.nosql.realms.api.RealmDefinition.RealmStatus.ACTIVE;
import static org.apache.polaris.persistence.nosql.realms.api.RealmDefinition.RealmStatus.INACTIVE;

import jakarta.inject.Inject;
import java.time.Clock;
import java.util.List;
import org.apache.polaris.core.context.RealmContext;
import org.apache.polaris.core.exceptions.RealmNotAvailableException;
import org.apache.polaris.core.persistence.bootstrap.RootCredentialsSet;
import org.apache.polaris.nosql.async.AsyncExec;
import org.apache.polaris.persistence.nosql.api.RealmPersistenceFactory;
import org.apache.polaris.persistence.nosql.authz.api.Privileges;
import org.apache.polaris.persistence.nosql.realms.api.RealmDefinition;
import org.apache.polaris.persistence.nosql.realms.api.RealmManagement;
import org.assertj.core.api.SoftAssertions;
import org.assertj.core.api.junit.jupiter.InjectSoftAssertions;
import org.assertj.core.api.junit.jupiter.SoftAssertionsExtension;
import org.jboss.weld.junit5.EnableWeld;
import org.jboss.weld.junit5.WeldInitiator;
import org.jboss.weld.junit5.WeldSetup;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.extension.ExtendWith;

@SuppressWarnings("CdiInjectionPointsInspection")
@ExtendWith(SoftAssertionsExtension.class)
@EnableWeld
public class TestNoSqlMetaStoreManagerFactory {
  @InjectSoftAssertions SoftAssertions soft;

  @WeldSetup WeldInitiator weld = WeldInitiator.performDefaultDiscovery();

  @Inject RealmManagement realmManagement;
  @Inject RealmPersistenceFactory realmPersistenceFactory;
  @Inject Privileges privileges;
  @Inject Clock clock;
  @Inject AsyncExec scheduler;

  String realmId;
  RealmContext realmContext;

  @BeforeEach
  void setup(TestInfo testInfo) {
    realmId = testInfo.getTestMethod().orElseThrow().getName();
    realmContext = () -> realmId;
  }

  private NoSqlMetaStoreManagerFactory newFactory() {
    return new NoSqlMetaStoreManagerFactory(
        realmManagement, realmPersistenceFactory, privileges, clock, scheduler);
  }

  private void changeRealmStatus(RealmDefinition.RealmStatus status) {
    var current = realmManagement.get(realmId).orElseThrow();
    realmManagement.update(current, RealmDefinition.builder().from(current).status(status).build());
  }

  @Test
  public void missingRealmIsNotServed() {
    soft.assertThatThrownBy(() -> newFactory().getOrCreateSession(realmContext))
        .isExactlyInstanceOf(RealmNotAvailableException.class)
        .hasMessage("Realm '%s' is not available", realmId);
    soft.assertThat(realmManagement.get(realmId)).isEmpty();
  }

  @Test
  public void unbootstrappedRealmIsNotServed() {
    realmManagement.create(realmId);
    soft.assertThatThrownBy(() -> newFactory().getOrCreateSession(realmContext))
        .isExactlyInstanceOf(RealmNotAvailableException.class)
        .hasMessage("Realm '%s' is not available", realmId);
  }

  @Test
  public void inactiveRealmIsNotServed() {
    newFactory().bootstrapRealms(List.of(realmId), RootCredentialsSet.EMPTY);
    changeRealmStatus(INACTIVE);

    soft.assertThatThrownBy(() -> newFactory().getOrCreateSession(realmContext))
        .isExactlyInstanceOf(RealmNotAvailableException.class)
        .hasMessage("Realm '%s' is not available", realmId);
  }

  @Test
  public void recheckStopsServingInactiveRealm() {
    var factory = newFactory();
    factory.bootstrapRealms(List.of(realmId), RootCredentialsSet.EMPTY);
    soft.assertThat(factory.getOrCreateSession(realmContext)).isNotNull();

    // Status changed by another instance, the served realm remains served until the next recheck.
    changeRealmStatus(INACTIVE);
    soft.assertThat(factory.getOrCreateSession(realmContext)).isNotNull();

    factory.recheckRealms();
    soft.assertThatThrownBy(() -> factory.getOrCreateSession(realmContext))
        .isExactlyInstanceOf(RealmNotAvailableException.class)
        .hasMessage("Realm '%s' is not available", realmId);

    // A realm can be re-activated.
    changeRealmStatus(ACTIVE);
    soft.assertThat(factory.getOrCreateSession(realmContext)).isNotNull();
    factory.recheckRealms();
    soft.assertThat(factory.getOrCreateSession(realmContext)).isNotNull();
  }
}
