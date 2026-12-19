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
package org.apache.polaris.core.auth;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.util.List;
import java.util.Optional;
import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.entity.PolarisBaseEntity;
import org.apache.polaris.core.entity.PolarisEntityConstants;
import org.apache.polaris.core.entity.PolarisEntityCore;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.entity.PolarisGrantRecord;
import org.apache.polaris.core.entity.PolarisPrivilege;
import org.apache.polaris.core.entity.PrincipalEntity;
import org.apache.polaris.core.entity.PrincipalRoleEntity;
import org.apache.polaris.core.persistence.PolarisMetaStoreManager;
import org.apache.polaris.core.persistence.dao.entity.BaseResult;
import org.apache.polaris.core.persistence.dao.entity.CreatePrincipalResult;
import org.apache.polaris.core.persistence.dao.entity.EntityResult;
import org.apache.polaris.core.persistence.dao.entity.GenerateEntityIdResult;
import org.apache.polaris.core.persistence.dao.entity.LoadGrantsResult;
import org.apache.polaris.core.persistence.dao.entity.PrincipalSecretsResult;
import org.apache.polaris.core.persistence.dao.entity.PrivilegeResult;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.slf4j.LoggerFactory;

/**
 * Covers the states a bootstrap has to recover from that no persistence backend can be driven into
 * through its metastore manager: what an interrupted bootstrap left behind, since the service admin
 * role is undroppable, and what a bootstrap running at the same time created in between.
 */
class AuthBootstrapUtilTest {

  private static final long GENERATED_ID = 42L;
  private static final long STORED_ROLE_ID = 99L;

  private final PolarisCallContext callContext = mock(PolarisCallContext.class);
  private final PolarisMetaStoreManager metaStoreManager = mock(PolarisMetaStoreManager.class);

  private final PrincipalEntity rootPrincipal =
      new PrincipalEntity.Builder()
          .setId(7L)
          .setName(PolarisEntityConstants.getRootPrincipalName())
          .setCreateTimestamp(1L)
          .build();

  @BeforeEach
  void bootstrapARealmThatAlreadyHasItsRootPrincipal() {
    when(metaStoreManager.generateNewEntityId(callContext))
        .thenReturn(new GenerateEntityIdResult(GENERATED_ID));
    when(metaStoreManager.createEntityIfNotExists(eq(callContext), isNull(), any()))
        .thenAnswer(
            invocation -> new EntityResult(invocation.getArgument(2, PolarisBaseEntity.class)));
    when(metaStoreManager.grantPrivilegeOnSecurableToRole(any(), any(), any(), any(), any()))
        .thenReturn(new PrivilegeResult(new PolarisGrantRecord()));
    when(metaStoreManager.loadGrantsToGrantee(eq(callContext), any()))
        .thenReturn(new LoadGrantsResult(1, List.of(), List.of()));
    when(metaStoreManager.findRootPrincipal(callContext)).thenReturn(Optional.of(rootPrincipal));
    when(metaStoreManager.findPrincipalRoleByName(
            callContext, PolarisEntityConstants.getNameOfPrincipalServiceAdminRole()))
        .thenReturn(Optional.empty());
  }

  @Test
  void testBootstrapWithoutServiceAdminRoleCreatesTheRoleAndBothGrants() {
    PrincipalSecretsResult result =
        AuthBootstrapUtil.createPolarisPrincipalForRealm(metaStoreManager, callContext);

    assertThat(result.getReturnStatus()).isEqualTo(BaseResult.ReturnStatus.ENTITY_ALREADY_EXISTS);
    verify(metaStoreManager)
        .createEntityIfNotExists(
            eq(callContext), isNull(), argThat(AuthBootstrapUtilTest::isPrincipalRole));
    verifyBothGrantsTargetRole(GENERATED_ID);
    verify(metaStoreManager, never()).loadGrantsToGrantee(any(), any());
  }

  @Test
  void testBootstrapWithALeftOverServiceAdminRoleGrantsOnTheStoredRole() {
    when(metaStoreManager.findPrincipalRoleByName(
            callContext, PolarisEntityConstants.getNameOfPrincipalServiceAdminRole()))
        .thenReturn(Optional.of(storedServiceAdminRole()));

    PrincipalSecretsResult result =
        AuthBootstrapUtil.createPolarisPrincipalForRealm(metaStoreManager, callContext);

    assertThat(result.getReturnStatus()).isEqualTo(BaseResult.ReturnStatus.ENTITY_ALREADY_EXISTS);
    verifyBothGrantsTargetRole(STORED_ROLE_ID);
    verify(metaStoreManager, never())
        .createEntityIfNotExists(any(), any(), argThat(AuthBootstrapUtilTest::isPrincipalRole));
    verify(metaStoreManager, never()).generateNewEntityId(any());
    verify(metaStoreManager).loadGrantsToGrantee(callContext, rootPrincipal);
    verify(metaStoreManager)
        .loadGrantsToGrantee(
            eq(callContext), argThat(grantee -> grantee.getId() == STORED_ROLE_ID));
  }

  @Test
  void testBootstrapGrantsOnAServiceAdminRoleCreatedConcurrently() {
    when(metaStoreManager.createEntityIfNotExists(
            eq(callContext), isNull(), argThat(AuthBootstrapUtilTest::isPrincipalRole)))
        .thenReturn(new EntityResult(BaseResult.ReturnStatus.ENTITY_ALREADY_EXISTS, 0));
    when(metaStoreManager.findPrincipalRoleByName(
            callContext, PolarisEntityConstants.getNameOfPrincipalServiceAdminRole()))
        .thenReturn(Optional.empty())
        .thenReturn(Optional.of(storedServiceAdminRole()));

    PrincipalSecretsResult result =
        AuthBootstrapUtil.createPolarisPrincipalForRealm(metaStoreManager, callContext);

    assertThat(result.getReturnStatus()).isEqualTo(BaseResult.ReturnStatus.ENTITY_ALREADY_EXISTS);
    verifyBothGrantsTargetRole(STORED_ROLE_ID);
  }

  @Test
  void testBootstrapFailsWhenAConcurrentlyCreatedRoleCannotBeLoaded() {
    when(metaStoreManager.createEntityIfNotExists(
            eq(callContext), isNull(), argThat(AuthBootstrapUtilTest::isPrincipalRole)))
        .thenReturn(new EntityResult(BaseResult.ReturnStatus.ENTITY_ALREADY_EXISTS, 0));

    assertThatThrownBy(
            () -> AuthBootstrapUtil.createPolarisPrincipalForRealm(metaStoreManager, callContext))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Unable to load the service admin principal role");
  }

  @Test
  void testBootstrapGrantsOnARootPrincipalCreatedConcurrently() {
    when(metaStoreManager.findRootPrincipal(callContext))
        .thenReturn(Optional.empty())
        .thenReturn(Optional.of(rootPrincipal));
    when(metaStoreManager.createPrincipal(eq(callContext), any()))
        .thenReturn(new CreatePrincipalResult(BaseResult.ReturnStatus.ENTITY_ALREADY_EXISTS, null));

    PrincipalSecretsResult result =
        AuthBootstrapUtil.createPolarisPrincipalForRealm(metaStoreManager, callContext);

    assertThat(result.getReturnStatus()).isEqualTo(BaseResult.ReturnStatus.ENTITY_ALREADY_EXISTS);
    verifyBothGrantsTargetRole(GENERATED_ID);
    verify(metaStoreManager, never()).loadPrincipalSecrets(any(), any());
  }

  @Test
  void testBootstrapFailsWhenAConcurrentlyCreatedRootPrincipalCannotBeLoaded() {
    when(metaStoreManager.findRootPrincipal(callContext)).thenReturn(Optional.empty());
    when(metaStoreManager.createPrincipal(eq(callContext), any()))
        .thenReturn(new CreatePrincipalResult(BaseResult.ReturnStatus.ENTITY_ALREADY_EXISTS, null));

    assertThatThrownBy(
            () -> AuthBootstrapUtil.createPolarisPrincipalForRealm(metaStoreManager, callContext))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Unable to load the root principal");
  }

  @ParameterizedTest
  @EnumSource(
      value = PolarisPrivilege.class,
      names = {"PRINCIPAL_ROLE_USAGE", "SERVICE_MANAGE_ACCESS"})
  void testBootstrapFailsWhenAGrantCannotBeWritten(PolarisPrivilege failingGrant) {
    when(metaStoreManager.grantPrivilegeOnSecurableToRole(
            any(), any(), any(), any(), eq(failingGrant)))
        .thenReturn(new PrivilegeResult(BaseResult.ReturnStatus.ENTITY_CANNOT_BE_RESOLVED, null));

    assertThatThrownBy(
            () -> AuthBootstrapUtil.createPolarisPrincipalForRealm(metaStoreManager, callContext))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining(BaseResult.ReturnStatus.ENTITY_CANNOT_BE_RESOLVED.toString());
  }

  @Test
  void testBootstrapWarnsAboutEveryGrantItHadToRestore() {
    when(metaStoreManager.findPrincipalRoleByName(
            callContext, PolarisEntityConstants.getNameOfPrincipalServiceAdminRole()))
        .thenReturn(Optional.of(storedServiceAdminRole()));

    List<ILoggingEvent> events;
    try (LogCapture logCapture = new LogCapture()) {
      AuthBootstrapUtil.createPolarisPrincipalForRealm(metaStoreManager, callContext);
      events = logCapture.events();
    }

    assertThat(events)
        .filteredOn(event -> event.getLevel() == Level.WARN)
        .extracting(ILoggingEvent::getFormattedMessage)
        .containsExactlyInAnyOrder(
            "The root principal did not hold PRINCIPAL_ROLE_USAGE on the service admin principal"
                + " role; bootstrap has granted it again.",
            "The service admin principal role did not hold SERVICE_MANAGE_ACCESS on the root"
                + " container; bootstrap has granted it again.");
  }

  @Test
  void testBootstrapIsQuietWhenBothGrantsAreAlreadyHeld() {
    PrincipalRoleEntity serviceAdminRole = storedServiceAdminRole();
    when(metaStoreManager.findPrincipalRoleByName(
            callContext, PolarisEntityConstants.getNameOfPrincipalServiceAdminRole()))
        .thenReturn(Optional.of(serviceAdminRole));
    when(metaStoreManager.loadGrantsToGrantee(callContext, rootPrincipal))
        .thenReturn(
            new LoadGrantsResult(
                1,
                List.of(
                    new PolarisGrantRecord(
                        serviceAdminRole.getCatalogId(),
                        serviceAdminRole.getId(),
                        rootPrincipal.getCatalogId(),
                        rootPrincipal.getId(),
                        PolarisPrivilege.PRINCIPAL_ROLE_USAGE.getCode())),
                List.of()));
    when(metaStoreManager.loadGrantsToGrantee(
            eq(callContext), argThat(grantee -> grantee.getId() == STORED_ROLE_ID)))
        .thenReturn(
            new LoadGrantsResult(
                1,
                List.of(
                    new PolarisGrantRecord(
                        PolarisEntityConstants.getNullId(),
                        PolarisEntityConstants.getRootEntityId(),
                        serviceAdminRole.getCatalogId(),
                        serviceAdminRole.getId(),
                        PolarisPrivilege.SERVICE_MANAGE_ACCESS.getCode())),
                List.of()));

    List<ILoggingEvent> events;
    try (LogCapture logCapture = new LogCapture()) {
      AuthBootstrapUtil.createPolarisPrincipalForRealm(metaStoreManager, callContext);
      events = logCapture.events();
    }

    assertThat(events).noneMatch(event -> event.getLevel() == Level.WARN);
    verifyBothGrantsTargetRole(STORED_ROLE_ID);
  }

  /**
   * Captures the log events of {@link AuthBootstrapUtil} while it is open. Use it in a
   * try-with-resources block, which restores the logger.
   */
  private static final class LogCapture implements AutoCloseable {
    private final Logger logger = (Logger) LoggerFactory.getLogger(AuthBootstrapUtil.class);
    private final ListAppender<ILoggingEvent> appender = new ListAppender<>();
    private final Level original = logger.getLevel();

    LogCapture() {
      appender.start();
      logger.setLevel(Level.INFO);
      logger.addAppender(appender);
    }

    List<ILoggingEvent> events() {
      return List.copyOf(appender.list);
    }

    @Override
    public void close() {
      logger.detachAppender(appender);
      appender.stop();
      logger.setLevel(original);
    }
  }

  private static PrincipalRoleEntity storedServiceAdminRole() {
    return new PrincipalRoleEntity.Builder()
        .setId(STORED_ROLE_ID)
        .setName(PolarisEntityConstants.getNameOfPrincipalServiceAdminRole())
        .setCreateTimestamp(1L)
        .build();
  }

  private void verifyBothGrantsTargetRole(long roleId) {
    verify(metaStoreManager)
        .grantPrivilegeOnSecurableToRole(
            eq(callContext),
            eq(rootPrincipal),
            isNull(),
            argThat(securable -> isPrincipalRole(securable) && securable.getId() == roleId),
            eq(PolarisPrivilege.PRINCIPAL_ROLE_USAGE));
    verify(metaStoreManager)
        .grantPrivilegeOnSecurableToRole(
            eq(callContext),
            argThat(grantee -> isPrincipalRole(grantee) && grantee.getId() == roleId),
            isNull(),
            argThat(securable -> securable.getType() == PolarisEntityType.ROOT),
            eq(PolarisPrivilege.SERVICE_MANAGE_ACCESS));
  }

  private static boolean isPrincipalRole(PolarisEntityCore entity) {
    return entity != null
        && entity.getType() == PolarisEntityType.PRINCIPAL_ROLE
        && PolarisEntityConstants.getNameOfPrincipalServiceAdminRole().equals(entity.getName());
  }
}
