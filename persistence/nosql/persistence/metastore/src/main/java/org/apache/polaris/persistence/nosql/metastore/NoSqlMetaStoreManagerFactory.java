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

import static com.google.common.base.Preconditions.checkState;
import static java.lang.String.format;
import static org.apache.polaris.core.auth.AuthBootstrapUtil.createPolarisPrincipalForRealm;
import static org.apache.polaris.persistence.nosql.coretypes.refs.References.realmReferenceNames;
import static org.apache.polaris.persistence.nosql.realms.api.RealmDefinition.RealmStatus.ACTIVE;
import static org.apache.polaris.persistence.nosql.realms.api.RealmDefinition.RealmStatus.CREATED;
import static org.apache.polaris.persistence.nosql.realms.api.RealmDefinition.RealmStatus.INACTIVE;
import static org.apache.polaris.persistence.nosql.realms.api.RealmDefinition.RealmStatus.INITIALIZING;
import static org.apache.polaris.persistence.nosql.realms.api.RealmDefinition.RealmStatus.PURGED;
import static org.apache.polaris.persistence.nosql.realms.api.RealmDefinition.RealmStatus.PURGING;

import io.smallrye.common.annotation.Identifier;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.context.BeforeDestroyed;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.event.Reception;
import jakarta.inject.Inject;
import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.config.RealmConfigurationSource;
import org.apache.polaris.core.context.RealmContext;
import org.apache.polaris.core.exceptions.RealmNotAvailableException;
import org.apache.polaris.core.persistence.BasePersistence;
import org.apache.polaris.core.persistence.MetaStoreManagerFactory;
import org.apache.polaris.core.persistence.PolarisMetaStoreManager;
import org.apache.polaris.core.persistence.bootstrap.RootCredentialsSet;
import org.apache.polaris.core.persistence.cache.EntityCache;
import org.apache.polaris.core.persistence.dao.entity.BaseResult;
import org.apache.polaris.core.persistence.dao.entity.PrincipalSecretsResult;
import org.apache.polaris.nosql.async.AsyncExec;
import org.apache.polaris.nosql.async.Cancelable;
import org.apache.polaris.persistence.nosql.api.Persistence;
import org.apache.polaris.persistence.nosql.api.RealmPersistenceFactory;
import org.apache.polaris.persistence.nosql.authz.api.Privileges;
import org.apache.polaris.persistence.nosql.realms.api.RealmDefinition;
import org.apache.polaris.persistence.nosql.realms.api.RealmManagement;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@ApplicationScoped
@Identifier("nosql")
class NoSqlMetaStoreManagerFactory implements MetaStoreManagerFactory {
  private static final Logger LOGGER = LoggerFactory.getLogger(NoSqlMetaStoreManagerFactory.class);

  /**
   * Interval to re-check the status of the realms served by this instance. Realm status transitions
   * are expected to be rare and slow, so a realm that is no longer active is still served for up to
   * this duration.
   */
  static final Duration REALMS_RECHECK_INTERVAL = Duration.ofSeconds(60);

  private final Map<String, Persistence> realmPersistenceMap = new ConcurrentHashMap<>();
  private final RealmManagement realmManagement;
  private final RealmPersistenceFactory realmPersistenceFactory;
  private final Privileges privileges;
  private final Clock clock;
  private final AsyncExec scheduler;
  private Cancelable<Void> realmsRecheck;

  @SuppressWarnings("CdiInjectionPointsInspection")
  @Inject
  NoSqlMetaStoreManagerFactory(
      RealmManagement realmManagement,
      RealmPersistenceFactory realmPersistenceFactory,
      Privileges privileges,
      Clock clock,
      AsyncExec scheduler) {
    this.realmManagement = realmManagement;
    this.realmPersistenceFactory = realmPersistenceFactory;
    this.privileges = privileges;
    this.clock = clock;
    this.scheduler = scheduler;
  }

  @PostConstruct
  void init() {
    try (var realms = realmManagement.list()) {
      realms.forEach(realmDefinition -> LOGGER.info("Realm registered: {}", realmDefinition));
    }
    realmsRecheck = scheduler.schedulePeriodic(this::recheckRealms, REALMS_RECHECK_INTERVAL);
  }

  /**
   * Stops the realms re-check before the persistence backend is closed, see {@code
   * NodeManagementImpl}.
   */
  void stopRealmsRecheckBeforeApplicationShutdown(
      @Observes(notifyObserver = Reception.IF_EXISTS)
          @Priority(2900)
          @BeforeDestroyed(ApplicationScoped.class)
          Object ignored) {
    stopRealmsRecheck();
  }

  @PreDestroy
  void stopRealmsRecheck() {
    if (realmsRecheck != null) {
      realmsRecheck.cancel();
    }
  }

  /**
   * Stops serving realms that no longer exist or are no longer {@linkplain
   * RealmDefinition.RealmStatus#ACTIVE active}. The status of such a realm is checked again on its
   * next use.
   */
  void recheckRealms() {
    if (realmPersistenceMap.isEmpty()) {
      return;
    }
    try (var realms = realmManagement.list()) {
      realms
          .filter(realm -> realm.status() != ACTIVE && realmPersistenceMap.containsKey(realm.id()))
          .forEach(realm -> {
            var realmId = realm.id();
            LOGGER.info("Realm '{}' is {}, no longer serving it", realmId, realm.status());
            realmPersistenceMap.remove(realmId);
          });
    } catch (Exception e) {
      LOGGER.warn("Failed to re-check the status of served realms", e);
    }
  }

  @Override
  public Map<String, PrincipalSecretsResult> bootstrapRealms(
      Iterable<String> realms, RootCredentialsSet rootCredentialsSet) {
    Map<String, PrincipalSecretsResult> results = new HashMap<>();

    for (String realmId : realms) {
      var existing = realmManagement.get(realmId);
      if (existing.isPresent() && !existing.get().needsBootstrap()) {
        var status = existing.get().status();
        if (status == PURGING || status == PURGED) {
          LOGGER.warn("Realm '{}' is {} and cannot be bootstrapped.", realmId, status);
          results.put(
              realmId,
              new PrincipalSecretsResult(
                  BaseResult.ReturnStatus.UNEXPECTED_ERROR_SIGNALED,
                  "realm is "
                      + status
                      + " and cannot be bootstrapped; its realm id cannot be reused"));
          continue;
        }
        LOGGER.debug("Realm '{}' is already fully bootstrapped.", realmId);
        results.put(
            realmId,
            new PrincipalSecretsResult(
                BaseResult.ReturnStatus.ENTITY_ALREADY_EXISTS, "realm is already bootstrapped"));
        continue;
      }

      var secretsResult = bootstrapRealm(realmId, rootCredentialsSet, existing);
      results.put(realmId, secretsResult);
    }

    return Map.copyOf(results);
  }

  @Override
  public Map<String, BaseResult> purgeRealms(Iterable<String> realms) {
    var results = new HashMap<String, BaseResult>();

    for (var realm : realms) {
      results.put(realm, purgeRealm(realm));
    }

    return Map.copyOf(results);
  }

  @Override
  public EntityCache getOrCreateEntityCache(RealmContext realmContext, RealmConfig realmConfig) {
    // no `EntityCache`
    return null;
  }

  @Override
  public BasePersistence getOrCreateSession(RealmContext realmContext) {
    return newPersistenceMetaStore(initializedRealmPersistence(realmContext.getRealmIdentifier()));
  }

  @Override
  public PolarisMetaStoreManager getOrCreateMetaStoreManager(RealmContext realmContext) {
    var realmId = realmContext.getRealmIdentifier();

    return new NoSqlMetaStoreManager(() -> purgeRealm(realmId), null, clock);
  }

  private NoSqlMetaStore newPersistenceMetaStore(Persistence persistence) {
    return new NoSqlMetaStore(persistence, privileges);
  }

  private Persistence initializedRealmPersistence(String realmId) {
    var persistence = realmPersistenceMap.get(realmId);
    if (persistence != null) {
      return persistence;
    }

    // Check the realm before synchronizing.
    checkRealmBeforeUse(realmId);

    // This synchronization is there to prevent the CHM from locking and causing "strange" side
    // effects. A naive "computeIfAbsent" with 'initializeIfNecessary' called from the mapping
    // function could cause the CHM to lock for quite a long while.
    synchronized (this) {
      persistence = realmPersistenceMap.get(realmId);
      if (persistence != null) {
        return persistence;
      }

      LOGGER.info("Initializing realm '{}' on first use", realmId);

      persistence = buildRealmPersistence(realmId);
      var ms = newPersistenceMetaStore(persistence);
      ms.initializeCatalogsIfNecessary();
      realmPersistenceMap.put(realmId, persistence);
      LOGGER.info("Done initializing realm '{}'", realmId);
      return persistence;
    }
  }

  /**
   * Rejects realms that must not be served. The reason is only logged: the exception message can
   * reach unauthenticated clients.
   */
  private void checkRealmBeforeUse(String realmId) {
    LOGGER.debug("Checking realm '{}' on first use", realmId);
    var realmDesc = realmManagement.get(realmId);
    String reason = null;
    if (realmDesc.isEmpty()) {
      reason = "it does not exist";
    } else if (realmDesc.get().needsBootstrap()) {
      reason = "it has not been fully bootstrapped, re-run the bootstrap admin command";
    } else if (realmDesc.get().status() != ACTIVE) {
      reason = "its status is " + realmDesc.get().status();
    }
    if (reason != null) {
      LOGGER.info("Not serving realm '{}': {}", realmId, reason);
      throw new RealmNotAvailableException(format("Realm '%s' is not available", realmId));
    }
  }

  private Persistence buildRealmPersistence(String realmId) {
    return realmPersistenceFactory.newBuilder().realmId(realmId).build();
  }

  BaseResult purgeRealm(String realmId) {
    while (true) {
      var existingOptional = realmManagement.get(realmId);
      if (existingOptional.isEmpty()) {
        realmPersistenceMap.remove(realmId);
        return new BaseResult(BaseResult.ReturnStatus.ENTITY_NOT_FOUND);
      }
      var existing = existingOptional.get();

      var nextStatus =
          switch (existing.status()) {
            case CREATED, LOADING, INITIALIZING, INACTIVE, PURGING ->
                // PURGING is the state telling the maintenance service to delete the realm data.
                PURGING;
            case ACTIVE -> INACTIVE;
            case PURGED ->
                // The PURGED state is also handled by the maintenance service.
                PURGED;
          };

      if (nextStatus == existing.status()) {
        // No status change (PURGING/PURGED), stop here.
        // Maintenance service will handle the actual deletion of the realm data.
        break;
      }

      var update = RealmDefinition.builder().from(existing).status(nextStatus).build();

      var updated = realmManagement.update(existing, update);

      if (updated.status() == PURGING || updated.status() == PURGED) {
        // Final status (PURGING/PURGED), stop here.
        // Maintenance service will handle the actual deletion of the realm data.
        break;
      }
    }

    realmPersistenceMap.remove(realmId);

    return new BaseResult(BaseResult.ReturnStatus.SUCCESS);
  }

  /**
   * Bootstrap the given realm using the given root credentials.
   *
   * <p>Repeated calls to this function for the same realm are safe, the outcome is idempotent.
   */
  private PrincipalSecretsResult bootstrapRealm(
      String realmId, RootCredentialsSet rootCredentialsSet, Optional<RealmDefinition> existing) {
    LOGGER.info("Bootstrapping realm '{}' ...", realmId);

    // TODO later, update bootstrap to use RealmLifecycleCallbacks and leverage the other
    //  intermediate realm-states to make this function not racy

    var realmDesc =
        existing.orElseGet(() -> {
          var desc = realmManagement.create(realmId);
          // Move realm from CREATED to INITIALIZING state
          desc =
              realmManagement.update(
                  desc, RealmDefinition.builder().from(desc).status(INITIALIZING).build());
          return desc;
        });

    if (realmDesc.status() == CREATED) {
      realmDesc =
          realmManagement.update(
              realmDesc, RealmDefinition.builder().from(realmDesc).status(INITIALIZING).build());
    }

    checkState(
        realmDesc.status() == INITIALIZING,
        "Unexpected status '%s' for realm '%s'",
        realmDesc.status(),
        realmId);

    var persistence = buildRealmPersistence(realmId);
    persistence.createReferencesSilent(realmReferenceNames());
    var metaStore = newPersistenceMetaStore(persistence);
    var metaStoreManager =
        new NoSqlMetaStoreManager(
            () -> {
              throw new IllegalStateException("Cannot purge while bootstrapping");
            },
            rootCredentialsSet,
            clock);

    PolarisCallContext ctx =
        new PolarisCallContext(() -> realmId, metaStore, RealmConfigurationSource.EMPTY_CONFIG);
    var secretsResult = createPolarisPrincipalForRealm(metaStoreManager, ctx);

    realmManagement.update(
        realmDesc, RealmDefinition.builder().from(realmDesc).status(ACTIVE).build());

    LOGGER.info("Realm '{}' has been successfully bootstrapped.", realmId);

    return secretsResult;
  }
}
