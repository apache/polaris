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

import static java.lang.String.format;
import static org.apache.polaris.core.entity.PolarisEntityConstants.ENTITY_BASE_LOCATION;
import static org.apache.polaris.core.entity.PolarisEntitySubType.NULL_SUBTYPE;
import static org.apache.polaris.core.entity.PolarisEntityType.CATALOG;
import static org.apache.polaris.persistence.nosql.api.index.IndexKey.key;
import static org.apache.polaris.persistence.nosql.api.obj.ObjRef.OBJ_REF_SERIALIZER;
import static org.apache.polaris.persistence.nosql.api.obj.ObjRef.objRef;
import static org.apache.polaris.persistence.nosql.coretypes.catalog.CatalogStateObj.CATALOG_STATE_REF_NAME_PATTERN;
import static org.apache.polaris.persistence.nosql.coretypes.realm.PolicyMapping.POLICY_MAPPING_SERIALIZER;
import static org.apache.polaris.persistence.nosql.coretypes.realm.PolicyMappingsObj.POLICY_MAPPINGS_REF_NAME;
import static org.apache.polaris.persistence.nosql.metastore.mutation.PolicyMutation.MAX_POLICY_MAPPING_INDEX_VALUE_SIZE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.assertj.core.api.InstanceOfAssertFactories.BOOLEAN;

import io.smallrye.common.annotation.Identifier;
import jakarta.inject.Inject;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;
import org.apache.iceberg.catalog.Namespace;
import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.config.FeatureConfiguration;
import org.apache.polaris.core.config.RealmConfigurationSource;
import org.apache.polaris.core.context.RealmContext;
import org.apache.polaris.core.entity.CatalogEntity;
import org.apache.polaris.core.entity.NamespaceEntity;
import org.apache.polaris.core.entity.PolarisBaseEntity;
import org.apache.polaris.core.entity.PolarisEntity;
import org.apache.polaris.core.entity.PolarisEntityConstants;
import org.apache.polaris.core.entity.PolarisEntityCore;
import org.apache.polaris.core.entity.PolarisEntitySubType;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.entity.PolarisPrivilege;
import org.apache.polaris.core.entity.PrincipalEntity;
import org.apache.polaris.core.persistence.BasePolarisMetaStoreManagerTest;
import org.apache.polaris.core.persistence.LocationOverlapResult;
import org.apache.polaris.core.persistence.MetaStoreManagerFactory;
import org.apache.polaris.core.persistence.PolarisMetaStoreManager;
import org.apache.polaris.core.persistence.PolarisTestMetaStoreManager;
import org.apache.polaris.core.persistence.bootstrap.RootCredentialsSet;
import org.apache.polaris.core.persistence.dao.entity.BaseResult;
import org.apache.polaris.core.persistence.dao.entity.CreateCatalogResult;
import org.apache.polaris.core.persistence.dao.entity.CreatePrincipalResult;
import org.apache.polaris.core.persistence.dao.entity.DropEntityResult;
import org.apache.polaris.core.persistence.dao.entity.EntityResult;
import org.apache.polaris.core.persistence.dao.entity.EntityWithPath;
import org.apache.polaris.core.persistence.dao.entity.LoadGrantsResult;
import org.apache.polaris.core.persistence.dao.entity.LoadPolicyMappingsResult;
import org.apache.polaris.core.persistence.dao.entity.PolicyAttachmentResult;
import org.apache.polaris.core.persistence.pagination.Page;
import org.apache.polaris.core.persistence.pagination.PageToken;
import org.apache.polaris.core.policy.PolicyEntity;
import org.apache.polaris.core.policy.PredefinedPolicyTypes;
import org.apache.polaris.core.storage.StorageLocation;
import org.apache.polaris.ids.api.MonotonicClock;
import org.apache.polaris.persistence.nosql.api.Persistence;
import org.apache.polaris.persistence.nosql.api.RealmPersistenceFactory;
import org.apache.polaris.persistence.nosql.api.backend.Backend;
import org.apache.polaris.persistence.nosql.api.commit.CommitterState;
import org.apache.polaris.persistence.nosql.api.exceptions.UnknownOperationResultException;
import org.apache.polaris.persistence.nosql.api.index.IndexKey;
import org.apache.polaris.persistence.nosql.api.index.UpdatableIndex;
import org.apache.polaris.persistence.nosql.api.obj.ObjRef;
import org.apache.polaris.persistence.nosql.api.ref.Reference;
import org.apache.polaris.persistence.nosql.authz.api.Privileges;
import org.apache.polaris.persistence.nosql.coretypes.catalog.CatalogRoleObj;
import org.apache.polaris.persistence.nosql.coretypes.catalog.CatalogStateObj;
import org.apache.polaris.persistence.nosql.coretypes.catalog.CatalogsObj;
import org.apache.polaris.persistence.nosql.coretypes.changes.Change;
import org.apache.polaris.persistence.nosql.coretypes.changes.ChangeAdd;
import org.apache.polaris.persistence.nosql.coretypes.principals.PrincipalsObj;
import org.apache.polaris.persistence.nosql.coretypes.realm.PolicyMapping;
import org.apache.polaris.persistence.nosql.metastore.committers.CatalogChangeCommitterWrapper;
import org.apache.polaris.persistence.nosql.metastore.committers.ChangeResult;
import org.apache.polaris.persistence.nosql.metastore.committers.SupportsCatalogChangeCommit;
import org.apache.polaris.persistence.nosql.realms.api.RealmDefinition;
import org.apache.polaris.persistence.nosql.realms.api.RealmManagement;
import org.assertj.core.api.SoftAssertions;
import org.assertj.core.api.junit.jupiter.InjectSoftAssertions;
import org.assertj.core.api.junit.jupiter.SoftAssertionsExtension;
import org.jboss.weld.junit5.EnableWeld;
import org.jboss.weld.junit5.WeldInitiator;
import org.jboss.weld.junit5.WeldSetup;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

@SuppressWarnings("CdiInjectionPointsInspection")
@EnableWeld
@ExtendWith(SoftAssertionsExtension.class)
public class TestNoSqlMetaStoreManager extends BasePolarisMetaStoreManagerTest {
  @SuppressWarnings("unused")
  @WeldSetup
  WeldInitiator weld = WeldInitiator.performDefaultDiscovery();

  @InjectSoftAssertions SoftAssertions soft;

  @Inject
  @Identifier("nosql")
  MetaStoreManagerFactory metaStoreManagerFactory;

  @Inject RealmPersistenceFactory realmPersistenceFactory;
  @Inject RealmManagement realmManagement;
  @Inject RealmConfigurationSource configurationSource;
  @Inject Privileges privileges;
  @Inject MonotonicClock monotonicClock;

  String realmId;
  RealmContext realmContext;

  PolarisMetaStoreManager metaStore;
  PolarisCallContext callContext;

  @Override
  protected PolarisTestMetaStoreManager createPolarisTestMetaStoreManager() {
    realmId = UUID.randomUUID().toString();
    realmContext = () -> realmId;

    var startTime = monotonicClock.currentTimeMillis();

    metaStoreManagerFactory.bootstrapRealms(List.of(realmId), RootCredentialsSet.fromEnvironment());

    var manager = metaStoreManagerFactory.getOrCreateMetaStoreManager(realmContext);
    var session = metaStoreManagerFactory.getOrCreateSession(realmContext);

    var callCtx = new PolarisCallContext(realmContext, session, configurationSource);

    return new PolarisTestMetaStoreManager(manager, callCtx, startTime, false);
  }

  @Override
  @Disabled("No entity cache, no need to test it")
  protected void testEntityCache() {}

  @Override
  @Disabled(
      "Nothing in the code base calls 'loadTasks', the contract of that function is not what the test exercises")
  protected void testLoadTasksInParallel() {}

  @Override
  @Disabled(
      "Nothing in the code base calls 'loadTasks', the contract of that function is not what the test exercises")
  protected void testLoadTasks() {}

  @Override
  protected void testLoadResolvedEntitiesById() {
    assertThatCode(super::testLoadResolvedEntitiesById)
        .isInstanceOf(UnsupportedOperationException.class);
  }

  @Override
  @Disabled("loadResolvedEntities is unsupported in the NoSQL metastore implementation")
  protected void testLoadResolvedEntitiesGranteeVsSecurableRecords() {}

  @BeforeEach
  void setup() {
    this.metaStore = polarisTestMetaStoreManager.polarisMetaStoreManager();
    this.callContext = polarisTestMetaStoreManager.polarisCallContext();
  }

  @Test
  public void rejectsPaginationTokenWhenReferencedSnapshotDoesNotExist() {
    var noSqlToken =
        NoSqlPaginationToken.paginationToken(objRef(CatalogsObj.TYPE, Long.MAX_VALUE), 42L);
    var responsePage = Page.page(PageToken.fromLimit(1), List.of("catalog"), noSqlToken);
    var pageToken = PageToken.build(responsePage.encodedResponseToken(), null, -1, () -> true);

    assertThatIllegalArgumentException()
        .isThrownBy(() ->
            metaStore.listFullEntities(callContext, List.of(), CATALOG, NULL_SUBTYPE, pageToken))
        .withMessage(NoSqlMetaStore.INVALID_PAGINATION_TOKEN);
  }

  @Test
  public void rejectsPaginationTokenWhenReferencedEntityDoesNotExist() {
    createPrincipalRoles("unknownEntityRoleA", "unknownEntityRoleB");
    var firstPage =
        metaStore.listFullEntities(
            callContext,
            List.of(),
            PolarisEntityType.PRINCIPAL_ROLE,
            NULL_SUBTYPE,
            PageToken.fromLimit(1));
    var containerObjRef =
        PageToken.build(firstPage.encodedResponseToken(), null, -1, () -> true)
            .valueAs(NoSqlPaginationToken.class)
            .orElseThrow()
            .containerObjRef();

    // The snapshot exists, but no entity in it has this ID.
    var noSqlToken = NoSqlPaginationToken.paginationToken(containerObjRef, -1L);
    var responsePage = Page.page(PageToken.fromLimit(1), List.of(), noSqlToken);
    var pageToken = PageToken.build(responsePage.encodedResponseToken(), null, -1, () -> true);

    assertThatIllegalArgumentException()
        .isThrownBy(() ->
            metaStore.listFullEntities(
                callContext, List.of(), PolarisEntityType.PRINCIPAL_ROLE, NULL_SUBTYPE, pageToken))
        .withMessage(NoSqlMetaStore.INVALID_PAGINATION_TOKEN);
  }

  @Test
  public void paginationResumesFromEntityId() {
    createPrincipalRoles("paginationRoleA", "paginationRoleB");
    assertPaginatesOneEntityPerPage(List.of(), PolarisEntityType.PRINCIPAL_ROLE, NULL_SUBTYPE);
  }

  /** Covers both catalog content listings: the catalog root and the children of a namespace. */
  @Test
  public void paginationResumesFromEntityIdInCatalogContent() {
    var catalog =
        metaStore
            .createCatalog(
                callContext,
                new PolarisBaseEntity(
                    PolarisEntityConstants.getNullId(),
                    metaStore.generateNewEntityId(callContext).getId(),
                    PolarisEntityType.CATALOG,
                    PolarisEntitySubType.NULL_SUBTYPE,
                    PolarisEntityConstants.getRootEntityId(),
                    "paginationCatalog"),
                List.of())
            .getCatalog();
    var namespaces = new HashMap<String, PolarisBaseEntity>();
    for (var name : List.of("a", "b", "c")) {
      namespaces.put(
          name,
          createEntity(
                  List.of(catalog),
                  PolarisEntityType.NAMESPACE,
                  PolarisEntitySubType.NULL_SUBTYPE,
                  name,
                  Map.of())
              .getEntity());
    }
    var nsB = namespaces.get("b");
    // Tables before and after "b" in the index, plus a child namespace of "b" with its own table,
    // so that resuming within "b" has to respect both the prefix and the direct-child level.
    createTables(List.of(catalog, namespaces.get("a")), "x");
    createTables(List.of(catalog, nsB), "t1", "t2", "t3");
    createTables(List.of(catalog, namespaces.get("c")), "y");
    var child =
        createEntity(
                List.of(catalog, nsB),
                PolarisEntityType.NAMESPACE,
                PolarisEntitySubType.NULL_SUBTYPE,
                "child",
                Map.of())
            .getEntity();
    createTables(List.of(catalog, nsB, child), "deep");

    assertPaginatesOneEntityPerPage(
        List.of(catalog), PolarisEntityType.NAMESPACE, PolarisEntitySubType.ANY_SUBTYPE);
    assertPaginatesOneEntityPerPage(
        List.of(catalog, nsB), PolarisEntityType.TABLE_LIKE, PolarisEntitySubType.ANY_SUBTYPE);
  }

  /**
   * Pages through a listing one entity at a time and checks that it returns the same entities, in
   * the same order, as reading everything at once.
   */
  private void assertPaginatesOneEntityPerPage(
      List<PolarisBaseEntity> catalogPath,
      PolarisEntityType entityType,
      PolarisEntitySubType entitySubType) {
    @SuppressWarnings({"unchecked", "rawtypes"})
    var path = (List<PolarisEntityCore>) (List) catalogPath;
    var expected =
        metaStore
            .listFullEntities(
                callContext, path, entityType, entitySubType, PageToken.readEverything())
            .items()
            .stream()
            .map(PolarisBaseEntity::getName)
            .toList();
    assertThat(expected).hasSizeGreaterThan(1);

    var paged = new ArrayList<String>();
    var pages = 0;
    var request = PageToken.fromLimit(1);
    while (true) {
      var page = metaStore.listFullEntities(callContext, path, entityType, entitySubType, request);
      pages++;
      // Fail instead of looping forever if a page does not advance.
      assertThat(pages).isLessThanOrEqualTo(expected.size());
      page.items().forEach(entity -> paged.add(entity.getName()));
      if (page.encodedResponseToken() == null) {
        break;
      }
      request = PageToken.build(page.encodedResponseToken(), null, -1, () -> true);
    }
    assertThat(paged).containsExactlyElementsOf(expected);
    // One entity per page, so every page but the last resumed from a token.
    assertThat(pages).isEqualTo(expected.size());
  }

  private void createTables(List<PolarisBaseEntity> catalogPath, String... names) {
    for (var name : names) {
      assertThat(
              createEntity(
                      catalogPath,
                      PolarisEntityType.TABLE_LIKE,
                      PolarisEntitySubType.ICEBERG_TABLE,
                      name,
                      Map.of())
                  .isSuccess())
          .isTrue();
    }
  }

  private void createPrincipalRoles(String... names) {
    for (var name : names) {
      var role =
          new PolarisBaseEntity(
              PolarisEntityConstants.getNullId(),
              metaStore.generateNewEntityId(callContext).getId(),
              PolarisEntityType.PRINCIPAL_ROLE,
              PolarisEntitySubType.NULL_SUBTYPE,
              PolarisEntityConstants.getRootEntityId(),
              name);
      assertThat(metaStore.createEntityIfNotExists(callContext, null, role).isSuccess()).isTrue();
    }
  }

  @Test
  public void rotatePrincipalSecretsWhenClientIdIndexIsStriped() {
    Persistence persistence = realmPersistenceFactory.newBuilder().realmId(realmId).build();

    // Create principals until the by-client-id index spills out of the embedded region, so that
    // client-id keys of existing principals live in stripes rather than in the embedded index.
    CreatePrincipalResult first = null;
    int created = 0;
    while (created < 4000) {
      PrincipalEntity entity =
          new PrincipalEntity.Builder()
              .setId(metaStore.generateNewEntityId(callContext).getId())
              .setName("rotate_principal_" + created)
              .setCreateTimestamp(System.currentTimeMillis())
              .build();
      CreatePrincipalResult result = metaStore.createPrincipal(callContext, entity);
      assertThat(result.isSuccess()).isTrue();
      if (first == null) {
        first = result;
      }
      created++;
      if (created % 50 == 0 && clientIdIndexIsStriped(persistence)) {
        break;
      }
    }

    assertThat(clientIdIndexIsStriped(persistence))
        .describedAs(
            "by-client-id index should have spilled to stripes after %d principals", created)
        .isTrue();

    // Rotating keeps the same client ID, so the mutation removes and re-adds the same index key.
    var secrets = first.getPrincipalSecrets();
    var rotated =
        metaStore.rotatePrincipalSecrets(
            callContext,
            secrets.getPrincipalClientId(),
            first.getPrincipal().getId(),
            secrets.getMainSecretHash());

    assertThat(rotated.isSuccess()).isTrue();
    assertThat(rotated.getPrincipalSecrets().getPrincipalClientId())
        .isEqualTo(secrets.getPrincipalClientId());
  }

  @Test
  public void bootstrapReportsARealmThatWasAlreadyBootstrapped() {
    String realmId = "bootstrapTwiceRealm";

    var first = metaStoreManagerFactory.bootstrapRealms(List.of(realmId), RootCredentialsSet.EMPTY);
    assertThat(first).containsOnlyKeys(realmId);
    assertThat(first.get(realmId).isSuccess()).isTrue();

    // The second run must say so rather than returning nothing, which the admin tool would
    // otherwise report as a successful bootstrap of no realms at all.
    var second =
        metaStoreManagerFactory.bootstrapRealms(List.of(realmId), RootCredentialsSet.EMPTY);
    assertThat(second).containsOnlyKeys(realmId);
    assertThat(second.get(realmId).isSuccess()).isFalse();
    assertThat(second.get(realmId).alreadyExists()).isTrue();
  }

  /**
   * Every status for which {@code needsBootstrap()} is false must be reported. A realm that is
   * already set up is an already-exists result, which the admin tool accepts; one that is purging
   * or purged can never be bootstrapped and must be a failure, which it does not.
   */
  @ParameterizedTest
  @CsvSource({"ACTIVE,true", "INACTIVE,true", "PURGING,false", "PURGED,false"})
  public void bootstrapReportsEveryRealmItCannotBootstrap(
      RealmDefinition.RealmStatus status, boolean alreadyBootstrapped) {
    String realmId = "bootstrapStatus" + status;
    driveRealmTo(realmId, status);

    var result =
        metaStoreManagerFactory.bootstrapRealms(List.of(realmId), RootCredentialsSet.EMPTY);

    assertThat(result).containsOnlyKeys(realmId);
    assertThat(result.get(realmId).isSuccess()).isFalse();
    assertThat(result.get(realmId).alreadyExists()).isEqualTo(alreadyBootstrapped);
  }

  private void driveRealmTo(String realmId, RealmDefinition.RealmStatus target) {
    var realm = realmManagement.create(realmId);
    for (var status :
        List.of(
            RealmDefinition.RealmStatus.LOADING,
            RealmDefinition.RealmStatus.ACTIVE,
            RealmDefinition.RealmStatus.INACTIVE,
            RealmDefinition.RealmStatus.PURGING,
            RealmDefinition.RealmStatus.PURGED)) {
      realm =
          realmManagement.update(
              realm, RealmDefinition.builder().from(realm).status(status).build());
      if (status == target) {
        return;
      }
    }
  }

  private static boolean clientIdIndexIsStriped(Persistence persistence) {
    return persistence
        .fetchReferenceHead(PrincipalsObj.PRINCIPALS_REF_NAME, PrincipalsObj.class)
        .map(principals -> !principals.byClientId().stripes().isEmpty())
        .orElse(false);
  }

  @Test
  public void commitCatalogChangeRetriesWithLiveStateOnConcurrentConflict() {
    long catalogId = createCatalogForCommit("commitCatalogChangeRetryCatalog");
    var executor = catalogChangeCommitter();

    var attempts = new AtomicInteger();
    var sawConcurrentEntityOnAttempt = new AtomicInteger(-1);

    var wrapper =
        new CatalogChangeCommitterWrapper<String>(
            (state, ref, byName, byId, changes, locations) -> {
              int attempt = attempts.incrementAndGet();
              if (attempt == 1) {
                // Simulate a write from a different Polaris node landing between this attempt
                // reading live state and this commit's own CAS - bypassing the in-process
                // synchronizingLocally() lock that commitCatalogChange() itself uses.
                writeConcurrentCatalogRole(catalogId, "concurrentRole");
              } else if (byName.get(key("concurrentRole")) != null) {
                sawConcurrentEntityOnAttempt.set(attempt);
              }

              writeCatalogRole(state, catalogId, byName, byId, changes, "ownRole");

              return new ChangeResult.CommitChange<>("ok");
            });

    var result = executor.commitCatalogChange(catalogId, String.class, wrapper);

    assertThat(result).isEqualTo("ok");
    // A single attempt would mean the conflicting write never forced a retry, which would defeat
    // the point of this test: proving the caller-supplied wrapper re-evaluates against live state
    // rather than a snapshot taken before the first attempt.
    soft.assertThat(attempts.get()).isGreaterThanOrEqualTo(2);
    soft.assertThat(sawConcurrentEntityOnAttempt.get()).isGreaterThanOrEqualTo(2);

    // Both the competing write and the caller's own change must have landed and remain readable -
    // a retry must merge with live state, not silently drop or overwrite it.
    var nameToObjRef =
        fetchCatalogState(catalogId)
            .map(CatalogStateObj::nameToObjRef)
            .map(c -> c.indexForRead(readPersistence(), OBJ_REF_SERIALIZER))
            .orElseThrow();
    soft.assertThat(nameToObjRef.get(key("concurrentRole"))).isNotNull();
    soft.assertThat(nameToObjRef.get(key("ownRole"))).isNotNull();
  }

  @Test
  public void commitCatalogChangeLeavesStateUnchangedWhenCallbackThrows() {
    long catalogId = createCatalogForCommit("commitCatalogChangeThrowCatalog");
    var stateBefore = fetchCatalogState(catalogId);
    var failure = new IllegalStateException("callback failed after staging changes");

    var wrapper =
        new CatalogChangeCommitterWrapper<String>(
            (state, ref, byName, byId, changes, locations) -> {
              writeCatalogRole(state, catalogId, byName, byId, changes, "stagedRole");
              throw failure;
            });

    assertThatThrownBy(
            () -> catalogChangeCommitter().commitCatalogChange(catalogId, String.class, wrapper))
        .isSameAs(failure);
    soft.assertThat(fetchCatalogState(catalogId)).isEqualTo(stateBefore);
  }

  @Test
  public void commitCatalogChangeReturnsResultWithoutCommittingOnNoChange() {
    long catalogId = createCatalogForCommit("commitCatalogChangeNoChangeCatalog");
    var stateBefore = fetchCatalogState(catalogId);

    var wrapper =
        new CatalogChangeCommitterWrapper<String>(
            (state, ref, byName, byId, changes, locations) -> {
              writeCatalogRole(state, catalogId, byName, byId, changes, "stagedRole");
              return new ChangeResult.NoChange<>("unchanged");
            });

    var result = catalogChangeCommitter().commitCatalogChange(catalogId, String.class, wrapper);

    soft.assertThat(result).isEqualTo("unchanged");
    soft.assertThat(fetchCatalogState(catalogId)).isEqualTo(stateBefore);
  }

  @Test
  public void commitCatalogChangeRejectsInvalidCatalogId() {
    var wrapper =
        new CatalogChangeCommitterWrapper<String>((state, ref, byName, byId, changes, locations) ->
            new ChangeResult.NoChange<>("unchanged"));

    assertThatThrownBy(
            () -> catalogChangeCommitter().commitCatalogChange(0L, String.class, wrapper))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("Invalid catalog ID 0");
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void commitCatalogChangeRejectsNullResult(boolean commitChange) {
    long catalogId = createCatalogForCommit("commitCatalogChangeNullResultCatalog-" + commitChange);
    var stateBefore = fetchCatalogState(catalogId);

    var wrapper =
        new CatalogChangeCommitterWrapper<String>(
            (state, ref, byName, byId, changes, locations) -> {
              writeCatalogRole(state, catalogId, byName, byId, changes, "stagedRole");
              return commitChange
                  ? new ChangeResult.CommitChange<>(null)
                  : new ChangeResult.NoChange<>(null);
            });

    assertThatThrownBy(
            () -> catalogChangeCommitter().commitCatalogChange(catalogId, String.class, wrapper))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Catalog change callback returned a null result");
    soft.assertThat(fetchCatalogState(catalogId)).isEqualTo(stateBefore);
  }

  @Test
  public void updateWithLostReplySucceeds() {
    var catalog = createCatalogForLostReply();
    var tableA = createTableForLostReply(catalog, "tableA");
    var tableB = createTableForLostReply(catalog, "tableB");
    var path = List.<PolarisEntityCore>of(catalog);

    var updated =
        metaStore.updateEntityPropertiesIfNotChanged(
            losingNextReply(), path, withProperty(tableA, "first"));
    assertThat(updated.getReturnStatus()).isEqualTo(BaseResult.ReturnStatus.SUCCESS);
    soft.assertThat(updated.getEntity().getEntityVersion())
        .isEqualTo(tableA.getEntityVersion() + 1);

    // The change of a multi-table transaction
    var both =
        metaStore.updateEntitiesPropertiesIfNotChanged(
            losingNextReply(),
            List.of(
                new EntityWithPath(path, withProperty(updated.getEntity(), "second")),
                new EntityWithPath(path, withProperty(tableB, "second"))));
    assertThat(both.getReturnStatus()).isEqualTo(BaseResult.ReturnStatus.SUCCESS);
    for (var table : List.of(tableA, tableB)) {
      soft.assertThat(
              metaStore
                  .loadEntity(
                      newCallContext(readPersistence()),
                      catalog.getId(),
                      table.getId(),
                      PolarisEntityType.TABLE_LIKE)
                  .getEntity()
                  .getPropertiesAsMap())
          .containsEntry("key", "second");
    }
  }

  @Test
  public void renameWithLostReplySucceeds() {
    var catalog = createCatalogForLostReply();
    var table = createTableForLostReply(catalog, "table");
    var path = List.<PolarisEntityCore>of(catalog);

    var renamed =
        metaStore.renameEntity(
            losingNextReply(),
            path,
            table,
            null,
            new PolarisEntity.Builder(PolarisEntity.of(table)).setName("renamed").build());

    assertThat(renamed.getReturnStatus()).isEqualTo(BaseResult.ReturnStatus.SUCCESS);
    soft.assertThat(renamed.getEntity())
        .extracting(PolarisBaseEntity::getName)
        .isEqualTo("renamed");
  }

  @Test
  public void purgeWithLostReplyCreatesCleanupTask() {
    var catalog = createCatalogForLostReply();
    var table = createTableForLostReply(catalog, "table");

    var dropped =
        metaStore.dropEntityIfExists(losingNextReply(), List.of(catalog), table, Map.of(), true);

    soft.assertThat(dropped.getReturnStatus()).isEqualTo(BaseResult.ReturnStatus.SUCCESS);
    soft.assertThat(dropped.getCleanupTaskId()).isNotNull();
    soft.assertThat(
            metaStore
                .listFullEntities(
                    newCallContext(readPersistence()),
                    null,
                    PolarisEntityType.TASK,
                    NULL_SUBTYPE,
                    PageToken.readEverything())
                .items())
        .extracting(PolarisBaseEntity::getName)
        .containsExactly("entityCleanup_" + table.getId());
  }

  @Test
  public void createPrincipalWithLostReplyReturnsSecret() {
    var created = createPrincipalForLostReply(losingNextReply());

    var secrets = created.getPrincipalSecrets();
    soft.assertThat(secrets.getMainSecret()).isNotNull();
    soft.assertThat(
            metaStore
                .loadPrincipalSecrets(
                    newCallContext(readPersistence()), secrets.getPrincipalClientId())
                .getPrincipalSecrets()
                .getCredentialsVersionForSecret(secrets.getMainSecret()))
        .isPresent();
  }

  @Test
  public void revokeWithLostReplySucceeds() {
    var catalog = createCatalogForLostReply();
    var table = createTableForLostReply(catalog, "table");
    var role =
        createEntity(
                List.of(catalog), PolarisEntityType.CATALOG_ROLE, NULL_SUBTYPE, "role", Map.of())
            .getEntity();
    var path = List.<PolarisEntityCore>of(catalog);
    metaStore.grantPrivilegeOnSecurableToRole(
        callContext, role, path, table, PolarisPrivilege.TABLE_READ_DATA);

    var revoked =
        metaStore.revokePrivilegeOnSecurableFromRole(
            losingNextReply(), role, path, table, PolarisPrivilege.TABLE_READ_DATA);

    soft.assertThat(revoked.getReturnStatus()).isEqualTo(BaseResult.ReturnStatus.SUCCESS);
  }

  /**
   * The policy is dropped while the outcome of its attachment is unknown, and the attachment is
   * applied after the retry has checked the policy. It must not be reported as failed.
   */
  @Test
  public void attachmentAppliedAfterPolicyWasDroppedIsNotReportedAsFailed() {
    var catalog = createCatalogForLostReply();
    var table = createTableForLostReply(catalog, "table");
    var policy =
        PolicyEntity.of(
            createEntity(
                    List.of(catalog),
                    PolarisEntityType.POLICY,
                    NULL_SUBTYPE,
                    "policy",
                    Map.of(
                        "policy-type-code",
                        Integer.toString(PredefinedPolicyTypes.DATA_COMPACTION.getCode())))
                .getEntity());
    var path = List.<PolarisEntityCore>of(catalog);

    var attached =
        metaStore.attachPolicyToEntity(
            delayingNextUpdate(
                POLICY_MAPPINGS_REF_NAME,
                () ->
                    assertThat(
                            metaStore
                                .dropEntityIfExists(
                                    callContext, List.of(catalog), policy, Map.of(), false)
                                .getReturnStatus())
                        .isEqualTo(BaseResult.ReturnStatus.SUCCESS)),
            path,
            table,
            path,
            policy,
            Map.of());

    soft.assertThat(attached.getReturnStatus()).isEqualTo(BaseResult.ReturnStatus.SUCCESS);
  }

  private PolarisBaseEntity createCatalogForLostReply() {
    var catalogId = createCatalogForCommit("lostReplyCatalog");
    return metaStore.loadEntity(callContext, 0L, catalogId, CATALOG).getEntity();
  }

  private PolarisBaseEntity createTableForLostReply(PolarisBaseEntity catalog, String name) {
    return createEntity(
            List.of(catalog),
            PolarisEntityType.TABLE_LIKE,
            PolarisEntitySubType.ICEBERG_TABLE,
            name,
            Map.of())
        .getEntity();
  }

  private CreatePrincipalResult createPrincipalForLostReply(PolarisCallContext callCtx) {
    return metaStore.createPrincipal(
        callCtx,
        new PrincipalEntity.Builder()
            .setId(metaStore.generateNewEntityId(callCtx).getId())
            .setName("lostReplyPrincipal")
            .setCreateTimestamp(1L)
            .build());
  }

  private static PolarisBaseEntity withProperty(PolarisBaseEntity entity, String value) {
    return new PolarisBaseEntity.Builder(entity).propertiesAsMap(Map.of("key", value)).build();
  }

  private PolarisCallContext newCallContext(Persistence persistence) {
    return new PolarisCallContext(
        realmContext, new NoSqlMetaStore(persistence, privileges), configurationSource);
  }

  /**
   * Returns a call context whose first reference update is applied, but fails with an unknown
   * outcome, like a lost reply from the database.
   */
  private PolarisCallContext losingNextReply() {
    var lost = new AtomicBoolean();
    return newCallContext((method, args, invocation) -> {
      var result = invocation.call();
      if (method.equals("updateReference") && lost.compareAndSet(false, true)) {
        assertThat(result).isEqualTo(true);
        throw new UnknownOperationResultException("simulated lost reply", null);
      }
      return result;
    });
  }

  /**
   * Returns a call context whose first update of the given reference fails with an unknown outcome.
   * Then it runs {@code afterFailure}. The database applies the update only after the first retry
   * has read the reference.
   */
  private PolarisCallContext delayingNextUpdate(String refName, Runnable afterFailure) {
    var delayed = new AtomicReference<Callable<Object>>();
    var reads = new AtomicInteger();
    return newCallContext((method, args, invocation) -> {
      if (method.equals("updateReference")
          && ((Reference) args[1]).name().equals(refName)
          && delayed.compareAndSet(null, invocation)) {
        afterFailure.run();
        throw new UnknownOperationResultException("simulated lost reply", null);
      }
      if (method.equals("fetchReference")
          && args[1].equals(refName)
          && delayed.get() != null
          && reads.incrementAndGet() == 2) {
        assertThat(delayed.get().call()).isEqualTo(true);
      }
      return invocation.call();
    });
  }

  @FunctionalInterface
  private interface BackendCall {
    Object run(String method, Object[] args, Callable<Object> invocation) throws Throwable;
  }

  private PolarisCallContext newCallContext(BackendCall backendCall) {
    return newCallContext(
        realmPersistenceFactory
            .newBuilder()
            .realmId(realmId)
            .backendWrapper(backend ->
                (Backend)
                    Proxy.newProxyInstance(
                        Backend.class.getClassLoader(),
                        new Class<?>[] {Backend.class},
                        (proxy, method, args) -> {
                          try {
                            return backendCall.run(
                                method.getName(), args, () -> method.invoke(backend, args));
                          } catch (InvocationTargetException e) {
                            throw e.getCause();
                          }
                        }))
            .build());
  }

  private long createCatalogForCommit(String name) {
    PolarisBaseEntity catalog =
        new PolarisBaseEntity(
            PolarisEntityConstants.getNullId(),
            metaStore.generateNewEntityId(callContext).getId(),
            PolarisEntityType.CATALOG,
            PolarisEntitySubType.NULL_SUBTYPE,
            PolarisEntityConstants.getRootEntityId(),
            name);
    CreateCatalogResult catalogCreated = metaStore.createCatalog(callContext, catalog, List.of());
    assertThat(catalogCreated).isNotNull();
    return catalogCreated.getCatalog().getId();
  }

  private SupportsCatalogChangeCommit catalogChangeCommitter() {
    assertThat(callContext.getMetaStore()).isInstanceOf(SupportsCatalogChangeCommit.class);
    return (SupportsCatalogChangeCommit) callContext.getMetaStore();
  }

  private Persistence readPersistence() {
    return realmPersistenceFactory.newBuilder().realmId(realmId).build();
  }

  private Optional<CatalogStateObj> fetchCatalogState(long catalogId) {
    return readPersistence()
        .fetchReferenceHead(
            format(CATALOG_STATE_REF_NAME_PATTERN, catalogId), CatalogStateObj.class);
  }

  /**
   * Writes a {@link CatalogRoleObj} and registers it in all three catalog-content indexes (name,
   * stable-id, and change log) the way a real entity mutation would, so the committed catalog state
   * stays internally consistent.
   */
  private static void writeCatalogRole(
      CommitterState<CatalogStateObj, String> state,
      long catalogId,
      UpdatableIndex<ObjRef> byName,
      UpdatableIndex<IndexKey> byId,
      UpdatableIndex<Change> changes,
      String roleName) {
    var persistence = state.persistence();
    var now = persistence.currentInstant();
    var stableId = persistence.generateId();
    var role =
        CatalogRoleObj.builder()
            .id(persistence.generateId())
            .name(roleName)
            .createTimestamp(now)
            .updateTimestamp(now)
            .stableId(stableId)
            .parentStableId(catalogId)
            .build();
    var nameKey = key(roleName);
    state.writeOrReplace(roleName, role);
    byName.put(nameKey, objRef(role));
    byId.put(key(stableId), nameKey);
    changes.put(nameKey, ChangeAdd.builder().build());
  }

  /**
   * Commits a {@link CatalogRoleObj} to the given catalog's content reference using a brand-new,
   * non-{@code synchronizingLocally()} committer - simulating a write from another Polaris node
   * that does not participate in this JVM's in-process commit lock.
   */
  private void writeConcurrentCatalogRole(long catalogId, String roleName) {
    var sidePersistence = realmPersistenceFactory.newBuilder().realmId(realmId).build();
    var committer =
        sidePersistence.createCommitter(
            format(CATALOG_STATE_REF_NAME_PATTERN, catalogId), CatalogStateObj.class, String.class);
    var sideResult =
        committer
            .commitRuntimeException(
                new CatalogChangeCommitterWrapper<String>(
                    (state, ref, byName, byId, changes, locations) -> {
                      writeCatalogRole(state, catalogId, byName, byId, changes, roleName);
                      return new ChangeResult.CommitChange<>("ok");
                    }))
            .orElseThrow();
    assertThat(sideResult).isEqualTo("ok");
  }

  @Test
  public void overlappingLocations() {
    PolarisBaseEntity catalog =
        new PolarisBaseEntity(
            PolarisEntityConstants.getNullId(),
            metaStore.generateNewEntityId(callContext).getId(),
            PolarisEntityType.CATALOG,
            PolarisEntitySubType.NULL_SUBTYPE,
            PolarisEntityConstants.getRootEntityId(),
            "overlappingLocations");
    CreateCatalogResult catalogCreated = metaStore.createCatalog(callContext, catalog, List.of());
    assertThat(catalogCreated).isNotNull();
    catalog = catalogCreated.getCatalog();

    var nsFoo =
        createEntity(
            List.of(catalog),
            PolarisEntityType.NAMESPACE,
            PolarisEntitySubType.NULL_SUBTYPE,
            "ns2",
            Map.of(ENTITY_BASE_LOCATION, "s3://bucket/foo/"));
    assertThat(nsFoo).extracting(EntityResult::isSuccess, BOOLEAN).isTrue();

    // Test parent namespace overlap detection for a new child location.
    // This case was not detected by the original NoSQL implementation.
    soft.assertThat(
            metaStore.hasOverlappingSiblings(
                callContext,
                new NamespaceEntity.Builder(Namespace.of("x"))
                    .setCatalogId(catalog.getId())
                    .setBaseLocation("s3://bucket/foo/newchild/")
                    .build(),
                Set.of(catalog.getId()),
                null))
        .isEqualTo(new LocationOverlapResult.Overlap("s3://bucket/foo/"));

    // With a search root, only the entities located inside it are considered.
    var newChild =
        new NamespaceEntity.Builder(Namespace.of("x"))
            .setCatalogId(catalog.getId())
            .setBaseLocation("s3://bucket/foo/newchild/")
            .build();
    soft.assertThat(
            metaStore.hasOverlappingSiblings(
                callContext,
                newChild,
                Set.of(catalog.getId()),
                StorageLocation.of("s3://bucket/foo/")))
        .isEqualTo(new LocationOverlapResult.Overlap("s3://bucket/foo/"));
    soft.assertThat(
            metaStore.hasOverlappingSiblings(
                callContext,
                newChild,
                Set.of(catalog.getId()),
                StorageLocation.of("s3://bucket/other/")))
        .isEqualTo(new LocationOverlapResult.NoOverlap());

    // The same location is a conflict, unless the entity is the persisted one (e.g. a rename).
    var renamedFoo =
        new NamespaceEntity.Builder(Namespace.of("renamed"))
            .setCatalogId(catalog.getId())
            .setBaseLocation("s3://bucket/foo/")
            .build();
    soft.assertThat(
            metaStore.hasOverlappingSiblings(
                callContext, renamedFoo, Set.of(catalog.getId()), null))
        .isEqualTo(new LocationOverlapResult.Overlap("s3://bucket/foo/"));
    var persistedFoo =
        new NamespaceEntity.Builder(Namespace.of("renamed"))
            .setId(nsFoo.getEntity().getId())
            .setCatalogId(catalog.getId())
            .setBaseLocation("s3://bucket/foo/")
            .build();
    soft.assertThat(
            metaStore.hasOverlappingSiblings(
                callContext, persistedFoo, Set.of(catalog.getId()), null))
        .isEqualTo(new LocationOverlapResult.NoOverlap());

    var nsBar =
        createEntity(
            List.of(catalog),
            PolarisEntityType.NAMESPACE,
            PolarisEntitySubType.NULL_SUBTYPE,
            "ns3",
            Map.of(ENTITY_BASE_LOCATION, "s3://bucket/bar/"));
    assertThat(nsBar).extracting(EntityResult::isSuccess, BOOLEAN).isTrue();
    var nsFoobar =
        createEntity(
            List.of(catalog),
            PolarisEntityType.NAMESPACE,
            PolarisEntitySubType.NULL_SUBTYPE,
            "foobar",
            Map.of(ENTITY_BASE_LOCATION, "s3://bucket/foo/bar/"));
    assertThat(nsFoobar).extracting(EntityResult::isSuccess, BOOLEAN).isTrue();
    var nsFoobar2 =
        createEntity(
            List.of(catalog),
            PolarisEntityType.NAMESPACE,
            PolarisEntitySubType.NULL_SUBTYPE,
            "foobar2",
            // Same location again
            Map.of(ENTITY_BASE_LOCATION, "s3://bucket/foo/bar/"));
    assertThat(nsFoobar2).extracting(EntityResult::isSuccess, BOOLEAN).isTrue();

    soft.assertThat(
            metaStore.hasOverlappingSiblings(
                callContext,
                new NamespaceEntity.Builder(Namespace.of("x"))
                    .setCatalogId(catalog.getId())
                    .setBaseLocation("s3://bucket/foo/")
                    .build(),
                Set.of(catalog.getId()),
                null))
        .isEqualTo(new LocationOverlapResult.Overlap("s3://bucket/foo/"));

    for (var check :
        List.of(
            "s3://bucket/foo/bar",
            "s3://bucket/foo/bar/",
            "s3a://bucket/foo/bar/",
            "gs://bucket/foo/bar/")) {
      soft.assertThat(
              metaStore.hasOverlappingSiblings(
                  callContext,
                  new NamespaceEntity.Builder(Namespace.of("x"))
                      .setCatalogId(catalog.getId())
                      .setBaseLocation(check)
                      .build(),
                  Set.of(catalog.getId()),
                  null))
          .isEqualTo(new LocationOverlapResult.Overlap("s3://bucket/foo/bar/"));
    }

    soft.assertThat(
            metaStore.hasOverlappingSiblings(
                callContext,
                new NamespaceEntity.Builder(Namespace.of("x"))
                    .setCatalogId(catalog.getId())
                    .setBaseLocation("s3://other/data/stuff/")
                    .build(),
                Set.of(catalog.getId()),
                null))
        .isEqualTo(new LocationOverlapResult.NoOverlap());

    // Drop one of the entities with the duplicate base location
    metaStore.dropEntityIfExists(callContext, List.of(catalog), nsFoobar.getEntity(), null, false);
    // Must still report an overlap
    soft.assertThat(
            metaStore.hasOverlappingSiblings(
                callContext,
                new NamespaceEntity.Builder(Namespace.of("x"))
                    .setCatalogId(catalog.getId())
                    .setBaseLocation("s3://bucket/foo/bar")
                    .build(),
                Set.of(catalog.getId()),
                null))
        .isEqualTo(new LocationOverlapResult.Overlap("s3://bucket/foo/bar/"));

    // Drop one of the entities with the duplicate base location
    metaStore.dropEntityIfExists(callContext, List.of(catalog), nsFoobar2.getEntity(), null, false);

    // Drop the parent too so the final "no overlap" check for a bar location is clean.
    metaStore.dropEntityIfExists(callContext, List.of(catalog), nsFoo.getEntity(), null, false);

    // No more overlaps
    soft.assertThat(
            metaStore.hasOverlappingSiblings(
                callContext,
                new NamespaceEntity.Builder(Namespace.of("x"))
                    .setCatalogId(catalog.getId())
                    .setBaseLocation("s3://bucket/foo/bar")
                    .build(),
                Set.of(catalog.getId()),
                null))
        .isEqualTo(new LocationOverlapResult.NoOverlap());
  }

  @Test
  void attachPolicyAcceptsParametersWithinSerializedSizeLimit() {
    var catalog =
        new PolarisBaseEntity(
            PolarisEntityConstants.getNullId(),
            metaStore.generateNewEntityId(callContext).getId(),
            PolarisEntityType.CATALOG,
            PolarisEntitySubType.NULL_SUBTYPE,
            PolarisEntityConstants.getRootEntityId(),
            "policyMappingLimitCatalog");
    var catalogCreated = metaStore.createCatalog(callContext, catalog, List.of());
    assertThat(catalogCreated).isNotNull();
    catalog = catalogCreated.getCatalog();

    var namespaceResult =
        createEntity(
            List.of(catalog),
            PolarisEntityType.NAMESPACE,
            PolarisEntitySubType.NULL_SUBTYPE,
            "ns",
            Map.of());
    assertThat(namespaceResult.isSuccess()).isTrue();
    var namespace = namespaceResult.getEntity();

    var tableResult =
        createEntity(
            List.of(catalog, namespace),
            PolarisEntityType.TABLE_LIKE,
            PolarisEntitySubType.ICEBERG_TABLE,
            "tbl",
            Map.of());
    assertThat(tableResult.isSuccess()).isTrue();
    var table = tableResult.getEntity();

    var policyResult =
        createEntity(
            List.of(catalog, namespace),
            PolarisEntityType.POLICY,
            PolarisEntitySubType.NULL_SUBTYPE,
            "policy",
            Map.of(
                "policy-type-code",
                Integer.toString(PredefinedPolicyTypes.DATA_COMPACTION.getCode())));
    assertThat(policyResult.isSuccess()).isTrue();
    var policy = PolicyEntity.of(policyResult.getEntity());

    var parameters = policyMappingParameters(50);
    assertThat(serializedPolicyMappingSize(parameters))
        .isLessThanOrEqualTo(MAX_POLICY_MAPPING_INDEX_VALUE_SIZE);

    var attachResult =
        metaStore.attachPolicyToEntity(
            callContext,
            List.of(catalog, namespace),
            table,
            List.of(catalog, namespace),
            policy,
            parameters);

    assertThat(attachResult.isSuccess()).isTrue();
    assertThat(attachResult.getPolicyMappingRecord()).isNotNull();
    assertThat(attachResult.getPolicyMappingRecord().getParametersAsMap())
        .containsExactlyEntriesOf(parameters);

    var loadResult =
        metaStore.loadPoliciesOnEntityByType(
            callContext, table, PredefinedPolicyTypes.DATA_COMPACTION);
    assertThat(loadResult.isSuccess()).isTrue();
    assertThat(loadResult.getEntities()).hasSize(1);
    assertThat(loadResult.getPolicyMappingRecords())
        .singleElement()
        .satisfies(
            record -> assertThat(record.getParametersAsMap()).containsExactlyEntriesOf(parameters));
  }

  @Test
  void dropPolicyChecksMappingsAttachedAfterTheSessionReadThem() {
    var catalog =
        new PolarisBaseEntity(
            PolarisEntityConstants.getNullId(),
            metaStore.generateNewEntityId(callContext).getId(),
            PolarisEntityType.CATALOG,
            PolarisEntitySubType.NULL_SUBTYPE,
            PolarisEntityConstants.getRootEntityId(),
            "dropPolicyCatalog");
    catalog = metaStore.createCatalog(callContext, catalog, List.of()).getCatalog();
    var namespace =
        createEntity(
                List.of(catalog),
                PolarisEntityType.NAMESPACE,
                PolarisEntitySubType.NULL_SUBTYPE,
                "ns",
                Map.of())
            .getEntity();
    var table =
        createEntity(
                List.of(catalog, namespace),
                PolarisEntityType.TABLE_LIKE,
                PolarisEntitySubType.ICEBERG_TABLE,
                "tbl",
                Map.of())
            .getEntity();
    var policy =
        PolicyEntity.of(
            createEntity(
                    List.of(catalog, namespace),
                    PolarisEntityType.POLICY,
                    PolarisEntitySubType.NULL_SUBTYPE,
                    "policy",
                    Map.of(
                        "policy-type-code",
                        Integer.toString(PredefinedPolicyTypes.DATA_COMPACTION.getCode())))
                .getEntity());

    // Another session (request) reads the policy mappings before the policy gets attached.
    var otherSession =
        new PolarisCallContext(
            realmContext,
            metaStoreManagerFactory.getOrCreateSession(realmContext),
            configurationSource);
    assertThat(metaStore.loadPoliciesOnEntity(otherSession, table).getPolicyMappingRecords())
        .isEmpty();

    assertThat(
            metaStore
                .attachPolicyToEntity(
                    callContext,
                    List.of(catalog, namespace),
                    table,
                    List.of(catalog, namespace),
                    policy,
                    Map.of())
                .isSuccess())
        .isTrue();

    assertThat(
            metaStore.dropEntityIfExists(
                otherSession, List.of(catalog, namespace), policy, null, false))
        .extracting(BaseResult::getReturnStatus)
        .isEqualTo(BaseResult.ReturnStatus.POLICY_HAS_MAPPINGS);
  }

  @Test
  void dropCatalogChecksNamespacesCreatedAfterTheSessionReadThem() {
    var catalog =
        new PolarisBaseEntity(
            PolarisEntityConstants.getNullId(),
            metaStore.generateNewEntityId(callContext).getId(),
            PolarisEntityType.CATALOG,
            PolarisEntitySubType.NULL_SUBTYPE,
            PolarisEntityConstants.getRootEntityId(),
            "dropCatalogCatalog");
    catalog = metaStore.createCatalog(callContext, catalog, List.of()).getCatalog();

    // Another session (request) reads the catalog content before the namespace gets created.
    var otherSession =
        new PolarisCallContext(
            realmContext,
            metaStoreManagerFactory.getOrCreateSession(realmContext),
            configurationSource);
    assertThat(
            metaStore
                .listFullEntities(
                    otherSession,
                    List.<PolarisEntityCore>of(catalog),
                    PolarisEntityType.NAMESPACE,
                    PolarisEntitySubType.ANY_SUBTYPE,
                    PageToken.readEverything())
                .items())
        .isEmpty();

    assertThat(
            createEntity(
                List.of(catalog),
                PolarisEntityType.NAMESPACE,
                PolarisEntitySubType.NULL_SUBTYPE,
                "ns",
                Map.of()))
        .extracting(EntityResult::isSuccess, BOOLEAN)
        .isTrue();

    assertThat(metaStore.dropEntityIfExists(otherSession, null, catalog, Map.of(), false))
        .extracting(BaseResult::getReturnStatus)
        .isEqualTo(BaseResult.ReturnStatus.NAMESPACE_NOT_EMPTY);
  }

  @ParameterizedTest
  @ValueSource(strings = {"rename", "move", "recreate"})
  void dropDoesNotApplyToTableNoLongerAtTheNameTheCallerRead(String change) {
    var catalog =
        new PolarisBaseEntity(
            PolarisEntityConstants.getNullId(),
            metaStore.generateNewEntityId(callContext).getId(),
            PolarisEntityType.CATALOG,
            PolarisEntitySubType.NULL_SUBTYPE,
            PolarisEntityConstants.getRootEntityId(),
            "dropTableCatalog");
    catalog = metaStore.createCatalog(callContext, catalog, List.of()).getCatalog();
    var ns1 =
        createEntity(
                List.of(catalog),
                PolarisEntityType.NAMESPACE,
                PolarisEntitySubType.NULL_SUBTYPE,
                "ns1",
                Map.of())
            .getEntity();
    var ns2 =
        createEntity(
                List.of(catalog),
                PolarisEntityType.NAMESPACE,
                PolarisEntitySubType.NULL_SUBTYPE,
                "ns2",
                Map.of())
            .getEntity();
    var table =
        createEntity(
                List.of(catalog, ns1),
                PolarisEntityType.TABLE_LIKE,
                PolarisEntitySubType.ICEBERG_TABLE,
                "tbl",
                Map.of())
            .getEntity();
    var tablePath = List.<PolarisEntityCore>of(catalog, ns1);

    // The table that exists after the change, which the drop must leave alone.
    var otherTable =
        switch (change) {
          case "rename" ->
              metaStore
                  .renameEntity(
                      callContext,
                      tablePath,
                      table,
                      tablePath,
                      new PolarisEntity.Builder(PolarisEntity.of(table)).setName("renamed").build())
                  .getEntity();
          case "move" ->
              metaStore
                  .renameEntity(
                      callContext,
                      tablePath,
                      table,
                      List.of(catalog, ns2),
                      new PolarisEntity.Builder(PolarisEntity.of(table))
                          .setParentId(ns2.getId())
                          .build())
                  .getEntity();
          case "recreate" -> {
            assertThat(metaStore.dropEntityIfExists(callContext, tablePath, table, null, false))
                .extracting(BaseResult::isSuccess, BOOLEAN)
                .isTrue();
            yield createEntity(
                    List.of(catalog, ns1),
                    PolarisEntityType.TABLE_LIKE,
                    PolarisEntitySubType.ICEBERG_TABLE,
                    "tbl",
                    Map.of())
                .getEntity();
          }
          default -> throw new IllegalArgumentException(change);
        };
    assertThat(otherTable).isNotNull();

    // Drop the table as the caller read it, before the change.
    soft.assertThat(metaStore.dropEntityIfExists(callContext, tablePath, table, Map.of(), true))
        .extracting(BaseResult::getReturnStatus, DropEntityResult::getCleanupTaskId)
        .containsExactly(BaseResult.ReturnStatus.ENTITY_NOT_FOUND, null);
    soft.assertThat(
            metaStore
                .loadEntity(
                    callContext,
                    otherTable.getCatalogId(),
                    otherTable.getId(),
                    PolarisEntityType.TABLE_LIKE)
                .getEntity())
        .extracting(PolarisBaseEntity::getEntityVersion)
        .isEqualTo(otherTable.getEntityVersion());
  }

  @Test
  void grantChecksGranteeDroppedAfterTheSessionReadIt() {
    var catalog =
        new PolarisBaseEntity(
            PolarisEntityConstants.getNullId(),
            metaStore.generateNewEntityId(callContext).getId(),
            PolarisEntityType.CATALOG,
            PolarisEntitySubType.NULL_SUBTYPE,
            PolarisEntityConstants.getRootEntityId(),
            "grantDroppedGranteeCatalog");
    catalog = metaStore.createCatalog(callContext, catalog, List.of()).getCatalog();
    var catalogAdminRole =
        metaStore
            .readEntityByName(
                callContext,
                List.of(catalog),
                PolarisEntityType.CATALOG_ROLE,
                PolarisEntitySubType.ANY_SUBTYPE,
                PolarisEntityConstants.getNameOfCatalogAdminRole())
            .getEntity();
    var principalRole =
        metaStore
            .createEntityIfNotExists(
                callContext,
                null,
                new PolarisBaseEntity(
                    PolarisEntityConstants.getNullId(),
                    metaStore.generateNewEntityId(callContext).getId(),
                    PolarisEntityType.PRINCIPAL_ROLE,
                    PolarisEntitySubType.NULL_SUBTYPE,
                    PolarisEntityConstants.getRootEntityId(),
                    "grantDroppedGranteePrincipalRole"))
            .getEntity();

    // Another session (request) reads the principal role and the catalog role before the principal
    // role gets dropped.
    var otherSession =
        new PolarisCallContext(
            realmContext,
            metaStoreManagerFactory.getOrCreateSession(realmContext),
            configurationSource);
    assertThat(
            metaStore.loadEntity(
                otherSession, 0L, principalRole.getId(), PolarisEntityType.PRINCIPAL_ROLE))
        .extracting(EntityResult::isSuccess, BOOLEAN)
        .isTrue();
    assertThat(
            metaStore.loadEntity(
                otherSession,
                catalog.getId(),
                catalogAdminRole.getId(),
                PolarisEntityType.CATALOG_ROLE))
        .extracting(EntityResult::isSuccess, BOOLEAN)
        .isTrue();

    assertThat(
            metaStore.dropEntityIfExists(callContext, null, principalRole, null, false).isSuccess())
        .isTrue();

    assertThat(
            metaStore
                .grantUsageOnRoleToGrantee(otherSession, catalog, catalogAdminRole, principalRole)
                .getReturnStatus())
        .isEqualTo(BaseResult.ReturnStatus.ENTITY_CANNOT_BE_RESOLVED);
  }

  @Test
  void attachPolicyRejectsParametersExceedingSerializedSizeLimit() {
    var catalog =
        new PolarisBaseEntity(
            PolarisEntityConstants.getNullId(),
            metaStore.generateNewEntityId(callContext).getId(),
            PolarisEntityType.CATALOG,
            PolarisEntitySubType.NULL_SUBTYPE,
            PolarisEntityConstants.getRootEntityId(),
            "policyMappingTooLargeCatalog");
    var catalogCreated = metaStore.createCatalog(callContext, catalog, List.of());
    assertThat(catalogCreated).isNotNull();
    catalog = catalogCreated.getCatalog();

    var namespaceResult =
        createEntity(
            List.of(catalog),
            PolarisEntityType.NAMESPACE,
            PolarisEntitySubType.NULL_SUBTYPE,
            "ns",
            Map.of());
    assertThat(namespaceResult.isSuccess()).isTrue();
    var namespace = namespaceResult.getEntity();

    var tableResult =
        createEntity(
            List.of(catalog, namespace),
            PolarisEntityType.TABLE_LIKE,
            PolarisEntitySubType.ICEBERG_TABLE,
            "tbl",
            Map.of());
    assertThat(tableResult.isSuccess()).isTrue();
    var table = tableResult.getEntity();

    var policyResult =
        createEntity(
            List.of(catalog, namespace),
            PolarisEntityType.POLICY,
            PolarisEntitySubType.NULL_SUBTYPE,
            "policy",
            Map.of(
                "policy-type-code",
                Integer.toString(PredefinedPolicyTypes.DATA_COMPACTION.getCode())));
    assertThat(policyResult.isSuccess()).isTrue();
    var policy = PolicyEntity.of(policyResult.getEntity());

    var parameters = policyMappingParameters(51);
    assertThat(serializedPolicyMappingSize(parameters))
        .isGreaterThan(MAX_POLICY_MAPPING_INDEX_VALUE_SIZE);

    var attachResult =
        metaStore.attachPolicyToEntity(
            callContext,
            List.of(catalog, namespace),
            table,
            List.of(catalog, namespace),
            policy,
            parameters);

    assertThat(attachResult)
        .extracting(PolicyAttachmentResult::isSuccess, PolicyAttachmentResult::getReturnStatus)
        .containsExactly(false, BaseResult.ReturnStatus.UNEXPECTED_ERROR_SIGNALED);
    assertThat(attachResult.getExtraInformation())
        .contains("Serialized policy-mapping index value size")
        .contains(String.valueOf(MAX_POLICY_MAPPING_INDEX_VALUE_SIZE));

    var loadResult = metaStore.loadPoliciesOnEntity(callContext, table);
    assertThat(loadResult)
        .extracting(
            LoadPolicyMappingsResult::isSuccess,
            LoadPolicyMappingsResult::getPolicyMappingRecords,
            LoadPolicyMappingsResult::getEntities)
        .containsExactly(true, List.of(), List.of());
  }

  @SuppressWarnings("SameParameterValue")
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void dropNonEmptyPassthroughFacadeCatalog(boolean allowDropping) {
    RealmConfigurationSource config =
        (rc, name) ->
            FeatureConfiguration.ALLOW_DROPPING_NON_EMPTY_PASSTHROUGH_FACADE_CATALOG
                    .key()
                    .equals(name)
                ? allowDropping
                : configurationSource.getConfigValue(rc, name);
    var ctx = new PolarisCallContext(realmContext, callContext.getMetaStore(), config);

    var catalog =
        new PolarisBaseEntity.Builder(
                new PolarisBaseEntity(
                    PolarisEntityConstants.getNullId(),
                    metaStore.generateNewEntityId(ctx).getId(),
                    PolarisEntityType.CATALOG,
                    PolarisEntitySubType.NULL_SUBTYPE,
                    PolarisEntityConstants.getRootEntityId(),
                    "passthroughFacade" + allowDropping))
            .internalPropertiesAsMap(
                Map.of(PolarisEntityConstants.getConnectionConfigInfoPropertyName(), "{}"))
            .build();
    catalog = metaStore.createCatalog(ctx, catalog, List.of()).getCatalog();
    assertThat(CatalogEntity.of(catalog).isPassthroughFacade()).isTrue();

    var ns =
        createEntity(
            List.of(catalog),
            PolarisEntityType.NAMESPACE,
            PolarisEntitySubType.NULL_SUBTYPE,
            "ns",
            Map.of());
    assertThat(ns).extracting(EntityResult::isSuccess, BOOLEAN).isTrue();

    var dropResult = metaStore.dropEntityIfExists(ctx, null, catalog, Map.of(), false);
    if (allowDropping) {
      assertThat(dropResult.isSuccess()).isTrue();
      assertThat(
              metaStore.readEntityByName(
                  ctx, null, CATALOG, NULL_SUBTYPE, "passthroughFacade" + allowDropping))
          .extracting(EntityResult::isSuccess, BOOLEAN)
          .isFalse();

      // The content of the dropped catalog must not leak into a new catalog with the same name.
      var newCatalog =
          new PolarisBaseEntity(
              PolarisEntityConstants.getNullId(),
              metaStore.generateNewEntityId(ctx).getId(),
              PolarisEntityType.CATALOG,
              PolarisEntitySubType.NULL_SUBTYPE,
              PolarisEntityConstants.getRootEntityId(),
              "passthroughFacade" + allowDropping);
      newCatalog = metaStore.createCatalog(ctx, newCatalog, List.of()).getCatalog();
      assertThat(
              metaStore
                  .listFullEntities(
                      ctx,
                      List.<PolarisEntityCore>of(newCatalog),
                      PolarisEntityType.NAMESPACE,
                      PolarisEntitySubType.ANY_SUBTYPE,
                      PageToken.readEverything())
                  .items())
          .isEmpty();
    } else {
      assertThat(dropResult.getReturnStatus())
          .isEqualTo(BaseResult.ReturnStatus.NAMESPACE_NOT_EMPTY);
      assertThat(dropResult.getExtraInformation())
          .contains(FeatureConfiguration.ALLOW_DROPPING_NON_EMPTY_PASSTHROUGH_FACADE_CATALOG.key());
    }
  }

  EntityResult createEntity(
      List<PolarisBaseEntity> catalogPath,
      PolarisEntityType entityType,
      PolarisEntitySubType entitySubType,
      String name,
      Map<String, String> properties) {
    var entityId = metaStore.generateNewEntityId(callContext).getId();
    PolarisBaseEntity newEntity =
        new PolarisBaseEntity.Builder()
            .catalogId(catalogPath.getFirst().getId())
            .id(entityId)
            .typeCode(entityType.getCode())
            .subTypeCode(entitySubType.getCode())
            .parentId(catalogPath.getLast().getId())
            .name(name)
            .propertiesAsMap(properties)
            .build();
    @SuppressWarnings({"unchecked", "rawtypes"})
    var path = (List<PolarisEntityCore>) (List) catalogPath;
    return metaStore.createEntityIfNotExists(callContext, path, newEntity);
  }

  private static Map<String, String> policyMappingParameters(int entries) {
    var parameters = new LinkedHashMap<String, String>();
    IntStream.range(0, entries).forEach(i -> parameters.put("k" + i, "v" + i));
    return parameters;
  }

  private static int serializedPolicyMappingSize(Map<String, String> parameters) {
    return POLICY_MAPPING_SERIALIZER.serializedSize(
        PolicyMapping.builder().parameters(parameters).build());
  }

  @Test
  public void testNamespaceTableClash() {
    PolarisBaseEntity catalog =
        new PolarisBaseEntity(
            PolarisEntityConstants.getNullId(),
            metaStore.generateNewEntityId(callContext).getId(),
            PolarisEntityType.CATALOG,
            PolarisEntitySubType.NULL_SUBTYPE,
            PolarisEntityConstants.getRootEntityId(),
            "collisionCatalog");
    metaStore.createCatalog(callContext, catalog, List.of());

    // Create a namespace
    var nsResult =
        createEntity(
            List.of(catalog),
            PolarisEntityType.NAMESPACE,
            PolarisEntitySubType.NULL_SUBTYPE,
            "clashName",
            Map.of());
    assertThat(nsResult.isSuccess()).isTrue();

    // Try to create a table with the same name
    // This is expected to fail with the fix, but currently crashes NoSQL
    var tableResult =
        createEntity(
            List.of(catalog),
            PolarisEntityType.TABLE_LIKE,
            PolarisEntitySubType.ICEBERG_TABLE,
            "clashName",
            Map.of());

    // In NoSQL, this should return ENTITY_ALREADY_EXISTS instead of crashing
    assertThat(tableResult.getReturnStatus())
        .isEqualTo(BaseResult.ReturnStatus.ENTITY_ALREADY_EXISTS);
  }

  @Test
  public void testGrantAndRevokeUsageRevalidateGranteeExistenceAndType() {
    PolarisBaseEntity catalog =
        new PolarisBaseEntity(
            PolarisEntityConstants.getNullId(),
            metaStore.generateNewEntityId(callContext).getId(),
            PolarisEntityType.CATALOG,
            PolarisEntitySubType.NULL_SUBTYPE,
            PolarisEntityConstants.getRootEntityId(),
            "grantRevalidateCatalog");
    CreateCatalogResult catalogCreated = metaStore.createCatalog(callContext, catalog, List.of());
    assertThat(catalogCreated).isNotNull();
    catalog = catalogCreated.getCatalog();

    EntityResult catalogAdminRoleResult =
        metaStore.readEntityByName(
            callContext,
            List.of(catalog),
            PolarisEntityType.CATALOG_ROLE,
            PolarisEntitySubType.ANY_SUBTYPE,
            PolarisEntityConstants.getNameOfCatalogAdminRole());
    assertThat(catalogAdminRoleResult.isSuccess()).isTrue();
    PolarisBaseEntity catalogAdminRole = catalogAdminRoleResult.getEntity();
    assertThat(catalogAdminRole).isNotNull();

    PolarisBaseEntity principalRole =
        new PolarisBaseEntity(
            PolarisEntityConstants.getNullId(),
            metaStore.generateNewEntityId(callContext).getId(),
            PolarisEntityType.PRINCIPAL_ROLE,
            PolarisEntitySubType.NULL_SUBTYPE,
            PolarisEntityConstants.getRootEntityId(),
            "grantRevalidatePrincipalRole");
    EntityResult principalRoleCreate =
        metaStore.createEntityIfNotExists(callContext, null, principalRole);
    assertThat(principalRoleCreate.isSuccess()).isTrue();
    PolarisBaseEntity createdPrincipalRole = principalRoleCreate.getEntity();
    assertThat(createdPrincipalRole).isNotNull();
    long principalRoleId = createdPrincipalRole.getId();

    PolarisBaseEntity mismatchedTypeGrantee =
        new PolarisBaseEntity.Builder(createdPrincipalRole)
            .typeCode(PolarisEntityType.CATALOG_ROLE.getCode())
            .build();

    assertThat(
            metaStore
                .grantUsageOnRoleToGrantee(
                    callContext, catalog, catalogAdminRole, mismatchedTypeGrantee)
                .getReturnStatus())
        .isEqualTo(BaseResult.ReturnStatus.ENTITY_CANNOT_BE_RESOLVED);
    assertThat(
            metaStore
                .revokeUsageOnRoleFromGrantee(
                    callContext, catalog, catalogAdminRole, mismatchedTypeGrantee)
                .getReturnStatus())
        .isEqualTo(BaseResult.ReturnStatus.ENTITY_CANNOT_BE_RESOLVED);

    assertThat(
            metaStore
                .dropEntityIfExists(callContext, null, createdPrincipalRole, null, false)
                .isSuccess())
        .isTrue();

    assertThat(
            metaStore
                .grantUsageOnRoleToGrantee(
                    callContext, catalog, catalogAdminRole, createdPrincipalRole)
                .getReturnStatus())
        .isEqualTo(BaseResult.ReturnStatus.ENTITY_CANNOT_BE_RESOLVED);
    assertThat(
            metaStore
                .revokeUsageOnRoleFromGrantee(
                    callContext, catalog, catalogAdminRole, createdPrincipalRole)
                .getReturnStatus())
        .isEqualTo(BaseResult.ReturnStatus.ENTITY_CANNOT_BE_RESOLVED);

    LoadGrantsResult grantsOnCatalogRole =
        metaStore.loadGrantsOnSecurable(callContext, catalogAdminRole);
    assertThat(grantsOnCatalogRole.isSuccess()).isTrue();
    assertThat(grantsOnCatalogRole.getGrantRecords())
        .noneSatisfy(
            grantRecord -> assertThat(grantRecord.getGranteeId()).isEqualTo(principalRoleId));
  }

  @Test
  public void testLoadGrantsReturnsEntityNotFoundForMissingAnchor() {
    long missingId = metaStore.generateNewEntityId(callContext).getId();
    PolarisBaseEntity missingPrincipalRole =
        new PolarisBaseEntity(
            PolarisEntityConstants.getNullId(),
            missingId,
            PolarisEntityType.PRINCIPAL_ROLE,
            PolarisEntitySubType.NULL_SUBTYPE,
            PolarisEntityConstants.getRootEntityId(),
            "missingPrincipalRole");

    LoadGrantsResult grantsToMissing =
        metaStore.loadGrantsToGrantee(callContext, missingPrincipalRole);
    assertThat(grantsToMissing.getReturnStatus())
        .isEqualTo(BaseResult.ReturnStatus.ENTITY_NOT_FOUND);

    LoadGrantsResult grantsOnMissing =
        metaStore.loadGrantsOnSecurable(callContext, missingPrincipalRole);
    assertThat(grantsOnMissing.getReturnStatus())
        .isEqualTo(BaseResult.ReturnStatus.ENTITY_NOT_FOUND);
  }

  @Test
  public void testLoadGrantsSkipsSelfReferencingEntries() {
    PolarisBaseEntity principalRole =
        new PolarisBaseEntity(
            PolarisEntityConstants.getNullId(),
            metaStore.generateNewEntityId(callContext).getId(),
            PolarisEntityType.PRINCIPAL_ROLE,
            PolarisEntitySubType.NULL_SUBTYPE,
            PolarisEntityConstants.getRootEntityId(),
            "selfReferencingPrincipalRole");

    EntityResult createResult = metaStore.createEntityIfNotExists(callContext, null, principalRole);
    assertThat(createResult.isSuccess()).isTrue();
    PolarisBaseEntity createdPrincipalRole = createResult.getEntity();
    assertThat(createdPrincipalRole).isNotNull();

    assertThat(
            metaStore
                .grantPrivilegeOnSecurableToRole(
                    callContext,
                    createdPrincipalRole,
                    null,
                    createdPrincipalRole,
                    PolarisPrivilege.PRINCIPAL_ROLE_USAGE)
                .isSuccess())
        .isTrue();

    assertThat(
            List.of(
                metaStore.loadGrantsOnSecurable(callContext, createdPrincipalRole),
                metaStore.loadGrantsToGrantee(callContext, createdPrincipalRole)))
        .extracting(
            LoadGrantsResult::isSuccess,
            LoadGrantsResult::getGrantRecords,
            LoadGrantsResult::getEntities)
        .containsExactly( //
            tuple(true, List.of(), List.of()), //
            tuple(true, List.of(), List.of()));
  }

  @Override
  @Test
  @Disabled(
      "The test is not applicable to the NoSQL metastore implementation, "
          + "because both the creation and modification timestamps are enforced by the implementation and "
          + "cannot be tweaked by call sites")
  protected void testCreatePrincipalReturnedEntitySameAsPersisted() {}

  @Test
  public void testLoadGrantsToGranteeDoesNotFetchPerGrant() {
    var few = loadGrantsForGrantee(UUID.randomUUID().toString(), 5);
    var many = loadGrantsForGrantee(UUID.randomUUID().toString(), 25);

    soft.assertThat(many.bulkFetches()).describedAs("grant targets are bulk-fetched").isPositive();
    soft.assertThat(many)
        .describedAs("every kind of backend round-trip is independent of the grant count")
        .isEqualTo(few);
  }

  private FetchCounts loadGrantsForGrantee(String grantsRealmId, int grantCount) {
    metaStoreManagerFactory.bootstrapRealms(List.of(grantsRealmId), RootCredentialsSet.EMPTY);

    var counters = new HashMap<String, AtomicInteger>();
    var persistence =
        countingPersistence(
            realmPersistenceFactory.newBuilder().realmId(grantsRealmId).build(), counters);

    RealmContext grantsRealmContext = () -> grantsRealmId;
    var callCtx =
        new PolarisCallContext(
            grantsRealmContext, new NoSqlMetaStore(persistence, privileges), configurationSource);
    var manager = metaStoreManagerFactory.getOrCreateMetaStoreManager(grantsRealmContext);

    var principal =
        manager
            .createPrincipal(
                callCtx,
                new PrincipalEntity.Builder()
                    .setId(manager.generateNewEntityId(callCtx).getId())
                    .setName("principal")
                    .setCreateTimestamp(1L)
                    .build())
            .getPrincipal();

    for (int i = 0; i < grantCount; i++) {
      var principalRole =
          new PolarisBaseEntity.Builder()
              .catalogId(PolarisEntityConstants.getNullId())
              .id(manager.generateNewEntityId(callCtx).getId())
              .typeCode(PolarisEntityType.PRINCIPAL_ROLE.getCode())
              .subTypeCode(PolarisEntitySubType.NULL_SUBTYPE.getCode())
              .parentId(PolarisEntityConstants.getRootEntityId())
              .name("principalRole_" + i)
              .createTimestamp(1L)
              .build();
      principalRole = manager.createEntityIfNotExists(callCtx, null, principalRole).getEntity();
      manager.grantUsageOnRoleToGrantee(callCtx, null, principalRole, principal);
    }

    counters.clear();
    var grants = manager.loadGrantsToGrantee(callCtx, principal);

    soft.assertThat(grants.getEntities())
        .describedAs("every granted principal role is resolved")
        .hasSize(grantCount);

    return new FetchCounts(
        counterValue(counters, "fetch"),
        counterValue(counters, "bucketizedBulkFetches"),
        counterValue(counters, "fetchReference"));
  }

  private static int counterValue(Map<String, AtomicInteger> counters, String method) {
    var counter = counters.get(method);
    return counter == null ? 0 : counter.get();
  }

  private static Persistence countingPersistence(
      Persistence delegate, Map<String, AtomicInteger> counters) {
    return (Persistence)
        Proxy.newProxyInstance(
            Persistence.class.getClassLoader(),
            new Class<?>[] {Persistence.class},
            (proxy, method, args) -> {
              counters
                  .computeIfAbsent(method.getName(), k -> new AtomicInteger())
                  .incrementAndGet();
              try {
                return method.invoke(delegate, args);
              } catch (InvocationTargetException e) {
                throw e.getCause();
              }
            });
  }

  private record FetchCounts(int fetch, int bulkFetches, int fetchReference) {}
}
