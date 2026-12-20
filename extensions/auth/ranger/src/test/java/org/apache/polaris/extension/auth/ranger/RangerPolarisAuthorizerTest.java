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

package org.apache.polaris.extension.auth.ranger;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.polaris.extension.auth.ranger.RangerTestUtils.createConfig;
import static org.apache.polaris.extension.auth.ranger.RangerTestUtils.createRealmContext;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.polaris.core.auth.AuthorizationBatchRequest;
import org.apache.polaris.core.auth.AuthorizationDecision;
import org.apache.polaris.core.auth.AuthorizationIntent;
import org.apache.polaris.core.auth.AuthorizationRequest;
import org.apache.polaris.core.auth.AuthorizationState;
import org.apache.polaris.core.auth.PathSegment;
import org.apache.polaris.core.auth.PolarisAuthorizableOperation;
import org.apache.polaris.core.auth.PolarisAuthorizer;
import org.apache.polaris.core.auth.PolarisPrincipal;
import org.apache.polaris.core.auth.PolarisSecurable;
import org.apache.polaris.core.auth.PolicyAttachmentAuthorizationIntent;
import org.apache.polaris.core.auth.PrivilegeGrantAuthorizationIntent;
import org.apache.polaris.core.auth.RenameAuthorizationIntent;
import org.apache.polaris.core.auth.RoleAssignmentAuthorizationIntent;
import org.apache.polaris.core.auth.RootPrivilegeGrantAuthorizationIntent;
import org.apache.polaris.core.auth.SingleTargetAuthorizationIntent;
import org.apache.polaris.core.auth.TargetlessAuthorizationIntent;
import org.apache.polaris.core.collection.AttributeMap;
import org.apache.polaris.core.entity.PolarisEntity;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.persistence.PolarisResolvedPathWrapper;
import org.apache.polaris.core.persistence.ResolvedPolarisEntity;
import org.apache.polaris.core.persistence.resolver.PolarisResolutionManifest;
import org.apache.polaris.core.persistence.resolver.ResolvedPathKey;
import org.apache.polaris.core.persistence.resolver.ResolverStatus;
import org.apache.polaris.extension.auth.ranger.utils.RangerUtils;
import org.apache.ranger.authz.embedded.RangerEmbeddedAuthorizer;
import org.apache.ranger.authz.model.RangerAuthzResult;
import org.apache.ranger.authz.model.RangerMultiAuthzRequest;
import org.apache.ranger.authz.model.RangerMultiAuthzResult;
import org.apache.ranger.authz.util.RangerResourceNameParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import tools.jackson.core.JsonParser;
import tools.jackson.databind.DatabindException;
import tools.jackson.databind.DeserializationContext;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.ValueDeserializer;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.module.SimpleModule;

public class RangerPolarisAuthorizerTest {
  private static final String RESOURCE_TYPE_NAME_SEP = ":";
  private static final String RESOURCE_ELEMENTS_SEP = "/";

  private final PolarisAuthorizer authorizer;

  public RangerPolarisAuthorizerTest(@TempDir Path tempDir) {
    RangerPolarisAuthorizerFactory factory =
        new RangerPolarisAuthorizerFactory(createConfig(tempDir));
    RangerPolarisAuthorizer rangerPolarisAuthorizer = factory.create(null);
    rangerPolarisAuthorizer.setRealmContext(createRealmContext());
    this.authorizer = rangerPolarisAuthorizer;

    assertNotNull(authorizer);
  }

  @Test
  public void testAuthzRoot() throws Exception {
    runTests(authorizer, "/authz_tests/tests_authz_root.json");
  }

  @Test
  public void testAuthzCatalog() throws Exception {
    runTests(authorizer, "/authz_tests/tests_authz_catalog.json");
  }

  @Test
  public void testAuthzPrincipal() throws Exception {
    runTests(authorizer, "/authz_tests/tests_authz_principal.json");
  }

  @Test
  public void testAuthzNamespace() throws Exception {
    runTests(authorizer, "/authz_tests/tests_authz_namespace.json");
  }

  @Test
  public void testAuthzTable() throws Exception {
    runTests(authorizer, "/authz_tests/tests_authz_table.json");
  }

  @Test
  public void testAuthzPolicy() throws Exception {
    runTests(authorizer, "/authz_tests/tests_authz_policy.json");
  }

  @Test
  public void testAuthzUnsupported() throws Exception {
    runTests(authorizer, "/authz_tests/tests_authz_unsupported.json");
  }

  @Test
  void resourceNameKeepsNestedNamespaceInOneSegment() throws Exception {
    PolarisResolvedPathWrapper tablePath =
        resolvedPath(
            PolarisEntityType.ROOT,
            "root",
            PolarisEntityType.CATALOG,
            "catalog",
            PolarisEntityType.NAMESPACE,
            "ns1",
            PolarisEntityType.NAMESPACE,
            "ns2",
            PolarisEntityType.TABLE_LIKE,
            "table");

    String resourceName = RangerUtils.toResourcePath(tablePath, "POLARIS");

    assertThat(
            new RangerResourceNameParser("table:root/catalog/namespace/table")
                .parseToMap(resourceName))
        .containsEntry("catalog", "catalog")
        .containsEntry("namespace", "ns1/ns2")
        .containsEntry("table", "table");
  }

  @Test
  void resourceNameKeepsNestedNamespaceInOneSegmentForPolicy() throws Exception {
    PolarisResolvedPathWrapper policyPath =
        resolvedPath(
            PolarisEntityType.ROOT,
            "root",
            PolarisEntityType.CATALOG,
            "catalog",
            PolarisEntityType.NAMESPACE,
            "ns1",
            PolarisEntityType.NAMESPACE,
            "ns2",
            PolarisEntityType.POLICY,
            "policy");

    String resourceName = RangerUtils.toResourcePath(policyPath, "POLARIS");

    assertThat(
            new RangerResourceNameParser("policy:root/catalog/namespace/policy")
                .parseToMap(resourceName))
        .containsEntry("catalog", "catalog")
        .containsEntry("namespace", "ns1/ns2")
        .containsEntry("policy", "policy");
  }

  @Test
  void resourceNameKeepsNestedNamespaceInOneSegmentWhenItIsTheLeaf() throws Exception {
    PolarisResolvedPathWrapper namespacePath =
        resolvedPath(
            PolarisEntityType.ROOT,
            "root",
            PolarisEntityType.CATALOG,
            "catalog",
            PolarisEntityType.NAMESPACE,
            "ns1",
            PolarisEntityType.NAMESPACE,
            "ns2");

    String resourceName = RangerUtils.toResourcePath(namespacePath, "POLARIS");

    assertThat(
            new RangerResourceNameParser("namespace:root/catalog/namespace")
                .parseToMap(resourceName))
        .containsEntry("catalog", "catalog")
        .containsEntry("namespace", "ns1/ns2");
  }

  private static PolarisResolutionManifest resolvedManifest() {
    PolarisResolutionManifest manifest = mock(PolarisResolutionManifest.class);
    when(manifest.getPrimaryResolverStatusOrThrow())
        .thenReturn(new ResolverStatus(ResolverStatus.StatusEnum.SUCCESS));
    return manifest;
  }

  @Test
  void authorizeDeniesWithoutAskingRangerWhenAnEntityIsMissing() throws Exception {
    RangerEmbeddedAuthorizer embeddedAuthorizer = mock(RangerEmbeddedAuthorizer.class);
    RangerPolarisAuthorizer authorizer =
        new RangerPolarisAuthorizer(embeddedAuthorizer, "dev_polaris");
    authorizer.setRealmContext(createRealmContext());
    PolarisResolutionManifest manifest = mock(PolarisResolutionManifest.class);
    when(manifest.getPrimaryResolverStatusOrThrow())
        .thenReturn(new ResolverStatus(PolarisEntityType.CATALOG, "missing"));

    AuthorizationDecision decision =
        authorizer.authorize(
            new AuthorizationState(manifest),
            new AuthorizationRequest(
                PolarisPrincipal.of("alice", AttributeMap.EMPTY, Collections.emptySet()),
                List.of(
                    new SingleTargetAuthorizationIntent(
                        PolarisAuthorizableOperation.GET_CATALOG,
                        PolarisSecurable.of(
                            new PathSegment(PolarisEntityType.CATALOG, "missing"))))));

    assertThat(decision.isAllowed()).isFalse();
    verify(embeddedAuthorizer, never()).authorize(any(RangerMultiAuthzRequest.class));
  }

  @Test
  void authorizeUsesIntentResolvedTarget() throws Exception {
    RangerEmbeddedAuthorizer embeddedAuthorizer = mock(RangerEmbeddedAuthorizer.class);
    RangerPolarisAuthorizer authorizer =
        new RangerPolarisAuthorizer(embeddedAuthorizer, "dev_polaris");
    authorizer.setRealmContext(createRealmContext());
    PolarisResolutionManifest manifest = resolvedManifest();
    PolarisResolvedPathWrapper tablePath =
        resolvedPath(
            PolarisEntityType.ROOT,
            "root",
            PolarisEntityType.CATALOG,
            "catalog",
            PolarisEntityType.NAMESPACE,
            "ns",
            PolarisEntityType.TABLE_LIKE,
            "table");
    PolarisPrincipal principal =
        PolarisPrincipal.of("alice", AttributeMap.EMPTY, Collections.emptySet());
    AuthorizationRequest request =
        new AuthorizationRequest(
            principal,
            List.of(
                new SingleTargetAuthorizationIntent(
                    PolarisAuthorizableOperation.LOAD_TABLE,
                    PolarisSecurable.of(
                        new PathSegment(PolarisEntityType.CATALOG, "catalog"),
                        new PathSegment(PolarisEntityType.NAMESPACE, "ns"),
                        new PathSegment(PolarisEntityType.TABLE_LIKE, "table")))));

    when(manifest.getAuthorizationPath(
            ResolvedPathKey.of(List.of("ns", "table"), PolarisEntityType.TABLE_LIKE), true))
        .thenReturn(tablePath);
    when(manifest.getAllActivatedCatalogRoleAndPrincipalRoles()).thenReturn(Collections.emptySet());
    when(embeddedAuthorizer.authorize(
            org.mockito.ArgumentMatchers.any(RangerMultiAuthzRequest.class)))
        .thenReturn(rangerResult(RangerAuthzResult.AccessDecision.ALLOW));

    AuthorizationDecision decision =
        authorizer.authorize(new AuthorizationState(manifest), request);

    assertThat(decision.isAllowed()).isTrue();
    ArgumentCaptor<RangerMultiAuthzRequest> requestCaptor =
        ArgumentCaptor.forClass(RangerMultiAuthzRequest.class);
    verify(embeddedAuthorizer).authorize(requestCaptor.capture());
    RangerMultiAuthzRequest rangerRequest = requestCaptor.getValue();
    assertThat(rangerRequest.getUser().getName()).isEqualTo("alice");
    assertThat(rangerRequest.getAccesses()).hasSize(1);
    assertThat(rangerRequest.getAccesses().get(0).getAction()).isEqualTo("LOAD_TABLE");
    assertThat(rangerRequest.getAccesses().get(0).getResource().getName())
        .isEqualTo("table:POLARIS/catalog/ns/table");
  }

  @Test
  void authorizeReturnsDenyDecisionWhenRangerDenies() throws Exception {
    RangerEmbeddedAuthorizer embeddedAuthorizer = mock(RangerEmbeddedAuthorizer.class);
    RangerPolarisAuthorizer authorizer =
        new RangerPolarisAuthorizer(embeddedAuthorizer, "dev_polaris");
    authorizer.setRealmContext(createRealmContext());
    PolarisResolutionManifest manifest = resolvedManifest();
    PolarisResolvedPathWrapper catalogPath =
        resolvedPath(PolarisEntityType.ROOT, "root", PolarisEntityType.CATALOG, "catalog");
    PolarisPrincipal principal =
        PolarisPrincipal.of("alice", AttributeMap.EMPTY, Collections.emptySet());
    AuthorizationRequest request =
        new AuthorizationRequest(
            principal,
            List.of(
                new SingleTargetAuthorizationIntent(
                    PolarisAuthorizableOperation.GET_CATALOG,
                    PolarisSecurable.of(new PathSegment(PolarisEntityType.CATALOG, "catalog")))));

    when(manifest.getReferenceCatalogAuthorizationPath(true)).thenReturn(catalogPath);
    when(manifest.getAllActivatedCatalogRoleAndPrincipalRoles()).thenReturn(Collections.emptySet());
    when(embeddedAuthorizer.authorize(
            org.mockito.ArgumentMatchers.any(RangerMultiAuthzRequest.class)))
        .thenReturn(rangerResult(RangerAuthzResult.AccessDecision.DENY));

    AuthorizationDecision decision =
        authorizer.authorize(new AuthorizationState(manifest), request);

    assertThat(decision.isAllowed()).isFalse();
    assertThat(decision.getMessage().orElseThrow())
        .contains("Principal 'alice' is not authorized for op 'GET_CATALOG'");
  }

  // ─── Entity-level list filtering on federated catalogs ─────────────────────

  private static final PolarisPrincipal ALICE =
      PolarisPrincipal.of("alice", AttributeMap.EMPTY, Collections.emptySet());

  /** A remote-only child of {@code catalog.ns}: the manifest resolves only up to {@code ns}. */
  static Stream<Arguments> entityListOperations() {
    return Stream.of(
        Arguments.of(PolarisAuthorizableOperation.LIST_NAMESPACE, PolarisEntityType.NAMESPACE),
        Arguments.of(PolarisAuthorizableOperation.LIST_TABLE, PolarisEntityType.TABLE_LIKE),
        Arguments.of(PolarisAuthorizableOperation.LIST_VIEW, PolarisEntityType.TABLE_LIKE));
  }

  @ParameterizedTest
  @MethodSource("entityListOperations")
  void entityListOperationDeniesRemoteOnlyEntity(
      PolarisAuthorizableOperation operation, PolarisEntityType leafType) throws Exception {
    RangerEmbeddedAuthorizer embeddedAuthorizer = allowingEmbeddedAuthorizer();
    PolarisResolutionManifest manifest = resolvedManifest();
    when(manifest.getAuthorizationPath(
            eq(ResolvedPathKey.of(List.of("ns", "remote"), leafType)), anyBoolean()))
        .thenReturn(namespacePath("ns"));

    AuthorizationDecision decision =
        newMockedAuthorizer(embeddedAuthorizer)
            .authorize(
                new AuthorizationState(manifest),
                new AuthorizationRequest(
                    ALICE, List.of(entityIntent(operation, "ns", leafType, "remote"))));

    assertThat(decision.isAllowed()).isFalse();
    assertThat(decision.getMessage().orElseThrow())
        .contains("Principal 'alice' is not authorized for op '" + operation.name() + "'");
    verify(embeddedAuthorizer, never()).authorize(any(RangerMultiAuthzRequest.class));
  }

  @Test
  void entityListOperationUsesRangerForLocalEntity() throws Exception {
    RangerEmbeddedAuthorizer embeddedAuthorizer = mock(RangerEmbeddedAuthorizer.class);
    when(embeddedAuthorizer.authorize(any(RangerMultiAuthzRequest.class)))
        .thenReturn(rangerResult(RangerAuthzResult.AccessDecision.ALLOW))
        .thenReturn(rangerResult(RangerAuthzResult.AccessDecision.DENY));
    PolarisResolutionManifest manifest = resolvedManifest();
    stubTablePath(manifest, "ns", "table");
    RangerPolarisAuthorizer authorizer = newMockedAuthorizer(embeddedAuthorizer);
    AuthorizationRequest request =
        new AuthorizationRequest(
            ALICE,
            List.of(
                entityIntent(
                    PolarisAuthorizableOperation.LIST_TABLE,
                    "ns",
                    PolarisEntityType.TABLE_LIKE,
                    "table")));

    // The decision is Ranger's: first allowed, then denied by policy.
    assertThat(authorizer.authorize(new AuthorizationState(manifest), request).isAllowed())
        .isTrue();
    assertThat(authorizer.authorize(new AuthorizationState(manifest), request).isAllowed())
        .isFalse();

    ArgumentCaptor<RangerMultiAuthzRequest> requestCaptor =
        ArgumentCaptor.forClass(RangerMultiAuthzRequest.class);
    verify(embeddedAuthorizer, times(2)).authorize(requestCaptor.capture());
    RangerMultiAuthzRequest rangerRequest = requestCaptor.getValue();
    assertThat(rangerRequest.getAccesses().get(0).getAction()).isEqualTo("LIST_TABLE");
    assertThat(rangerRequest.getAccesses().get(0).getResource().getName())
        .isEqualTo("table:POLARIS/catalog/ns/table");
  }

  @Test
  void entityListOperationComparesFullPathNotLeafName() throws Exception {
    // The table "sales" is remote-only, but its parent namespace is also called "sales": the
    // partial path ends in an entity with the same name as the target's leaf.
    RangerEmbeddedAuthorizer embeddedAuthorizer = allowingEmbeddedAuthorizer();
    PolarisResolutionManifest manifest = resolvedManifest();
    when(manifest.getAuthorizationPath(
            eq(ResolvedPathKey.of(List.of("sales", "sales"), PolarisEntityType.TABLE_LIKE)),
            anyBoolean()))
        .thenReturn(namespacePath("sales"));

    AuthorizationDecision decision =
        newMockedAuthorizer(embeddedAuthorizer)
            .authorize(
                new AuthorizationState(manifest),
                new AuthorizationRequest(
                    ALICE,
                    List.of(
                        entityIntent(
                            PolarisAuthorizableOperation.LIST_TABLE,
                            "sales",
                            PolarisEntityType.TABLE_LIKE,
                            "sales"))));

    assertThat(decision.isAllowed()).isFalse();
    verify(embeddedAuthorizer, never()).authorize(any(RangerMultiAuthzRequest.class));
  }

  @Test
  void nonEntityListOperationKeepsPartialPathBehaviour() throws Exception {
    // Only the entity-level list checks are denied for a partial path; other operations are
    // still evaluated by Ranger against the deepest resolved entity.
    RangerEmbeddedAuthorizer embeddedAuthorizer = allowingEmbeddedAuthorizer();
    PolarisResolutionManifest manifest = resolvedManifest();
    when(manifest.getAuthorizationPath(
            eq(ResolvedPathKey.of(List.of("ns", "remote"), PolarisEntityType.TABLE_LIKE)),
            anyBoolean()))
        .thenReturn(namespacePath("ns"));

    AuthorizationDecision decision =
        newMockedAuthorizer(embeddedAuthorizer)
            .authorize(
                new AuthorizationState(manifest),
                new AuthorizationRequest(
                    ALICE,
                    List.of(
                        entityIntent(
                            PolarisAuthorizableOperation.LOAD_TABLE,
                            "ns",
                            PolarisEntityType.TABLE_LIKE,
                            "remote"))));

    assertThat(decision.isAllowed()).isTrue();
    verify(embeddedAuthorizer).authorize(any(RangerMultiAuthzRequest.class));
  }

  @Test
  void batchDeniesOnlyRemoteOnlyCandidates() throws Exception {
    RangerEmbeddedAuthorizer embeddedAuthorizer = allowingEmbeddedAuthorizer();
    PolarisResolutionManifest manifest = resolvedManifest();
    stubTablePath(manifest, "ns", "local");
    when(manifest.getAuthorizationPath(
            eq(ResolvedPathKey.of(List.of("ns", "remote"), PolarisEntityType.TABLE_LIKE)),
            anyBoolean()))
        .thenReturn(namespacePath("ns"));

    List<AuthorizationDecision> decisions =
        newMockedAuthorizer(embeddedAuthorizer)
            .authorize(
                new AuthorizationState(manifest),
                new AuthorizationBatchRequest(
                    ALICE,
                    List.of(
                        entityIntent(
                            PolarisAuthorizableOperation.LIST_TABLE,
                            "ns",
                            PolarisEntityType.TABLE_LIKE,
                            "local"),
                        entityIntent(
                            PolarisAuthorizableOperation.LIST_TABLE,
                            "ns",
                            PolarisEntityType.TABLE_LIKE,
                            "remote"))));

    assertThat(decisions).extracting(AuthorizationDecision::isAllowed).containsExactly(true, false);
  }

  private static RangerEmbeddedAuthorizer allowingEmbeddedAuthorizer() throws Exception {
    RangerEmbeddedAuthorizer embeddedAuthorizer = mock(RangerEmbeddedAuthorizer.class);
    when(embeddedAuthorizer.authorize(any(RangerMultiAuthzRequest.class)))
        .thenReturn(rangerResult(RangerAuthzResult.AccessDecision.ALLOW));
    return embeddedAuthorizer;
  }

  private static RangerPolarisAuthorizer newMockedAuthorizer(
      RangerEmbeddedAuthorizer embeddedAuthorizer) {
    RangerPolarisAuthorizer authorizer =
        new RangerPolarisAuthorizer(embeddedAuthorizer, "dev_polaris");
    authorizer.setRealmContext(createRealmContext());
    return authorizer;
  }

  private static AuthorizationIntent entityIntent(
      PolarisAuthorizableOperation operation,
      String namespace,
      PolarisEntityType leafType,
      String leafName) {
    return new SingleTargetAuthorizationIntent(
        operation,
        PolarisSecurable.of(
            new PathSegment(PolarisEntityType.CATALOG, "catalog"),
            new PathSegment(PolarisEntityType.NAMESPACE, namespace),
            new PathSegment(leafType, leafName)));
  }

  private static PolarisResolvedPathWrapper namespacePath(String namespace) {
    return resolvedPath(
        PolarisEntityType.ROOT,
        "root",
        PolarisEntityType.CATALOG,
        "catalog",
        PolarisEntityType.NAMESPACE,
        namespace);
  }

  private static void stubTablePath(
      PolarisResolutionManifest manifest, String namespace, String table) {
    when(manifest.getAuthorizationPath(
            eq(ResolvedPathKey.of(List.of(namespace, table), PolarisEntityType.TABLE_LIKE)),
            anyBoolean()))
        .thenReturn(
            resolvedPath(
                PolarisEntityType.ROOT,
                "root",
                PolarisEntityType.CATALOG,
                "catalog",
                PolarisEntityType.NAMESPACE,
                namespace,
                PolarisEntityType.TABLE_LIKE,
                table));
  }

  private void runTests(PolarisAuthorizer authorizer, String testFilename) throws Exception {
    InputStream inStream = this.getClass().getResourceAsStream(testFilename);
    InputStreamReader reader = new InputStreamReader(inStream, UTF_8);
    TestSuite testSuite = getMapper().readValue(reader, TestSuite.class);

    for (TestData test : testSuite.tests) {
      PolarisResolutionManifest manifest = resolvedManifest();
      when(manifest.getAllActivatedCatalogRoleAndPrincipalRoles())
          .thenReturn(Collections.emptySet());
      stubResolutionManifest(manifest, test.request.target);
      stubResolutionManifest(manifest, test.request.secondary);
      AuthorizationRequest request =
          new AuthorizationRequest(
              test.request.principal,
              List.of(
                  authorizationIntent(
                      test.request.authzOp, test.request.target, test.request.secondary)));
      if (test.result.isAllowed) {
        try {
          authorizer.authorize(new AuthorizationState(manifest), request).throwIfDenied();
        } catch (ForbiddenException excp) {
          fail(
              test.request.principal
                  + " should be allowed to perform "
                  + test.request.authzOp
                  + " on (target: "
                  + test.request.target
                  + ", secondary: "
                  + test.request.secondary
                  + ")",
              excp);
        }
      } else {
        assertThrows(
            ForbiddenException.class,
            () -> authorizer.authorize(new AuthorizationState(manifest), request).throwIfDenied(),
            () ->
                test.request.principal
                    + " should not be allowed to perform "
                    + test.request.authzOp
                    + " on (target: "
                    + test.request.target
                    + ", secondary: "
                    + test.request.secondary
                    + ")");
      }
    }
  }

  private AuthorizationIntent authorizationIntent(
      PolarisAuthorizableOperation operation,
      PolarisResolvedPathWrapper target,
      PolarisResolvedPathWrapper secondary) {
    if (RangerPolarisOperationSemantics.forOperation(operation) == null) {
      return new TargetlessAuthorizationIntent(operation);
    }
    if (target == null
        || target.getResolvedLeafEntity().getEntity().getType() == PolarisEntityType.ROOT) {
      if (secondary != null && operation.name().endsWith("_ROOT_GRANT_FROM_PRINCIPAL_ROLE")) {
        return new RootPrivilegeGrantAuthorizationIntent(operation, toSecurable(secondary));
      }
      return new TargetlessAuthorizationIntent(operation);
    }

    PolarisSecurable targetSecurable = toSecurable(target);
    if (secondary == null) {
      return new SingleTargetAuthorizationIntent(operation, targetSecurable);
    }

    PolarisSecurable secondarySecurable = toSecurable(secondary);
    String operationName = operation.name();
    if (operationName.startsWith("RENAME_")) {
      return new RenameAuthorizationIntent(operation, targetSecurable, secondarySecurable);
    }
    if (operationName.startsWith("ATTACH_POLICY_") || operationName.startsWith("DETACH_POLICY_")) {
      return new PolicyAttachmentAuthorizationIntent(
          operation, targetSecurable, secondarySecurable);
    }
    if (operationName.endsWith("_ROOT_GRANT_FROM_PRINCIPAL_ROLE")) {
      return new RootPrivilegeGrantAuthorizationIntent(operation, secondarySecurable);
    }
    if (operationName.contains("_CATALOG_ROLE_TO_PRINCIPAL_ROLE")
        || operationName.contains("_PRINCIPAL_ROLE")) {
      return new RoleAssignmentAuthorizationIntent(operation, targetSecurable, secondarySecurable);
    }
    if (operationName.contains("_GRANT_")) {
      return new PrivilegeGrantAuthorizationIntent(operation, targetSecurable, secondarySecurable);
    }
    return new RenameAuthorizationIntent(operation, targetSecurable, secondarySecurable);
  }

  private void stubResolutionManifest(
      PolarisResolutionManifest manifest, PolarisResolvedPathWrapper resolvedPath) {
    if (resolvedPath == null || resolvedPath.getResolvedLeafEntity() == null) {
      return;
    }
    PolarisEntity leaf = resolvedPath.getResolvedLeafEntity().getEntity();
    if (leaf.getType() == PolarisEntityType.ROOT) {
      when(manifest.getRootContainerAuthorizationPath()).thenReturn(resolvedPath);
    } else if (leaf.getType() == PolarisEntityType.CATALOG) {
      when(manifest.getReferenceCatalogAuthorizationPath(org.mockito.ArgumentMatchers.anyBoolean()))
          .thenReturn(resolvedPath);
    } else if (leaf.getType().isTopLevel()) {
      when(manifest.getTopLevelEntityAuthorizationPath(leaf.getName(), leaf.getType()))
          .thenReturn(resolvedPath);
    } else {
      List<String> pathNamesWithinCatalog = new ArrayList<>();
      List<ResolvedPolarisEntity> parentPath = resolvedPath.getResolvedParentPath();
      if (parentPath != null) {
        for (ResolvedPolarisEntity parent : parentPath) {
          PolarisEntity parentEntity = parent.getEntity();
          if (parentEntity.getType() != PolarisEntityType.ROOT
              && parentEntity.getType() != PolarisEntityType.CATALOG) {
            pathNamesWithinCatalog.add(parentEntity.getName());
          }
        }
      }
      pathNamesWithinCatalog.add(leaf.getName());
      ResolvedPathKey key = ResolvedPathKey.of(pathNamesWithinCatalog, leaf.getType());
      when(manifest.getAuthorizationPath(eq(key), org.mockito.ArgumentMatchers.anyBoolean()))
          .thenReturn(resolvedPath);
    }
  }

  private PolarisSecurable toSecurable(PolarisResolvedPathWrapper resolvedPath) {
    List<PathSegment> segments = new ArrayList<>();
    List<ResolvedPolarisEntity> parentPath = resolvedPath.getResolvedParentPath();
    if (parentPath != null) {
      for (ResolvedPolarisEntity parent : parentPath) {
        PolarisEntity parentEntity = parent.getEntity();
        if (parentEntity.getType() != PolarisEntityType.ROOT) {
          segments.add(new PathSegment(parentEntity.getType(), parentEntity.getName()));
        }
      }
    }
    PolarisEntity leaf = resolvedPath.getResolvedLeafEntity().getEntity();
    if (leaf.getType() != PolarisEntityType.ROOT) {
      segments.add(new PathSegment(leaf.getType(), leaf.getName()));
    }
    return PolarisSecurable.of(
        segments.getFirst(), segments.stream().skip(1).toArray(PathSegment[]::new));
  }

  @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
  @JsonIgnoreProperties(ignoreUnknown = true)
  private static class TestSuite {
    public List<TestData> tests;
  }

  @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
  @JsonIgnoreProperties(ignoreUnknown = true)
  private static class TestData {
    public TestRequest request;
    public TestResult result;
  }

  @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
  @JsonIgnoreProperties(ignoreUnknown = true)
  private static class TestRequest {
    public PolarisAuthorizableOperation authzOp;
    public PolarisPrincipal principal;
    public PolarisResolvedPathWrapper target;
    public PolarisResolvedPathWrapper secondary;
  }

  @JsonAutoDetect(fieldVisibility = JsonAutoDetect.Visibility.ANY)
  @JsonIgnoreProperties(ignoreUnknown = true)
  private static class TestResult {
    public Boolean isAllowed;
  }

  private ObjectMapper getMapper() {
    SimpleModule serDeModule = new SimpleModule("testSerDe");

    serDeModule.addDeserializer(PolarisPrincipal.class, new PolarisPrincipalDeserializer());
    serDeModule.addDeserializer(
        PolarisResolvedPathWrapper.class, new PolarisResolvedPathWrapperDeserializer());

    return JsonMapper.builder().addModule(serDeModule).build();
  }

  private static RangerMultiAuthzResult rangerResult(RangerAuthzResult.AccessDecision decision) {
    RangerAuthzResult accessResult = new RangerAuthzResult();
    accessResult.setDecision(decision);
    RangerMultiAuthzResult result = new RangerMultiAuthzResult();
    result.setDecision(decision);
    result.setAccesses(List.of(accessResult));
    return result;
  }

  private static PolarisResolvedPathWrapper resolvedPath(Object... typeAndNamePairs) {
    List<ResolvedPolarisEntity> entities = new ArrayList<>(typeAndNamePairs.length / 2);
    for (int i = 0; i < typeAndNamePairs.length; i += 2) {
      PolarisEntityType type = (PolarisEntityType) typeAndNamePairs[i];
      String name = (String) typeAndNamePairs[i + 1];
      PolarisEntity entity = new PolarisEntity.Builder().setName(name).setType(type).build();
      entities.add(
          new ResolvedPolarisEntity(entity, Collections.emptyList(), Collections.emptyList()));
    }
    return new PolarisResolvedPathWrapper(entities);
  }

  static class PolarisPrincipalDeserializer extends ValueDeserializer<PolarisPrincipal> {
    @Override
    public PolarisPrincipal deserialize(JsonParser parser, DeserializationContext context) {
      JsonNode root = parser.readValueAs(JsonNode.class);
      JsonNode nameNode = root != null ? root.get("name") : null;

      String name = nameNode != null ? nameNode.asString() : null;

      return PolarisPrincipal.of(name, AttributeMap.EMPTY, Collections.emptySet());
    }
  }

  static class PolarisResolvedPathWrapperDeserializer
      extends ValueDeserializer<PolarisResolvedPathWrapper> {
    private static final Map<String, PolarisEntityType[]> RESOURCE_PATHS = new HashMap<>();

    static {
      RESOURCE_PATHS.put("ROOT", new PolarisEntityType[] {PolarisEntityType.ROOT});
      RESOURCE_PATHS.put(
          "PRINCIPAL",
          new PolarisEntityType[] {PolarisEntityType.ROOT, PolarisEntityType.PRINCIPAL});
      RESOURCE_PATHS.put(
          "PRINCIPAL_ROLE",
          new PolarisEntityType[] {PolarisEntityType.ROOT, PolarisEntityType.PRINCIPAL_ROLE});
      RESOURCE_PATHS.put(
          "CATALOG", new PolarisEntityType[] {PolarisEntityType.ROOT, PolarisEntityType.CATALOG});
      RESOURCE_PATHS.put(
          "CATALOG_ROLE",
          new PolarisEntityType[] {PolarisEntityType.ROOT, PolarisEntityType.CATALOG_ROLE});
      RESOURCE_PATHS.put(
          "NAMESPACE",
          new PolarisEntityType[] {
            PolarisEntityType.ROOT, PolarisEntityType.CATALOG, PolarisEntityType.NAMESPACE
          });
      RESOURCE_PATHS.put(
          "TABLE_LIKE",
          new PolarisEntityType[] {
            PolarisEntityType.ROOT,
            PolarisEntityType.CATALOG,
            PolarisEntityType.NAMESPACE,
            PolarisEntityType.TABLE_LIKE
          });
      RESOURCE_PATHS.put(
          "TASK", new PolarisEntityType[] {PolarisEntityType.ROOT, PolarisEntityType.TASK});
      RESOURCE_PATHS.put(
          "FILE",
          new PolarisEntityType[] {
            PolarisEntityType.ROOT,
            PolarisEntityType.CATALOG,
            PolarisEntityType.NAMESPACE,
            PolarisEntityType.TABLE_LIKE,
            PolarisEntityType.FILE
          });
      RESOURCE_PATHS.put(
          "POLICY",
          new PolarisEntityType[] {
            PolarisEntityType.ROOT,
            PolarisEntityType.CATALOG,
            PolarisEntityType.NAMESPACE,
            PolarisEntityType.POLICY
          });
    }

    @Override
    public PolarisResolvedPathWrapper deserialize(
        JsonParser parser, DeserializationContext context) {
      String target = parser.getValueAsString();
      String[] typeAndName = target.split(RESOURCE_TYPE_NAME_SEP, 2);

      if (typeAndName.length != 2) {
        throw DatabindException.from(parser, target + ": invalid resource");
      }

      PolarisEntityType[] path = RESOURCE_PATHS.get(typeAndName[0]);

      if (path == null) {
        throw DatabindException.from(parser, target + ": unsupported resource type");
      }

      String[] pathElements = typeAndName[1].split(RESOURCE_ELEMENTS_SEP, path.length);

      if (path.length != pathElements.length) {
        throw DatabindException.from(
            parser,
            target
                + ": incorrect number of path elements. Expected "
                + path.length
                + ", found "
                + pathElements.length);
      }

      List<ResolvedPolarisEntity> entities = new ArrayList<>(path.length);

      for (int i = 0; i < path.length; i++) {
        PolarisEntity entity =
            new PolarisEntity.Builder().setName(pathElements[i]).setType(path[i]).build();

        entities.add(
            new ResolvedPolarisEntity(entity, Collections.emptyList(), Collections.emptyList()));
      }

      return new PolarisResolvedPathWrapper(entities);
    }
  }
}
