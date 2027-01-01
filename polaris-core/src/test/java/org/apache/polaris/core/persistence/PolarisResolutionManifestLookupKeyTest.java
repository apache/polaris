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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Set;
import org.apache.polaris.core.PolarisDefaultDiagServiceImpl;
import org.apache.polaris.core.auth.PolarisPrincipal;
import org.apache.polaris.core.collection.AttributeMap;
import org.apache.polaris.core.context.RealmContext;
import org.apache.polaris.core.entity.PolarisEntitySubType;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.persistence.resolver.PolarisResolutionManifest;
import org.apache.polaris.core.persistence.resolver.Resolvable;
import org.apache.polaris.core.persistence.resolver.ResolvedPathKey;
import org.apache.polaris.core.persistence.resolver.Resolver;
import org.apache.polaris.core.persistence.resolver.ResolverFactory;
import org.apache.polaris.core.persistence.resolver.ResolverPath;
import org.apache.polaris.core.persistence.resolver.ResolverStatus;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

public class PolarisResolutionManifestLookupKeyTest {

  @Test
  void pathKeyLookupResolvesRegisteredPath() {
    Resolver resolver = Mockito.mock(Resolver.class);
    ResolverFactory resolverFactory = Mockito.mock(ResolverFactory.class);
    RealmContext realmContext = Mockito.mock(RealmContext.class);
    when(resolverFactory.createResolver(any(), anyString())).thenReturn(resolver);
    when(resolver.resolveAll()).thenReturn(new ResolverStatus(ResolverStatus.StatusEnum.SUCCESS));
    when(resolver.getIsPassthroughFacade()).thenReturn(false);

    ResolvedPolarisEntity referenceCatalog = Mockito.mock(ResolvedPolarisEntity.class);
    ResolvedPolarisEntity resolvedLeaf = Mockito.mock(ResolvedPolarisEntity.class);
    when(resolver.getResolvedReferenceCatalog()).thenReturn(referenceCatalog);
    when(resolver.getResolvedPaths()).thenReturn(List.of(List.of(resolvedLeaf)));

    PolarisResolutionManifest manifest =
        new PolarisResolutionManifest(
            new PolarisDefaultDiagServiceImpl(),
            realmContext,
            resolverFactory,
            PolarisPrincipal.of("p", AttributeMap.EMPTY, Set.of()),
            "catalog");

    ResolverPath tablePath = new ResolverPath(List.of("ns1", "tbl1"), PolarisEntityType.TABLE_LIKE);
    manifest.addPath(tablePath);
    manifest.resolveAll();

    var byKey = manifest.getResolvedPath(ResolvedPathKey.of(tablePath), false);
    assertThat(byKey.getResolvedFullPath()).containsExactly(referenceCatalog, resolvedLeaf);
  }

  @Test
  void passthroughResolvedPathResolvesOnlyRequestedPathsNotFullGraph() {
    Resolver resolver = Mockito.mock(Resolver.class);
    ResolverFactory resolverFactory = Mockito.mock(ResolverFactory.class);
    RealmContext realmContext = Mockito.mock(RealmContext.class);
    when(resolverFactory.createResolver(any(), anyString())).thenReturn(resolver);
    when(resolver.resolveSelections(Set.of(Resolvable.REQUESTED_PATHS)))
        .thenReturn(new ResolverStatus(ResolverStatus.StatusEnum.SUCCESS));

    ResolvedPolarisEntity referenceCatalog = Mockito.mock(ResolvedPolarisEntity.class);
    ResolvedPolarisEntity resolvedLeaf = Mockito.mock(ResolvedPolarisEntity.class);
    when(resolver.getResolvedReferenceCatalog()).thenReturn(referenceCatalog);
    when(resolver.getResolvedPath()).thenReturn(List.of(resolvedLeaf));

    PolarisResolutionManifest manifest =
        new PolarisResolutionManifest(
            new PolarisDefaultDiagServiceImpl(),
            realmContext,
            resolverFactory,
            PolarisPrincipal.of("p", AttributeMap.EMPTY, Set.of()),
            "catalog");

    ResolverPath tablePath = new ResolverPath(List.of("ns1", "tbl1"), PolarisEntityType.TABLE_LIKE);
    manifest.addPassthroughPath(tablePath);

    var resolved = manifest.getPassthroughResolvedPath(ResolvedPathKey.of(tablePath));

    assertThat(resolved.getResolvedFullPath()).containsExactly(referenceCatalog, resolvedLeaf);
    verify(resolver).resolveSelections(Set.of(Resolvable.REQUESTED_PATHS));
    verify(resolver, never()).resolveAll();
  }

  @Test
  void pathKeyLookupFailsForUnregisteredPath() {
    Resolver resolver = Mockito.mock(Resolver.class);
    ResolverFactory resolverFactory = Mockito.mock(ResolverFactory.class);
    RealmContext realmContext = Mockito.mock(RealmContext.class);
    when(resolverFactory.createResolver(any(), anyString())).thenReturn(resolver);
    when(resolver.resolveAll()).thenReturn(new ResolverStatus(ResolverStatus.StatusEnum.SUCCESS));
    when(resolver.getIsPassthroughFacade()).thenReturn(false);
    when(resolver.getResolvedReferenceCatalog())
        .thenReturn(Mockito.mock(ResolvedPolarisEntity.class));
    when(resolver.getResolvedPaths()).thenReturn(List.of());

    PolarisResolutionManifest manifest =
        new PolarisResolutionManifest(
            new PolarisDefaultDiagServiceImpl(),
            realmContext,
            resolverFactory,
            PolarisPrincipal.of("p", AttributeMap.EMPTY, Set.of()),
            "catalog");
    manifest.resolveAll();

    assertThatThrownBy(() ->
            manifest.getResolvedPath(
                ResolvedPathKey.of(List.of("does_not_exist"), PolarisEntityType.NAMESPACE), false))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("never_registered_key_for_resolved_path");
  }

  /** The registered paths can be many siblings, so a failed check must name only the bad key. */
  @Test
  void failedLookupsNameOnlyTheRequestedKey() {
    ResolverFactory resolverFactory = Mockito.mock(ResolverFactory.class);
    when(resolverFactory.createResolver(any(), anyString()))
        .thenReturn(Mockito.mock(Resolver.class));

    PolarisResolutionManifest manifest =
        new PolarisResolutionManifest(
            new PolarisDefaultDiagServiceImpl(),
            Mockito.mock(RealmContext.class),
            resolverFactory,
            PolarisPrincipal.of("p", AttributeMap.EMPTY, Set.of()),
            "catalog");
    ResolverPath sibling = new ResolverPath(List.of("sibling"), PolarisEntityType.NAMESPACE);
    manifest.addPath(sibling);
    manifest.addPassthroughPath(sibling);
    manifest.addTopLevelName("sibling", PolarisEntityType.PRINCIPAL_ROLE, false);

    ResolvedPathKey missing = ResolvedPathKey.of(List.of("missing"), PolarisEntityType.NAMESPACE);
    List<ThrowingCallable> lookups =
        List.of(
            () -> manifest.getResolvedPath(missing, false),
            () -> manifest.getLeafSubType(missing),
            () -> manifest.getPassthroughResolvedPath(missing),
            () -> manifest.getResolvedTopLevelEntity("missing", PolarisEntityType.PRINCIPAL_ROLE));
    assertThat(lookups)
        .allSatisfy(lookup ->
            assertThatThrownBy(lookup)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("missing")
                .hasMessageNotContaining("sibling"));
  }

  @Test
  void pathKeyLookupUsesLastRegistrationForDuplicateCanonicalPath() {
    Resolver resolver = Mockito.mock(Resolver.class);
    ResolverFactory resolverFactory = Mockito.mock(ResolverFactory.class);
    RealmContext realmContext = Mockito.mock(RealmContext.class);
    when(resolverFactory.createResolver(any(), anyString())).thenReturn(resolver);
    when(resolver.resolveAll()).thenReturn(new ResolverStatus(ResolverStatus.StatusEnum.SUCCESS));
    when(resolver.getIsPassthroughFacade()).thenReturn(false);

    ResolvedPolarisEntity resolvedLeaf = Mockito.mock(ResolvedPolarisEntity.class);
    when(resolver.getResolvedReferenceCatalog())
        .thenReturn(Mockito.mock(ResolvedPolarisEntity.class));
    when(resolver.getResolvedPaths())
        .thenReturn(List.of(List.of(resolvedLeaf), List.of(resolvedLeaf)));

    PolarisResolutionManifest manifest =
        new PolarisResolutionManifest(
            new PolarisDefaultDiagServiceImpl(),
            realmContext,
            resolverFactory,
            PolarisPrincipal.of("p", AttributeMap.EMPTY, Set.of()),
            "catalog");

    ResolverPath nonOptionalPath =
        new ResolverPath(List.of("ns1", "tbl1"), PolarisEntityType.TABLE_LIKE, false);
    ResolverPath optionalPath =
        new ResolverPath(List.of("ns1", "tbl1"), PolarisEntityType.TABLE_LIKE, true);

    manifest.addPath(nonOptionalPath);
    manifest.addPath(optionalPath);
    manifest.resolveAll();

    assertThat(manifest.getResolvedPath(ResolvedPathKey.of(optionalPath), false)).isNull();
  }

  /**
   * A failed {@code resolveAll()} must not be read back as a resolved catalog: the callers that ask
   * for the reference catalog turn a null into a catalog NOT_FOUND response.
   */
  @Test
  void referenceCatalogIsNullWhenResolveAllDidNotSucceed() {
    Resolver resolver = Mockito.mock(Resolver.class);
    ResolverFactory resolverFactory = Mockito.mock(ResolverFactory.class);
    RealmContext realmContext = Mockito.mock(RealmContext.class);
    when(resolverFactory.createResolver(any(), anyString())).thenReturn(resolver);
    when(resolver.resolveAll())
        .thenReturn(new ResolverStatus(PolarisEntityType.CATALOG, "catalog"));

    PolarisResolutionManifest manifest =
        new PolarisResolutionManifest(
            new PolarisDefaultDiagServiceImpl(),
            realmContext,
            resolverFactory,
            PolarisPrincipal.of("p", AttributeMap.EMPTY, Set.of()),
            "catalog");
    manifest.resolveAll();

    assertThat(manifest.getResolvedReferenceCatalogEntity(false)).isNull();
    verify(resolver, never()).getResolvedReferenceCatalog();
  }

  /**
   * Same for a leaf subtype: an unresolved path has no leaf, and the callers that ask for one treat
   * {@link PolarisEntitySubType#NULL_SUBTYPE} as "nothing is in the way" and go on to report the
   * unresolved parent.
   */
  @Test
  void leafSubTypeIsNullSubTypeWhenResolveAllDidNotSucceed() {
    Resolver resolver = Mockito.mock(Resolver.class);
    ResolverFactory resolverFactory = Mockito.mock(ResolverFactory.class);
    RealmContext realmContext = Mockito.mock(RealmContext.class);
    when(resolverFactory.createResolver(any(), anyString())).thenReturn(resolver);

    ResolverPath tablePath = new ResolverPath(List.of("ns1", "tbl1"), PolarisEntityType.TABLE_LIKE);
    when(resolver.resolveAll()).thenReturn(new ResolverStatus(tablePath, 0));

    PolarisResolutionManifest manifest =
        new PolarisResolutionManifest(
            new PolarisDefaultDiagServiceImpl(),
            realmContext,
            resolverFactory,
            PolarisPrincipal.of("p", AttributeMap.EMPTY, Set.of()),
            "catalog");
    manifest.addPath(tablePath);
    manifest.resolveAll();

    assertThat(manifest.getLeafSubType(ResolvedPathKey.of(tablePath)))
        .isEqualTo(PolarisEntitySubType.NULL_SUBTYPE);
    verify(resolver, never()).getResolvedPaths();
  }
}
