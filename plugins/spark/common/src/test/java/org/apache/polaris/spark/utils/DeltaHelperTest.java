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
package org.apache.polaris.spark.utils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import java.lang.reflect.Field;
import org.apache.polaris.spark.NoopDeltaCatalog;
import org.apache.polaris.spark.PolarisSparkCatalog;
import org.apache.spark.sql.connector.catalog.DelegatingCatalogExtension;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.jupiter.api.Test;

public class DeltaHelperTest {

  @Test
  public void testLoadDeltaCatalogWithNoopDeltaCatalog() {
    CaseInsensitiveStringMap options =
        new CaseInsensitiveStringMap(
            ImmutableMap.of(
                DeltaHelper.DELTA_CATALOG_IMPL_KEY, "org.apache.polaris.spark.NoopDeltaCatalog"));
    DeltaHelper helper = new DeltaHelper(options);
    PolarisSparkCatalog polarisSparkCatalog = mock(PolarisSparkCatalog.class);

    TableCatalog deltaCatalog = helper.loadDeltaCatalog(polarisSparkCatalog);

    assertThat(deltaCatalog).isNotNull();
    assertThat(deltaCatalog).isInstanceOf(NoopDeltaCatalog.class);
    assertThat(deltaCatalog).isInstanceOf(DelegatingCatalogExtension.class);
  }

  @Test
  public void testLoadDeltaCatalogCachesInstance() {
    CaseInsensitiveStringMap options =
        new CaseInsensitiveStringMap(
            ImmutableMap.of(
                DeltaHelper.DELTA_CATALOG_IMPL_KEY, "org.apache.polaris.spark.NoopDeltaCatalog"));
    DeltaHelper helper = new DeltaHelper(options);
    PolarisSparkCatalog polarisSparkCatalog = mock(PolarisSparkCatalog.class);

    TableCatalog deltaCatalog1 = helper.loadDeltaCatalog(polarisSparkCatalog);
    TableCatalog deltaCatalog2 = helper.loadDeltaCatalog(polarisSparkCatalog);

    // Should return the same cached instance
    assertThat(deltaCatalog1).isSameAs(deltaCatalog2);
  }

  @Test
  public void testCreateDeltaCatalogReturnsNewInstanceWithGivenDelegate() throws Exception {
    CaseInsensitiveStringMap options =
        new CaseInsensitiveStringMap(
            ImmutableMap.of(
                DeltaHelper.DELTA_CATALOG_IMPL_KEY, "org.apache.polaris.spark.NoopDeltaCatalog"));
    DeltaHelper helper = new DeltaHelper(options);
    PolarisSparkCatalog sharedDelegate = mock(PolarisSparkCatalog.class);
    PolarisSparkCatalog createDelegate = mock(PolarisSparkCatalog.class);
    when(sharedDelegate.name()).thenReturn("shared");
    when(createDelegate.name()).thenReturn("create");

    TableCatalog sharedCatalog = helper.loadDeltaCatalog(sharedDelegate);
    TableCatalog createCatalog1 = helper.createDeltaCatalog(createDelegate);
    TableCatalog createCatalog2 = helper.createDeltaCatalog(createDelegate);

    // Each create gets its own Delta catalog, which calls back the delegate it was given, and the
    // shared one is left as is.
    assertThat(createCatalog1).isNotSameAs(createCatalog2).isNotSameAs(sharedCatalog);
    assertThat(createCatalog1.name()).isEqualTo("create");
    assertThat(sharedCatalog.name()).isEqualTo("shared");
    assertThat(helper.loadDeltaCatalog(sharedDelegate)).isSameAs(sharedCatalog);

    Field field = createCatalog2.getClass().getDeclaredField("isUnityCatalog");
    field.setAccessible(true);
    assertThat((boolean) field.get(createCatalog2)).isTrue();
  }


  @Test
  public void testCreateDeltaCatalogInitializesDeltaCatalog() {
    CaseInsensitiveStringMap options =
        new CaseInsensitiveStringMap(
            ImmutableMap.of(
                DeltaHelper.DELTA_CATALOG_IMPL_KEY, "org.apache.polaris.spark.NoopDeltaCatalog"));
    DeltaHelper helper = new DeltaHelper(options);
    PolarisSparkCatalog polarisSparkCatalog = mock(PolarisSparkCatalog.class);
    when(polarisSparkCatalog.name()).thenReturn("polaris");

    NoopDeltaCatalog deltaCatalog =
        (NoopDeltaCatalog) helper.createDeltaCatalog(polarisSparkCatalog);

    // Delta 4.3+ reads these options on the first create; they must not be null, and the
    // Delta REST API must stay off unless the user enabled it.
    assertThat(deltaCatalog.initializedName()).isEqualTo("polaris");
    assertThat(deltaCatalog.initializedOptions()).isNotNull();
    assertThat(deltaCatalog.initializedOptions().get("deltaRestApi.enabled")).isEqualTo("false");
  }

  @Test
  public void testCreateDeltaCatalogKeepsUserDeltaRestApiSetting() {
    CaseInsensitiveStringMap options =
        new CaseInsensitiveStringMap(
            ImmutableMap.of(
                DeltaHelper.DELTA_CATALOG_IMPL_KEY,
                "org.apache.polaris.spark.NoopDeltaCatalog",
                "deltaRestApi.enabled",
                "true"));
    DeltaHelper helper = new DeltaHelper(options);
    PolarisSparkCatalog polarisSparkCatalog = mock(PolarisSparkCatalog.class);
    when(polarisSparkCatalog.name()).thenReturn("polaris");

    NoopDeltaCatalog deltaCatalog =
        (NoopDeltaCatalog) helper.createDeltaCatalog(polarisSparkCatalog);

    assertThat(deltaCatalog.initializedOptions().get("deltaRestApi.enabled")).isEqualTo("true");
  }

  @Test
  public void testCreateDeltaCatalogCanonicalizesDifferentlyCasedDeltaRestApiKey() {
    CaseInsensitiveStringMap options =
        new CaseInsensitiveStringMap(
            ImmutableMap.of(
                DeltaHelper.DELTA_CATALOG_IMPL_KEY,
                "org.apache.polaris.spark.NoopDeltaCatalog",
                "deltarestapi.enabled",
                "true"));
    DeltaHelper helper = new DeltaHelper(options);
    PolarisSparkCatalog polarisSparkCatalog = mock(PolarisSparkCatalog.class);
    when(polarisSparkCatalog.name()).thenReturn("polaris");

    NoopDeltaCatalog deltaCatalog =
        (NoopDeltaCatalog) helper.createDeltaCatalog(polarisSparkCatalog);

    // The user's value must survive under the canonical key Delta reads, with no
    // differently-cased duplicate left behind to shadow it with the default.
    assertThat(deltaCatalog.initializedOptions().get("deltaRestApi.enabled")).isEqualTo("true");
    assertThat(deltaCatalog.initializedOptions().asCaseSensitiveMap())
        .doesNotContainKey("deltarestapi.enabled");
  }

  @Test
  public void testLoadDeltaCatalogWithNonExistentClass() {
    CaseInsensitiveStringMap options =
        new CaseInsensitiveStringMap(
            ImmutableMap.of(
                DeltaHelper.DELTA_CATALOG_IMPL_KEY, "com.example.NonExistentDeltaCatalog"));
    DeltaHelper helper = new DeltaHelper(options);
    PolarisSparkCatalog polarisSparkCatalog = mock(PolarisSparkCatalog.class);

    assertThatThrownBy(() -> helper.loadDeltaCatalog(polarisSparkCatalog))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Cannot initialize Delta Catalog")
        .hasMessageContaining("com.example.NonExistentDeltaCatalog");
  }

  @Test
  public void testLoadDeltaCatalogSetsIsUnityCatalogField() throws Exception {
    CaseInsensitiveStringMap options =
        new CaseInsensitiveStringMap(
            ImmutableMap.of(
                DeltaHelper.DELTA_CATALOG_IMPL_KEY, "org.apache.polaris.spark.NoopDeltaCatalog"));
    DeltaHelper helper = new DeltaHelper(options);
    PolarisSparkCatalog polarisSparkCatalog = mock(PolarisSparkCatalog.class);

    TableCatalog deltaCatalog = helper.loadDeltaCatalog(polarisSparkCatalog);

    // Verify that the isUnityCatalog field is set to true using reflection
    java.lang.reflect.Field field = deltaCatalog.getClass().getDeclaredField("isUnityCatalog");
    field.setAccessible(true);
    boolean isUnityCatalog = (boolean) field.get(deltaCatalog);

    assertThat(isUnityCatalog).isTrue();
  }

  @Test
  public void testLoadDeltaCatalogWithCaseInsensitiveOptions() {
    // Test that options are case-insensitive
    CaseInsensitiveStringMap options =
        new CaseInsensitiveStringMap(
            ImmutableMap.of("DELTA-CATALOG-IMPL", "org.apache.polaris.spark.NoopDeltaCatalog"));
    DeltaHelper helper = new DeltaHelper(options);
    PolarisSparkCatalog polarisSparkCatalog = mock(PolarisSparkCatalog.class);

    TableCatalog deltaCatalog = helper.loadDeltaCatalog(polarisSparkCatalog);

    assertThat(deltaCatalog).isNotNull();
    assertThat(deltaCatalog).isInstanceOf(NoopDeltaCatalog.class);
  }
}
