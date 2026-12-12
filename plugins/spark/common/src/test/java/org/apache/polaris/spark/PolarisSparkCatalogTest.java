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
package org.apache.polaris.spark;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.polaris.spark.utils.PolarisCatalogUtils;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

public class PolarisSparkCatalogTest {
  private static final StructType SCHEMA = new StructType().add("id", "long");
  private static final Identifier IDENT = Identifier.of(new String[] {"ns"}, "tbl");
  private static final TableIdentifier TABLE_IDENT = TableIdentifier.of("ns", "tbl");

  /** The properties a delegating catalog such as Delta passes back, without user properties. */
  private static final Map<String, String> DELEGATING_CATALOG_PROPERTIES =
      Map.of(
          PolarisCatalogUtils.TABLE_PROVIDER_KEY, "delta",
          TableCatalog.PROP_LOCATION, "file:///delta/location");

  private PolarisInMemoryCatalog polarisCatalog;
  private PolarisSparkCatalog sparkCatalog;
  private MockedStatic<PolarisCatalogUtils> mockedCatalogUtils;

  @BeforeEach
  public void setup() {
    polarisCatalog = new PolarisInMemoryCatalog();
    polarisCatalog.initialize("test", Map.of());
    polarisCatalog.createNamespace(Namespace.of("ns"));
    sparkCatalog = new PolarisSparkCatalog(polarisCatalog, null);
    sparkCatalog.initialize("polaris", CaseInsensitiveStringMap.empty());
    // Loading the created Spark table needs an active SparkSession and the format's data source,
    // which are irrelevant to the properties stored in Polaris.
    mockedCatalogUtils = Mockito.mockStatic(PolarisCatalogUtils.class);
  }

  @AfterEach
  public void tearDown() {
    mockedCatalogUtils.close();
  }

  @Test
  public void testDelegatedCreateRestoresOriginalProperties() throws Exception {
    PolarisSparkCatalog delegate =
        sparkCatalog.forDelegatedCreate(
            Map.of(
                "test-owner", "test-user",
                TableCatalog.OPTION_PREFIX + "fs.s3a.secret.key", "secret",
                PolarisCatalogUtils.TABLE_PROVIDER_KEY, "user-provider",
                TableCatalog.PROP_LOCATION, "file:///user/location"));

    // The delegating catalog drops the user properties and passes its own values, which win. The
    // write option is not a table property and must not be restored.
    delegate.createTable(IDENT, SCHEMA, new Transform[0], DELEGATING_CATALOG_PROPERTIES);

    assertThat(delegate.name()).isEqualTo(sparkCatalog.name());
    assertThat(polarisCatalog.loadGenericTable(TABLE_IDENT).properties())
        .containsExactlyInAnyOrderEntriesOf(
            Map.of(
                "test-owner", "test-user",
                PolarisCatalogUtils.TABLE_PROVIDER_KEY, "delta",
                TableCatalog.PROP_LOCATION, "file:///delta/location"));
  }

  @Test
  public void testDelegatedCreateLeavesSharedCatalogUnchanged() throws Exception {
    sparkCatalog.forDelegatedCreate(Map.of("test-owner", "test-user"));

    sparkCatalog.createTable(IDENT, SCHEMA, new Transform[0], DELEGATING_CATALOG_PROPERTIES);

    assertThat(polarisCatalog.loadGenericTable(TABLE_IDENT).properties())
        .containsExactlyInAnyOrderEntriesOf(DELEGATING_CATALOG_PROPERTIES);
  }

  @Test
  public void testConcurrentDelegatedCreatesOnOtherThreads() throws Exception {
    int creates = 8;
    List<PolarisSparkCatalog> delegates = new ArrayList<>();
    for (int i = 0; i < creates; i++) {
      delegates.add(sparkCatalog.forDelegatedCreate(Map.of("create", "create-" + i)));
    }

    // The delegating catalog may call back its delegate on any thread, not only on the one that
    // built it, and other creates may run at the same time.
    CountDownLatch start = new CountDownLatch(1);
    ExecutorService executor = Executors.newFixedThreadPool(creates);
    try {
      List<Future<?>> futures = new ArrayList<>();
      for (int i = 0; i < creates; i++) {
        PolarisSparkCatalog delegate = delegates.get(i);
        Identifier ident = Identifier.of(new String[] {"ns"}, "tbl" + i);
        futures.add(
            executor.submit(
                () -> {
                  start.await();
                  // Static mocks only apply to the thread that opens them.
                  try (MockedStatic<PolarisCatalogUtils> ignored =
                      Mockito.mockStatic(PolarisCatalogUtils.class)) {
                    return delegate.createTable(
                        ident, SCHEMA, new Transform[0], DELEGATING_CATALOG_PROPERTIES);
                  }
                }));
      }
      start.countDown();
      for (Future<?> future : futures) {
        future.get(30, TimeUnit.SECONDS);
      }
    } finally {
      executor.shutdownNow();
    }

    for (int i = 0; i < creates; i++) {
      assertThat(polarisCatalog.loadGenericTable(TableIdentifier.of("ns", "tbl" + i)).properties())
          .containsExactlyInAnyOrderEntriesOf(
              Map.of(
                  "create", "create-" + i,
                  PolarisCatalogUtils.TABLE_PROVIDER_KEY, "delta",
                  TableCatalog.PROP_LOCATION, "file:///delta/location"));
    }
  }
}
