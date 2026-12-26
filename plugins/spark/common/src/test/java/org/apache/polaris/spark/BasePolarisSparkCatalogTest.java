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
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.Closeable;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.polaris.spark.rest.GenericTable;
import org.apache.polaris.spark.utils.PolarisCatalogUtils;
import org.junit.jupiter.api.Test;

public class BasePolarisSparkCatalogTest {

  private static final class TestPolarisSparkCatalog extends BasePolarisSparkCatalog {
    @Override
    protected PolarisCatalogUtils createCatalogUtils() {
      return null;
    }

    void setCatalogs(
        org.apache.iceberg.spark.SparkCatalog icebergsSparkCatalog,
        PolarisSparkCatalog polarisSparkCatalog) {
      this.icebergsSparkCatalog = icebergsSparkCatalog;
      this.polarisSparkCatalog = polarisSparkCatalog;
    }
  }

  private static class StubPolarisCatalog implements PolarisCatalog {
    @Override
    public List<TableIdentifier> listGenericTables(Namespace ns) {
      return List.of();
    }

    @Override
    public GenericTable loadGenericTable(TableIdentifier identifier) {
      return null;
    }

    @Override
    public boolean dropGenericTable(TableIdentifier identifier) {
      return false;
    }

    @Override
    public GenericTable createGenericTable(
        TableIdentifier identifier,
        String format,
        String baseLocation,
        String doc,
        Map<String, String> props) {
      return null;
    }

    @Override
    public void close() throws IOException {}
  }

  private static final class CloseablePolarisCatalog extends StubPolarisCatalog {
    private final AtomicInteger closeCount = new AtomicInteger(0);
    private final IOException failure;

    private CloseablePolarisCatalog() {
      this(null);
    }

    private CloseablePolarisCatalog(IOException failure) {
      this.failure = failure;
    }

    @Override
    public void close() throws IOException {
      closeCount.incrementAndGet();
      if (failure != null) {
        throw failure;
      }
    }

    int closeCount() {
      return closeCount.get();
    }
  }

  private static final class CloseableIcebergSparkCatalog
      extends org.apache.iceberg.spark.SparkCatalog implements Closeable {
    private final AtomicInteger closeCount = new AtomicInteger(0);
    private final IOException failure;

    private CloseableIcebergSparkCatalog() {
      this(null);
    }

    private CloseableIcebergSparkCatalog(IOException failure) {
      this.failure = failure;
    }

    @Override
    public void close() throws IOException {
      closeCount.incrementAndGet();
      if (failure != null) {
        throw failure;
      }
    }

    int closeCount() {
      return closeCount.get();
    }
  }

  @Test
  public void testCloseBeforeInitializeIsNoop() {
    TestPolarisSparkCatalog catalog = new TestPolarisSparkCatalog();
    assertThatCode(catalog::close).doesNotThrowAnyException();
  }

  @Test
  public void testCloseClosesPolarisCatalogWithNonCloseableIcebergCatalog() throws IOException {
    TestPolarisSparkCatalog catalog = new TestPolarisSparkCatalog();
    CloseablePolarisCatalog polarisCatalog = new CloseablePolarisCatalog();
    org.apache.iceberg.spark.SparkCatalog icebergCatalog =
        new org.apache.iceberg.spark.SparkCatalog();

    catalog.setCatalogs(icebergCatalog, new PolarisSparkCatalog(polarisCatalog, null));
    catalog.close();

    assertThat(polarisCatalog.closeCount()).isEqualTo(1);
  }

  @Test
  public void testCloseClosesBothPolarisAndIcebergCatalogsWhenCloseable() throws IOException {
    TestPolarisSparkCatalog catalog = new TestPolarisSparkCatalog();
    CloseablePolarisCatalog polarisCatalog = new CloseablePolarisCatalog();
    CloseableIcebergSparkCatalog icebergCatalog = new CloseableIcebergSparkCatalog();

    catalog.setCatalogs(icebergCatalog, new PolarisSparkCatalog(polarisCatalog, null));
    catalog.close();

    assertThat(polarisCatalog.closeCount()).isEqualTo(1);
    assertThat(icebergCatalog.closeCount()).isEqualTo(1);
  }

  @Test
  public void testClosePropagatesFailure() {
    TestPolarisSparkCatalog catalog = new TestPolarisSparkCatalog();
    IOException polarisFailure = new IOException("polaris close failed");
    CloseablePolarisCatalog polarisCatalog = new CloseablePolarisCatalog(polarisFailure);
    CloseableIcebergSparkCatalog icebergCatalog = new CloseableIcebergSparkCatalog();

    catalog.setCatalogs(icebergCatalog, new PolarisSparkCatalog(polarisCatalog, null));

    assertThatThrownBy(catalog::close).isSameAs(polarisFailure);
    assertThat(polarisCatalog.closeCount()).isEqualTo(1);
  }

  @Test
  public void testClosePropagatesIcebergFailureAfterClosingPolaris() {
    TestPolarisSparkCatalog catalog = new TestPolarisSparkCatalog();
    IOException icebergFailure = new IOException("iceberg close failed");
    CloseablePolarisCatalog polarisCatalog = new CloseablePolarisCatalog();
    CloseableIcebergSparkCatalog icebergCatalog = new CloseableIcebergSparkCatalog(icebergFailure);

    catalog.setCatalogs(icebergCatalog, new PolarisSparkCatalog(polarisCatalog, null));

    assertThatThrownBy(catalog::close).isSameAs(icebergFailure);
    assertThat(polarisCatalog.closeCount()).isEqualTo(1);
    assertThat(icebergCatalog.closeCount()).isEqualTo(1);
  }

  @Test
  public void testPolarisSparkCatalogCloseClosesUnderlyingCatalog() throws IOException {
    CloseablePolarisCatalog polarisCatalog = new CloseablePolarisCatalog();
    PolarisSparkCatalog sparkCatalog = new PolarisSparkCatalog(polarisCatalog, null);
    sparkCatalog.close();
    assertThat(polarisCatalog.closeCount()).isEqualTo(1);
  }
}
