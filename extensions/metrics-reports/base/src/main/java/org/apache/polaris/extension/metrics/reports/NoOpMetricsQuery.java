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
package org.apache.polaris.extension.metrics.reports;

import io.quarkus.arc.DefaultBean;
import jakarta.enterprise.context.ApplicationScoped;
import java.util.List;
import java.util.Set;
import org.apache.polaris.core.persistence.metrics.MetricsRecordIdentity;
import org.apache.polaris.core.persistence.pagination.Page;
import org.apache.polaris.core.persistence.pagination.PageToken;
import org.apache.polaris.extension.metrics.spi.MetricsQuerySpi;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

/**
 * No-op default implementation of {@link MetricsQuerySpi} that returns empty pages.
 *
 * <p>Annotated {@link DefaultBean} so it is only active when no other {@link MetricsQuerySpi} is
 * present. The server selects the query backend in {@code ServiceProducers} from {@code
 * polaris.iceberg-metrics.reporting.type}; {@code log} and {@code no-op} return empty pages even
 * when the JDBC metrics extension is on the classpath.
 */
@ApplicationScoped
@DefaultBean
public class NoOpMetricsQuery implements MetricsQuerySpi {

  @Override
  public Page<MetricsRecordIdentity> listReports(
      @NonNull Set<MetricType> metricTypes,
      long catalogId,
      @NonNull List<TableSelector> tables,
      @Nullable Long timestampFrom,
      @Nullable Long timestampTo,
      @NonNull PageToken pageToken) {
    return Page.fromItems(List.of());
  }
}
