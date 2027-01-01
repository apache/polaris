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
package org.apache.polaris.service.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.smallrye.common.annotation.Identifier;
import jakarta.enterprise.inject.Instance;
import java.util.List;
import java.util.Set;
import org.apache.polaris.core.persistence.pagination.PageToken;
import org.apache.polaris.extension.metrics.spi.MetricsQuerySpi;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ServiceProducersMetricsQueryTest {

  @ParameterizedTest
  @ValueSource(strings = {"no-op", "log", "default"})
  void nonPersistingTypesReturnEmptyPagesWithoutSelectingJdbc(String type) {
    @SuppressWarnings("unchecked")
    Instance<MetricsQuerySpi> queries = mock(Instance.class);
    MetricsQuerySpi spi = new ServiceProducers().metricsQuery(() -> type, queries);

    assertThat(
            spi.listReports(
                    Set.of(MetricsQuerySpi.MetricType.SCAN),
                    1L,
                    List.of(),
                    null,
                    null,
                    PageToken.fromLimit(10))
                .items())
        .isEmpty();
    verify(queries, never()).select(Identifier.Literal.of("persisting"));
  }

  @Test
  void persistingTypeUsesIdentifiedJdbcQuery() {
    MetricsQuerySpi jdbc = mock(MetricsQuerySpi.class);
    @SuppressWarnings("unchecked")
    Instance<MetricsQuerySpi> queries = mock(Instance.class);
    @SuppressWarnings("unchecked")
    Instance<MetricsQuerySpi> selected = mock(Instance.class);
    when(queries.select(Identifier.Literal.of("persisting"))).thenReturn(selected);
    when(selected.isResolvable()).thenReturn(true);
    when(selected.get()).thenReturn(jdbc);

    assertThat(new ServiceProducers().metricsQuery(() -> "persisting", queries)).isSameAs(jdbc);
  }

  @Test
  void persistingTypeWithoutJdbcExtensionFails() {
    @SuppressWarnings("unchecked")
    Instance<MetricsQuerySpi> queries = mock(Instance.class);
    @SuppressWarnings("unchecked")
    Instance<MetricsQuerySpi> selected = mock(Instance.class);
    when(queries.select(Identifier.Literal.of("persisting"))).thenReturn(selected);
    when(selected.isResolvable()).thenReturn(false);

    assertThatThrownBy(() -> new ServiceProducers().metricsQuery(() -> "persisting", queries))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("persisting");
  }
}
