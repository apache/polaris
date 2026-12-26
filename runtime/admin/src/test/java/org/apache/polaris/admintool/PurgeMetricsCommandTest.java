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
package org.apache.polaris.admintool;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import jakarta.enterprise.inject.Instance;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import org.apache.polaris.persistence.relational.jdbc.JdbcMetricsReportsPurger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import picocli.CommandLine;

/**
 * Covers the error handling of the command; the purge itself is covered against PostgreSQL and
 * CockroachDB by {@link PurgeMetricsCommandTestBase}.
 */
class PurgeMetricsCommandTest {

  private final JdbcMetricsReportsPurger purger = mock(JdbcMetricsReportsPurger.class);
  private final StringWriter out = new StringWriter();
  private final StringWriter err = new StringWriter();
  private CommandLine commandLine;

  @BeforeEach
  @SuppressWarnings("unchecked")
  void setUp() {
    PurgeMetricsCommand command = new PurgeMetricsCommand();
    command.persistenceConfiguration = () -> "relational-jdbc";
    command.metricsReportsPurger = mock(Instance.class);
    when(command.metricsReportsPurger.get()).thenReturn(purger);
    command.clock = Clock.fixed(Instant.parse("2026-01-31T00:00:00Z"), ZoneOffset.UTC);
    commandLine = new CommandLine(command);
    commandLine.setOut(new PrintWriter(out));
    commandLine.setErr(new PrintWriter(err));
  }

  @Test
  void purgesTheRemainingRealmsAndReportsTheFailedOne() {
    when(purger.purgeScanReportsBefore(eq("realm1"), any(), anyInt())).thenReturn(1L);
    when(purger.purgeScanReportsBefore(eq("realm2"), any(), anyInt()))
        .thenThrow(new RuntimeException("connection lost"));
    when(purger.purgeScanReportsBefore(eq("realm3"), any(), anyInt())).thenReturn(3L);

    int exitCode =
        commandLine.execute("-r", "realm1", "-r", "realm2", "-r", "realm3", "--older-than", "P30D");

    assertThat(exitCode).isEqualTo(BaseCommand.EXIT_CODE_PURGE_ERROR);
    assertThat(out.toString())
        .contains("Purged 1 scan metrics reports from realm realm1")
        .contains("Purged 0 commit metrics reports from realm realm1")
        .doesNotContain("metrics reports from realm realm2")
        .contains("Purged 3 scan metrics reports from realm realm3")
        .contains("Purged 0 commit metrics reports from realm realm3")
        .doesNotContain("completed successfully");
    assertThat(err.toString())
        .contains("connection lost")
        .contains("Failed to purge the metrics reports of realm(s): realm2.");
  }

  @Test
  void reportsIncompatibleSchemaOnceAndDoesNotPurge() {
    doThrow(new IllegalStateException("Incompatible JDBC schema version"))
        .when(purger)
        .validateSchemaCompatibility();

    int exitCode = commandLine.execute("-r", "realm1", "-r", "realm2", "--older-than", "P30D");

    assertThat(exitCode).isEqualTo(BaseCommand.EXIT_CODE_PURGE_ERROR);
    assertThat(err.toString())
        .containsOnlyOnce(
            "Cannot purge metrics reports, no reports were deleted: Incompatible JDBC schema"
                + " version");
    verify(purger, times(1)).validateSchemaCompatibility();
    verify(purger, never()).purgeScanReportsBefore(any(), any(), anyInt());
    verify(purger, never()).purgeCommitReportsBefore(any(), any(), anyInt());
  }

  // The first duration is out of range for an Instant, the second one for epoch milliseconds.
  @ParameterizedTest
  @ValueSource(strings = {"P106751991167300D", "P110000000000D"})
  void rejectsTooLargeOlderThan(String olderThan) {
    int exitCode = commandLine.execute("-r", "realm1", "--older-than", olderThan);

    assertThat(exitCode).isEqualTo(BaseCommand.EXIT_CODE_USAGE);
    assertThat(err.toString()).contains("--older-than is too large.");
    verifyNoInteractions(purger);
  }
}
