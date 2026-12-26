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

import io.quarkus.runtime.StartupEvent;
import io.quarkus.test.junit.main.Launch;
import io.quarkus.test.junit.main.LaunchResult;
import io.quarkus.test.junit.main.QuarkusMainLauncher;
import io.quarkus.test.junit.main.QuarkusMainTest;
import jakarta.enterprise.event.Observes;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Singleton;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import javax.sql.DataSource;
import org.apache.polaris.admintool.config.QuarkusPersistenceConfiguration;
import org.apache.polaris.core.entity.EventEntity;
import org.apache.polaris.core.persistence.MetaStoreManagerFactory;
import org.apache.polaris.core.persistence.bootstrap.RootCredentialsSet;
import org.junit.jupiter.api.Test;

@QuarkusMainTest
public abstract class PurgeEventsCommandTestBase {
  private static final String REALM1 = "purge-events-test-realm1";
  private static final String REALM2 = "purge-events-test-realm2";

  /** A system property with an SQL statement that the application executes when it starts. */
  private static final String STARTUP_SQL_PROPERTY = "polaris.purge-events-test.startup-sql";

  /**
   * Seeds events on every application start. This bean is global to the test application, so it
   * also runs for other test classes; it only writes events where they are supported. It is a
   * separate bean, rather than an observer on this class, so that it runs once per start and not
   * once per subclass.
   */
  @Singleton
  static class EventsSeeder {
    void seedEvents(
        @Observes StartupEvent event,
        QuarkusPersistenceConfiguration persistenceConfiguration,
        MetaStoreManagerFactory metaStoreManagerFactory,
        Instance<DataSource> dataSource)
        throws SQLException {
      if (!"relational-jdbc".equals(persistenceConfiguration.type())) {
        return;
      }
      metaStoreManagerFactory.bootstrapRealms(List.of(REALM1, REALM2), RootCredentialsSet.EMPTY);
      long now = System.currentTimeMillis();
      long old = now - Duration.ofDays(10).toMillis();
      metaStoreManagerFactory
          .getOrCreateSession(() -> REALM1)
          .writeEvents(
              LongStream.of(old, old, old, now)
                  .mapToObj(PurgeEventsCommandTestBase::event)
                  .toList());
      metaStoreManagerFactory
          .getOrCreateSession(() -> REALM2)
          .writeEvents(List.of(event(old), event(now)));
      String startupSql = System.getProperty(STARTUP_SQL_PROPERTY);
      if (startupSql != null) {
        // Not in a transaction, which CREATE INDEX CONCURRENTLY does not allow.
        try (Connection connection = dataSource.get().getConnection();
            Statement statement = connection.createStatement()) {
          statement.execute(startupSql);
        }
      }
    }
  }

  private static EventEntity event(long timestampMs) {
    return new EventEntity(
        null,
        UUID.randomUUID().toString(),
        null,
        "AFTER_CREATE_PRINCIPAL",
        timestampMs,
        "root",
        EventEntity.ResourceType.REALM,
        "principal-1");
  }

  /** One test, because its steps share the database: the index created last would affect others. */
  @Test
  public void testPurgeEvents(QuarkusMainLauncher launcher) {
    // The schema script does not create the index, so the command refuses to run.
    LaunchResult refused = launcher.launch(purgeArgs());
    assertThat(refused.exitCode()).isEqualTo(BaseCommand.EXIT_CODE_PURGE_ERROR);
    assertThat(refused.getOutput()).doesNotContain("Purging events");
    assertThat(refused.getErrorOutput())
        .contains("The events table has no usable index on (realm_id, timestamp_ms).")
        .contains("--force");

    // With --force, it purges everything seeded so far: by this start of the application, by the
    // one above and by any earlier one in this database.
    LaunchResult forced = launcher.launch(purgeArgs("--force"));
    assertThat(forced.exitCode()).isEqualTo(0);
    assertThat(forced.getErrorOutput()).contains("Warning: the events table has no usable index");
    assertThat(forced.getOutput()).contains("Purge of events completed successfully.");

    // With the index created by the statement from the error message, it does not need --force. It
    // sees exactly the old events seeded by its own start.
    String createIndex =
        refused.getErrorStream().stream()
            .map(String::trim)
            .filter(line -> line.startsWith("CREATE INDEX"))
            .findFirst()
            .orElseThrow();
    assertThat(createIndex).contains(" ON polaris_schema.events (realm_id, timestamp_ms);");
    LaunchResult purged;
    System.setProperty(STARTUP_SQL_PROPERTY, createIndex);
    try {
      purged = launcher.launch(purgeArgs());
    } finally {
      System.clearProperty(STARTUP_SQL_PROPERTY);
    }
    assertThat(purged.exitCode()).isEqualTo(0);
    assertThat(purged.getErrorOutput()).doesNotContain("usable index");
    assertThat(purged.getOutput())
        .containsPattern("Purging events older than \\S+ from realm " + REALM1)
        .contains("Purged 3 events from realm " + REALM1)
        .containsPattern("Purging events older than \\S+ from realm " + REALM2)
        .contains("Purged 1 events from realm " + REALM2)
        .contains("Purge of events completed successfully.");
  }

  private static String[] purgeArgs(String... extraArgs) {
    return Stream.concat(
            Stream.of(
                "relational-jdbc",
                "purge-events",
                "-r",
                REALM1,
                "-r",
                REALM2,
                "--older-than",
                "P1D",
                "--batch-size",
                "2"),
            Stream.of(extraArgs))
        .toArray(String[]::new);
  }

  @Test
  @Launch(
      value = {"relational-jdbc", "purge-events", "-r", REALM1, "--older-than", "PT0S"},
      exitCode = BaseCommand.EXIT_CODE_USAGE)
  public void testZeroOlderThan(LaunchResult result) {
    assertThat(result.getErrorOutput()).contains("--older-than must be a positive duration.");
  }
}
