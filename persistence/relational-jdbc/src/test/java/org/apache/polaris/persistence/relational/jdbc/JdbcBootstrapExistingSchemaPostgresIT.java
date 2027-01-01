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
package org.apache.polaris.persistence.relational.jdbc;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.polaris.containerspec.ContainerSpecHelper.containerSpecHelper;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.polaris.core.PolarisCallContext;
import org.apache.polaris.core.PolarisDefaultDiagServiceImpl;
import org.apache.polaris.core.context.RealmContext;
import org.apache.polaris.core.entity.PolarisPrivilege;
import org.apache.polaris.core.entity.PrincipalEntity;
import org.apache.polaris.core.entity.PrincipalRoleEntity;
import org.apache.polaris.core.persistence.PolarisMetaStoreManager;
import org.apache.polaris.core.persistence.bootstrap.RootCredentialsSet;
import org.apache.polaris.core.persistence.dao.entity.PrincipalSecretsResult;
import org.apache.polaris.persistence.relational.jdbc.models.ModelGrantRecord;
import org.apache.polaris.test.commons.PostgresRelationalJdbcLifeCycleManagement;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Bootstraps a realm in a PostgreSQL database that already serves another realm. Each test uses its
 * own schema, and a separate factory per process: one for the server and one for the admin tool.
 */
@Testcontainers
@Timeout(120)
class JdbcBootstrapExistingSchemaPostgresIT {

  private static final String SERVED_REALM = "served-realm";
  private static final String NEW_REALM = "new-realm";

  @Container
  private static final PostgreSQLContainer POSTGRES =
      new PostgreSQLContainer(
          containerSpecHelper("postgres", PostgresRelationalJdbcLifeCycleManagement.class)
              .dockerImageName(null)
              .asCompatibleSubstituteFor("postgres"));

  private static final AtomicInteger SCHEMA_COUNTER = new AtomicInteger();

  private ExecutorService executor;
  private String schema;

  @BeforeEach
  void createSchema() throws SQLException {
    schema = "polaris_" + SCHEMA_COUNTER.incrementAndGet();
    executor = Executors.newCachedThreadPool();
    execute("CREATE SCHEMA " + schema);
  }

  @AfterEach
  void stopExecutor() {
    executor.shutdownNow();
  }

  @Test
  void bootstrapOfAnotherRealmDoesNotDeadlockWithAGrant() throws Exception {
    bootstrap(newFactory(), SERVED_REALM);

    // The grant stops between its two statements: the grant record is written, the entities are not
    CountDownLatch grantRecordWritten = new CountDownLatch(1);
    CountDownLatch continueGrant = new CountDownLatch(1);
    JdbcMetaStoreManagerFactory server =
        newFactory(
            new DatasourceOperations(dataSource(), configuration()) {
              @Override
              public Integer execute(Connection connection, QueryGenerator.PreparedQuery query)
                  throws SQLException {
                Integer result = super.execute(connection, query);
                if (query.sql().startsWith("INSERT INTO " + ModelGrantRecord.TABLE_NAME)) {
                  grantRecordWritten.countDown();
                  await(continueGrant);
                }
                return result;
              }
            });
    Future<?> grant = executor.submit(() -> grantRoleToRoot(server));
    await(grantRecordWritten);

    Future<Map<String, PrincipalSecretsResult>> bootstrap;
    try {
      bootstrap = executor.submit(() -> bootstrap(newFactory(), NEW_REALM));
      awaitDoneOrBlocked(bootstrap);
    } finally {
      continueGrant.countDown();
    }

    assertThatCode(() -> grant.get(30, SECONDS)).doesNotThrowAnyException();
    assertThat(bootstrap.get(30, SECONDS).get(NEW_REALM).isSuccess()).isTrue();
  }

  @Test
  void bootstrapOfAnotherRealmDoesNotBlockWritesWhileAnotherTableIsBusy() throws Exception {
    JdbcMetaStoreManagerFactory server = newFactory();
    bootstrap(server, SERVED_REALM);

    try (Connection cleanup = dataSource().getConnection();
        Statement statement = cleanup.createStatement()) {
      // A long-running deletion of old metrics reports
      cleanup.setAutoCommit(false);
      statement.executeUpdate("DELETE FROM scan_metrics_report WHERE timestamp_ms < 0");

      Future<Map<String, PrincipalSecretsResult>> bootstrap =
          executor.submit(() -> bootstrap(newFactory(), NEW_REALM));
      awaitDoneOrBlocked(bootstrap);

      Future<?> write = executor.submit(() -> createPrincipalRole(server, "role"));
      assertThat(write).succeedsWithin(10, SECONDS);
      assertThat(bootstrap).succeedsWithin(10, SECONDS);
    }
  }

  @Test
  void bootstrapOfAnotherRealmDoesNotRequireTableOwnership() throws Exception {
    bootstrap(newFactory(), SERVED_REALM);

    String user = schema + "_user";
    execute(
        "CREATE ROLE " + user + " LOGIN PASSWORD 'secret'",
        "GRANT USAGE ON SCHEMA " + schema + " TO " + user,
        "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA " + schema + " TO " + user);
    PGSimpleDataSource dataSource = dataSource();
    dataSource.setUser(user);
    dataSource.setPassword("secret");

    JdbcMetaStoreManagerFactory adminTool =
        newFactory(new DatasourceOperations(dataSource, configuration()));

    assertThat(bootstrap(adminTool, NEW_REALM).get(NEW_REALM).isSuccess()).isTrue();
  }

  @Test
  void initScriptRunsOnlyIfNoVersionIsRecorded() throws Exception {
    DatasourceOperations operations = new DatasourceOperations(dataSource(), configuration());
    assertThat(operations.requiresInitScript()).isTrue();

    bootstrap(newFactory(operations), SERVED_REALM);
    assertThat(operations.requiresInitScript()).isFalse();

    execute("DELETE FROM version");
    assertThat(operations.requiresInitScript()).isTrue();
  }

  @ParameterizedTest
  @ValueSource(ints = {-1, 1})
  void bootstrapRejectsAnotherSchemaVersionWithoutChangingTheSchema(int difference)
      throws Exception {
    bootstrap(newFactory(), SERVED_REALM);
    int version = DatasourceOperations.CURRENT_SCHEMA_VERSION + difference;
    execute("UPDATE version SET version_value = " + version, "DROP TABLE commit_metrics_report");

    assertThatThrownBy(() -> bootstrap(newFactory(), NEW_REALM))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Incompatible JDBC schema version " + version);
    assertThatThrownBy(() -> execute("SELECT 1 FROM commit_metrics_report"))
        .hasMessageContaining("does not exist");
  }

  @Test
  void bootstrapSucceedsAfterAFailedInitScript() throws Exception {
    // A view in the place of a table makes the init script fail half-way
    execute("CREATE VIEW commit_metrics_report AS SELECT 1 AS report_id");
    assertThatThrownBy(() -> bootstrap(newFactory(), NEW_REALM))
        .hasMessageContaining("Error executing sql script");

    execute("DROP VIEW commit_metrics_report");
    assertThat(bootstrap(newFactory(), NEW_REALM).get(NEW_REALM).isSuccess()).isTrue();
  }

  private static RelationalJdbcConfiguration configuration() {
    return SimpleRelationalJdbcConfiguration.forDatabaseType(DatabaseType.POSTGRES);
  }

  private JdbcMetaStoreManagerFactory newFactory() {
    return newFactory(new DatasourceOperations(dataSource(), configuration()));
  }

  private static JdbcMetaStoreManagerFactory newFactory(DatasourceOperations operations) {
    JdbcMetaStoreManagerFactory factory = new JdbcMetaStoreManagerFactory();
    factory.clock = Clock.systemUTC();
    factory.diagnostics = new PolarisDefaultDiagServiceImpl();
    factory.datasourceOperations = operations;
    return factory;
  }

  private PGSimpleDataSource dataSource() {
    PGSimpleDataSource dataSource = new PGSimpleDataSource();
    dataSource.setURL(POSTGRES.getJdbcUrl());
    dataSource.setUser(POSTGRES.getUsername());
    dataSource.setPassword(POSTGRES.getPassword());
    dataSource.setCurrentSchema(schema);
    return dataSource;
  }

  private static Map<String, PrincipalSecretsResult> bootstrap(
      JdbcMetaStoreManagerFactory factory, String realm) {
    return factory.bootstrapRealms(List.of(realm), RootCredentialsSet.EMPTY);
  }

  private static PolarisCallContext callContext(JdbcMetaStoreManagerFactory factory) {
    RealmContext realmContext = () -> SERVED_REALM;
    return new PolarisCallContext(realmContext, factory.getOrCreateSession(realmContext));
  }

  private static PrincipalRoleEntity createPrincipalRole(
      JdbcMetaStoreManagerFactory factory, String name) {
    PolarisCallContext callContext = callContext(factory);
    PolarisMetaStoreManager manager = factory.getOrCreateMetaStoreManager(() -> SERVED_REALM);
    PrincipalRoleEntity role =
        new PrincipalRoleEntity.Builder()
            .setId(manager.generateNewEntityId(callContext).getId())
            .setName(name)
            .setCreateTimestamp(System.currentTimeMillis())
            .build();
    assertThat(manager.createEntityIfNotExists(callContext, null, role).isSuccess()).isTrue();
    return role;
  }

  private static void grantRoleToRoot(JdbcMetaStoreManagerFactory factory) {
    PolarisCallContext callContext = callContext(factory);
    PolarisMetaStoreManager manager = factory.getOrCreateMetaStoreManager(() -> SERVED_REALM);
    PrincipalEntity root = manager.findRootPrincipal(callContext).orElseThrow();
    PrincipalRoleEntity role = createPrincipalRole(factory, "granted-role");
    assertThat(
            manager
                .grantPrivilegeOnSecurableToRole(
                    callContext, root, null, role, PolarisPrivilege.PRINCIPAL_ROLE_USAGE)
                .isSuccess())
        .isTrue();
  }

  /** Waits until the task has ended, or until a session in the database waits for a lock. */
  private void awaitDoneOrBlocked(Future<?> task) throws Exception {
    while (!task.isDone() && !isAnySessionBlocked()) {
      Thread.sleep(20);
    }
  }

  private boolean isAnySessionBlocked() throws SQLException {
    try (Connection connection = dataSource().getConnection();
        Statement statement = connection.createStatement();
        ResultSet resultSet =
            statement.executeQuery("SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted)")) {
      resultSet.next();
      return resultSet.getBoolean(1);
    }
  }

  /** Runs the statements with the schema of the test as the current schema. */
  private void execute(String... statements) throws SQLException {
    try (Connection connection = dataSource().getConnection();
        Statement statement = connection.createStatement()) {
      for (String sql : statements) {
        statement.execute(sql);
      }
    }
  }

  private static void await(CountDownLatch latch) {
    try {
      assertThat(latch.await(60, SECONDS)).isTrue();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new RuntimeException(e);
    }
  }
}
