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

import static org.apache.polaris.containerspec.ContainerSpecHelper.containerSpecHelper;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import javax.sql.DataSource;
import org.apache.polaris.core.persistence.BasePolarisMetaStoreManagerTest;
import org.apache.polaris.test.commons.CockroachRelationalJdbcLifeCycleManagement;
import org.junit.jupiter.api.BeforeAll;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.cockroachdb.CockroachContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/** Runs {@link BasePolarisMetaStoreManagerTest} integration tests against CockroachDB. */
@Testcontainers
public class AtomicMetastoreManagerWithJdbcBasePersistenceImplCockroachSchemaIT
    extends AtomicMetastoreManagerWithJdbcBasePersistenceImplTest {

  private static final String SCHEMA_NAME = "polaris_schema";

  @Container
  private static final CockroachContainer COCKROACH =
      new CockroachContainer(
          containerSpecHelper("cockroachdb", CockroachRelationalJdbcLifeCycleManagement.class)
              .dockerImageName(null)
              .asCompatibleSubstituteFor("cockroachdb/cockroach"));

  /** The DBA step in a real deployment: the schema must exist before Polaris connects. */
  @BeforeAll
  static void createPolarisSchema() {
    try (Connection connection = COCKROACH.createConnection("");
        Statement statement = connection.createStatement()) {
      statement.execute("CREATE SCHEMA IF NOT EXISTS " + SCHEMA_NAME);
    } catch (SQLException e) {
      throw new RuntimeException("Failed to create schema " + SCHEMA_NAME, e);
    }
  }

  @Override
  protected DatabaseType databaseType() {
    return DatabaseType.COCKROACHDB;
  }

  @Override
  protected DataSource createDataSource() {
    PGSimpleDataSource cockroachDataSource = new PGSimpleDataSource();
    cockroachDataSource.setURL(COCKROACH.getJdbcUrl());
    cockroachDataSource.setUser(COCKROACH.getUsername());
    cockroachDataSource.setPassword(COCKROACH.getPassword());
    // The schema is provided by the datasource, not by the persistence code (the currentSchema
    // driver setting in a real deployment).
    cockroachDataSource.setCurrentSchema(SCHEMA_NAME);
    return cockroachDataSource;
  }
}
