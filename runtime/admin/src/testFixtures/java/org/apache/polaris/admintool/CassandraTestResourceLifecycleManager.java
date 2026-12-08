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

import io.quarkus.test.common.DevServicesContext;
import io.quarkus.test.common.QuarkusTestResourceLifecycleManager;
import java.util.Map;
import org.apache.polaris.persistence.nosql.cassandra.CassandraBackendTestFactory;

public class CassandraTestResourceLifecycleManager
    implements QuarkusTestResourceLifecycleManager, DevServicesContext.ContextAware {

  private CassandraBackendTestFactory cassandraBackendTestFactory;
  private DevServicesContext context;

  @Override
  public void setIntegrationTestContext(DevServicesContext context) {
    this.context = context;
  }

  @Override
  public Map<String, String> start() {
    cassandraBackendTestFactory = new CassandraBackendTestFactory();
    cassandraBackendTestFactory.start(context.containerNetworkId());
    cassandraBackendTestFactory.createKeyspace();
    return Map.of(
        "polaris.persistence.nosql.cassandra.driver.basic.contact-points",
        cassandraBackendTestFactory.contactPoint(),
        "polaris.persistence.nosql.cassandra.driver.basic.load-balancing-policy.local-datacenter",
        cassandraBackendTestFactory.localDatacenter(),
        "polaris.persistence.nosql.cassandra.ddl-timeout",
        "PT15S",
        "polaris.persistence.nosql.cassandra.dml-timeout",
        "PT15S");
  }

  @Override
  public void stop() {
    if (cassandraBackendTestFactory != null) {
      try {
        cassandraBackendTestFactory.stop();
      } finally {
        cassandraBackendTestFactory = null;
      }
    }
  }
}
