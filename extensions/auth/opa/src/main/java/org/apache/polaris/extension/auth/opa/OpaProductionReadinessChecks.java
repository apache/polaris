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
package org.apache.polaris.extension.auth.opa;

import io.smallrye.common.annotation.Identifier;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;
import org.apache.polaris.core.config.ProductionReadinessCheck;
import org.apache.polaris.core.config.ProductionReadinessCheck.Error;

@ApplicationScoped
public class OpaProductionReadinessChecks {

  /**
   * Checks the OPA tenants used by realms. Relies on the authorizers of all realms being created at
   * startup, before the production readiness checks are evaluated, which initializes the OPA
   * tenants that they use.
   */
  @Produces
  public ProductionReadinessCheck checkOpaAuthorization(
      OpaAuthorizationConfig opaConfig, @Identifier("opa") OpaPolarisAuthorizerFactory factory) {
    List<Error> errors = new ArrayList<>();
    for (String tenantKey : new TreeSet<>(factory.initializedTenantKeys())) {
      if (!opaConfig.tenants().get(tenantKey).http().verifySsl()) {
        errors.add(
            Error.ofSevere(
                "SSL certificate verification is disabled for OPA communication. This exposes the service to man-in-the-middle attacks and other severe security risks.",
                OpaAuthorizationConfig.propertyPrefix(tenantKey) + ".http.verify-ssl"));
      }
    }
    return ProductionReadinessCheck.of(errors);
  }
}
