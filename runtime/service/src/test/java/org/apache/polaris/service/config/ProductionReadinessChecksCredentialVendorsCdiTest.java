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

import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import org.apache.polaris.core.credentials.connection.ConnectionCredentialVendor;
import org.apache.polaris.service.Profiles;
import org.junit.jupiter.api.Test;

/**
 * Runs the connection credential vendor readiness check against the vendors the server ships, with
 * catalog federation enabled and {@code SUPPORTED_EXTERNAL_CATALOG_AUTHENTICATION_TYPES} left at
 * its default. The profile is shared with the authorization tests, which enable federation too, so
 * this test does not need a Quarkus restart of its own.
 */
@QuarkusTest
@TestProfile(Profiles.PolarisAuthzBaseProfile.class)
class ProductionReadinessChecksCredentialVendorsCdiTest {

  @Inject ProductionReadinessChecks checks;

  @Inject @Any Instance<ConnectionCredentialVendor> credentialVendors;

  @Test
  void everyDefaultAuthenticationTypeHasACredentialVendor() {
    // The test profiles ignore severe readiness issues at startup, so the check is asserted here.
    assertThat(checks.checkConnectionCredentialVendors(credentialVendors).getErrors()).isEmpty();
  }
}
