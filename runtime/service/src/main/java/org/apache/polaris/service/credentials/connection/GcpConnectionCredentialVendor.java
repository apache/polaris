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
package org.apache.polaris.service.credentials.connection;

import com.google.common.base.Preconditions;
import jakarta.annotation.Priority;
import jakarta.enterprise.context.RequestScoped;
import java.util.Map;
import org.apache.polaris.core.connection.AuthenticationType;
import org.apache.polaris.core.connection.ConnectionConfigInfoDpo;
import org.apache.polaris.core.connection.GcpAuthenticationParametersDpo;
import org.apache.polaris.core.credentials.connection.CatalogAccessProperty;
import org.apache.polaris.core.credentials.connection.ConnectionCredentialVendor;
import org.apache.polaris.core.credentials.connection.ConnectionCredentials;
import org.apache.polaris.service.credentials.CredentialVendorPriorities;
import org.jspecify.annotations.NonNull;

/**
 * Connection credential vendor for GCP authentication.
 *
 * <p>The vendor provides no credentials. {@link GcpAuthenticationParametersDpo} selects the Google
 * authentication of the Iceberg REST client, which obtains its credentials from the environment
 * that Polaris runs in (Google Application Default Credentials).
 *
 * <p>This is the default implementation with {@code @Priority(CredentialVendorPriorities.DEFAULT)}.
 * Custom implementations can override this by providing a higher priority value.
 */
@RequestScoped
@AuthType(AuthenticationType.GCP)
@Priority(CredentialVendorPriorities.DEFAULT)
public class GcpConnectionCredentialVendor implements ConnectionCredentialVendor {

  @Override
  public @NonNull ConnectionCredentials getConnectionCredentials(
      @NonNull ConnectionConfigInfoDpo connectionConfig) {
    // Validate authentication parameters type
    Preconditions.checkArgument(
        connectionConfig.getAuthenticationParameters() instanceof GcpAuthenticationParametersDpo,
        "Expected GcpAuthenticationParametersDpo, got: %s",
        connectionConfig.getAuthenticationParameters().getClass().getName());

    // The Iceberg REST client obtains Google credentials itself, so there is nothing to vend and
    // nothing that expires.
    return ConnectionCredentials.of(
        Map.of(CatalogAccessProperty.EXPIRES_AT_MS, String.valueOf(Long.MAX_VALUE)));
  }
}
