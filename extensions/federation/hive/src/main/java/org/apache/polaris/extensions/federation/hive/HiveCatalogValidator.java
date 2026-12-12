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
package org.apache.polaris.extensions.federation.hive;

import jakarta.enterprise.context.ApplicationScoped;
import java.util.Map;
import org.apache.polaris.core.admin.model.Catalog;
import org.apache.polaris.core.admin.model.ConnectionConfigInfo;
import org.apache.polaris.core.admin.model.ExternalCatalog;
import org.apache.polaris.core.catalog.CatalogConfigValidator;
import org.apache.polaris.core.catalog.PolarisCatalogHelpers;

/**
 * Rejects Hive federated catalogs that request an authentication type other than {@code IMPLICIT}.
 * {@link HiveFederatedCatalogFactory} refuses any other type when the catalog is first used, so
 * such a catalog could be created but never used.
 *
 * <p>Also rejects an {@value DatabaseAllowlistCatalog#ALLOWED_DATABASES} connection property that
 * names no database, since such a catalog would expose nothing.
 */
@ApplicationScoped
public class HiveCatalogValidator implements CatalogConfigValidator {

  @Override
  public void validate(Catalog catalog) {
    PolarisCatalogHelpers.checkImplicitAuthentication(
        catalog, ConnectionConfigInfo.ConnectionTypeEnum.HIVE);

    if (!(catalog instanceof ExternalCatalog externalCatalog)) {
      return;
    }
    ConnectionConfigInfo connection = externalCatalog.getConnectionConfigInfo();
    if (connection == null
        || connection.getConnectionType() != ConnectionConfigInfo.ConnectionTypeEnum.HIVE) {
      return;
    }
    Map<String, String> properties = connection.getProperties();
    String allowedDatabases =
        properties == null ? null : properties.get(DatabaseAllowlistCatalog.ALLOWED_DATABASES);
    if (allowedDatabases != null
        && DatabaseAllowlistCatalog.parseAllowedDatabases(allowedDatabases).isEmpty()) {
      throw new IllegalArgumentException(
          "Connection property '"
              + DatabaseAllowlistCatalog.ALLOWED_DATABASES
              + "' must name at least one database");
    }
  }
}
