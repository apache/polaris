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
package org.apache.polaris.service.admin;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import org.apache.polaris.core.admin.model.AzureStorageConfigInfo;
import org.apache.polaris.core.admin.model.Catalog;
import org.apache.polaris.core.config.FeatureConfiguration;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.storage.azure.AzureLocation;

/**
 * Rejects Azure catalogs that set {@code hierarchical} to true but allow locations on the Blob
 * endpoint, where Polaris cannot narrow a SAS token to a path.
 */
@ApplicationScoped
public class AzureCatalogValidator implements CatalogConfigValidator {
  private final RealmConfig realmConfig;

  @Inject
  public AzureCatalogValidator(RealmConfig realmConfig) {
    this.realmConfig = realmConfig;
  }

  @Override
  public void validate(Catalog catalog) {
    if (catalog == null
        || !(catalog.getStorageConfigInfo() instanceof AzureStorageConfigInfo azureConfig)
        || !Boolean.TRUE.equals(azureConfig.getHierarchical())) {
      return;
    }

    Optional<String> blobLocation = firstBlobLocation(effectiveLocations(catalog, azureConfig));
    if (blobLocation.isEmpty()
        || !realmConfig.getConfig(FeatureConfiguration.ENFORCE_AZURE_HIERARCHICAL_DFS_ENDPOINT)) {
      return;
    }

    throw new IllegalArgumentException(
        String.format(
            "Azure storage config sets hierarchical=true, but allowed location '%s' uses the Blob "
                + "endpoint (blob.core.windows.net), where a SAS token cannot be narrowed to a "
                + "path. Use abfss:// locations on the ADLS endpoint (dfs.core.windows.net), or "
                + "set hierarchical=false. To accept this configuration, set the feature flag %s "
                + "to false.",
            blobLocation.get(),
            FeatureConfiguration.ENFORCE_AZURE_HIERARCHICAL_DFS_ENDPOINT.key()));
  }

  // When no allowed locations are given, the catalog entity uses the default base location as the
  // only allowed location, so that is what must be checked.
  private static List<String> effectiveLocations(
      Catalog catalog, AzureStorageConfigInfo azureConfig) {
    List<String> allowedLocations = azureConfig.getAllowedLocations();
    if (allowedLocations != null && !allowedLocations.isEmpty()) {
      return allowedLocations;
    }
    if (catalog.getProperties() == null) {
      return List.of();
    }
    return Collections.singletonList(catalog.getProperties().getDefaultBaseLocation());
  }

  private static Optional<String> firstBlobLocation(List<String> locations) {
    return locations.stream().filter(AzureCatalogValidator::isBlobLocation).findFirst();
  }

  private static boolean isBlobLocation(String location) {
    if (location == null) {
      return false;
    }
    try {
      return new AzureLocation(location).isBlob();
    } catch (IllegalArgumentException e) {
      return false;
    }
  }
}
