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
package org.apache.polaris.core.entity.table;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.google.common.base.Preconditions;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.polaris.core.entity.NamespaceEntity;
import org.apache.polaris.core.entity.PolarisBaseEntity;
import org.apache.polaris.core.entity.PolarisEntity;
import org.apache.polaris.core.entity.PolarisEntitySubType;
import org.apache.polaris.core.entity.PolarisEntityType;
import org.apache.polaris.core.entity.PolarisEntityUtils;
import org.jspecify.annotations.Nullable;

/**
 * A {@link TableLikeEntity} implementation for directories. Directories represent folders on an
 * object store containing unstructured data (images, videos, documents, etc.).
 */
public class DirectoryEntity extends TableLikeEntity {

  public static final String BASE_LOCATION_KEY = "base_location";

  /** The scanner configuration of the directory, as JSON. */
  public static final String SCANNER_CONFIG_KEY = "scanner-config";

  public DirectoryEntity(PolarisBaseEntity sourceEntity) {
    super(sourceEntity);
    Preconditions.checkState(
        getSubType() == PolarisEntitySubType.DIRECTORY,
        "Invalid entity sub type: %s",
        getSubType());
  }

  public static @Nullable DirectoryEntity of(@Nullable PolarisBaseEntity sourceEntity) {
    if (sourceEntity != null) {
      return new DirectoryEntity(sourceEntity);
    }
    return null;
  }

  @JsonIgnore
  public @Nullable String getScannerConfig() {
    return getInternalPropertiesAsMap().get(DirectoryEntity.SCANNER_CONFIG_KEY);
  }

  @Override
  @JsonIgnore
  public String getBaseLocation() {
    return getInternalPropertiesAsMap().get(DirectoryEntity.BASE_LOCATION_KEY);
  }

  public static class Builder
      extends PolarisEntity.BaseBuilder<DirectoryEntity, DirectoryEntity.Builder> {
    public Builder(DirectoryEntity original) {
      super(original);
    }

    public Builder(TableIdentifier tableIdentifier, String baseLocation) {
      super();
      setType(PolarisEntityType.TABLE_LIKE);
      setSubType(PolarisEntitySubType.DIRECTORY);
      setTableIdentifier(tableIdentifier);
      setBaseLocation(baseLocation);
    }

    public DirectoryEntity.Builder setBaseLocation(String baseLocation) {
      internalProperties.put(DirectoryEntity.BASE_LOCATION_KEY, baseLocation);
      return this;
    }

    /** Sets the scanner configuration, as JSON, or removes it if {@code null}. */
    public DirectoryEntity.Builder setScannerConfig(@Nullable String scannerConfig) {
      if (scannerConfig != null) {
        internalProperties.put(DirectoryEntity.SCANNER_CONFIG_KEY, scannerConfig);
      } else {
        internalProperties.remove(DirectoryEntity.SCANNER_CONFIG_KEY);
      }
      return this;
    }

    public DirectoryEntity.Builder setTableIdentifier(TableIdentifier identifier) {
      Namespace namespace = identifier.namespace();
      setParentNamespace(namespace);
      setName(identifier.name());
      return this;
    }

    public DirectoryEntity.Builder setParentNamespace(Namespace namespace) {
      if (namespace != null && !namespace.isEmpty()) {
        internalProperties.put(
            NamespaceEntity.PARENT_NAMESPACE_KEY, PolarisEntityUtils.encodeNamespace(namespace));
      }
      return this;
    }

    @Override
    public DirectoryEntity build() {
      return new DirectoryEntity(buildBase());
    }
  }
}
