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
package org.apache.polaris.spark;

import java.util.Map;
import org.apache.iceberg.spark.SupportsReplaceView;
import org.apache.polaris.spark.utils.PolarisCatalogSpark4Utils;
import org.apache.polaris.spark.utils.PolarisCatalogUtils;
import org.apache.spark.sql.catalyst.analysis.NoSuchNamespaceException;
import org.apache.spark.sql.catalyst.analysis.NoSuchViewException;
import org.apache.spark.sql.catalyst.analysis.TableAlreadyExistsException;
import org.apache.spark.sql.catalyst.analysis.ViewAlreadyExistsException;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.ProcedureCatalog;
import org.apache.spark.sql.connector.catalog.StagedTable;
import org.apache.spark.sql.connector.catalog.StagingTableCatalog;
import org.apache.spark.sql.connector.catalog.View;
import org.apache.spark.sql.connector.catalog.ViewCatalog;
import org.apache.spark.sql.connector.catalog.ViewInfo;
import org.apache.spark.sql.connector.catalog.procedures.UnboundProcedure;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.types.StructType;

/** Spark 4.0 SparkCatalog implementation. */
public class SparkCatalog extends BasePolarisSparkCatalog
    implements ViewCatalog, SupportsReplaceView, ProcedureCatalog {

  @Override
  protected PolarisCatalogUtils createCatalogUtils() {
    return new PolarisCatalogSpark4Utils();
  }

  @Override
  @SuppressWarnings({"deprecation", "RedundantSuppression"})
  public StagedTable stageCreate(
      Identifier ident, StructType schema, Transform[] transforms, Map<String, String> properties)
      throws TableAlreadyExistsException, NoSuchNamespaceException {
    if (!PolarisCatalogUtils.useDelta(properties.get(PolarisCatalogUtils.TABLE_PROVIDER_KEY))) {
      return super.stageCreate(ident, schema, transforms, properties);
    }

    if (PolarisCatalogUtils.isTableWithSparkManagedLocation(properties)) {
      throw new UnsupportedOperationException(
          "Create table without location key is not supported by Polaris. Please provide location or path on table creation.");
    }

    // Delta commits data before registering the table in Polaris.
    // Validate the namespace first to avoid leaving orphaned files.
    if (!namespaceExists(ident.namespace())) {
      throw new NoSuchNamespaceException(ident.namespace());
    }

    StagingTableCatalog deltaCatalog =
        (StagingTableCatalog)
            deltaHelper.createDeltaCatalog(polarisSparkCatalog.forDelegatedCreate(properties));
    return deltaCatalog.stageCreate(ident, schema, transforms, properties);
  }

  @Override
  public UnboundProcedure loadProcedure(Identifier ident) {
    return this.icebergsSparkCatalog.loadProcedure(ident);
  }

  @Override
  public View createView(ViewInfo viewInfo)
      throws ViewAlreadyExistsException, NoSuchNamespaceException {
    return this.icebergsSparkCatalog.createView(viewInfo);
  }

  @Override
  public View replaceView(ViewInfo viewInfo, boolean orCreate)
      throws NoSuchNamespaceException, NoSuchViewException {
    return this.icebergsSparkCatalog.replaceView(viewInfo, orCreate);
  }
}
