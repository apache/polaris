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
package org.apache.polaris.extension.scanplanning.local;

import io.quarkus.arc.DefaultBean;
import jakarta.enterprise.context.ApplicationScoped;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.iceberg.DataTableScan;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.TableScanContext;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Binder;
import org.apache.iceberg.rest.requests.PlanTableScanRequest;
import org.apache.iceberg.types.Types;
import org.apache.polaris.extension.scanplanning.spi.ScanPlanner;

/**
 * Plans scans in the Polaris server, by reading the table's manifests with Iceberg's scan code.
 *
 * <p>{@link PlanTableScanRequest#select()} is ignored: it does not change which files are read.
 */
@ApplicationScoped
@DefaultBean
public class LocalScanPlanner implements ScanPlanner {

  @Override
  public ScanPlan planTableScan(Table table, PlanTableScanRequest request) {
    TableScan scan =
        new RequestedSchemaScan(
            table, table.schema(), TableScanContext.empty(), request.useSnapshotSchema());
    scan = scan.caseSensitive(request.caseSensitive());
    if (request.snapshotId() != null) {
      scan = scan.useSnapshot(request.snapshotId());
    }
    if (request.filter() != null) {
      validateFilter(scan.schema(), request);
      scan = scan.filter(request.filter());
    }
    if (request.statsFields() != null && !request.statsFields().isEmpty()) {
      scan = scan.includeColumnStats(resolveStatsFields(scan.schema(), request));
    }
    return new ScanPlan(scan.planFiles(), ((RequestedSchemaScan) scan).specs());
  }

  /**
   * Iceberg validates the filter only when it reads manifests, and some invalid filters fail with
   * exceptions that don't point to an invalid request, like DateTimeException for an invalid date.
   * Binding uses only the schema and the filter, so any failure here comes from the request.
   */
  private static void validateFilter(Schema schema, PlanTableScanRequest request) {
    try {
      Binder.bind(schema.asStruct(), request.filter(), request.caseSensitive());
    } catch (ValidationException e) {
      throw e;
    } catch (RuntimeException e) {
      throw new IllegalArgumentException("Invalid filter: " + e.getMessage(), e);
    }
  }

  /** Iceberg looks the names up as they are, and fails with a NullPointerException on a miss. */
  private static List<String> resolveStatsFields(Schema schema, PlanTableScanRequest request) {
    return request.statsFields().stream()
        .map(name -> {
          Types.NestedField field =
              request.caseSensitive()
                  ? schema.findField(name)
                  : schema.caseInsensitiveFindField(name);
          ValidationException.check(field != null, "Cannot find stats field '%s'", name);
          return schema.findColumnName(field.fieldId());
        })
        .toList();
  }

  /**
   * A table scan that binds the filter to the schema the client asked for. Iceberg's own scan
   * always uses the snapshot's schema with {@link #useSnapshot(long)}, which can skip files that
   * match when a branch is read with the table's schema.
   */
  private static class RequestedSchemaScan extends DataTableScan {
    private final boolean useSnapshotSchema;

    RequestedSchemaScan(
        Table table, Schema schema, TableScanContext context, boolean useSnapshotSchema) {
      super(table, schema, context);
      this.useSnapshotSchema = useSnapshotSchema;
    }

    @Override
    protected boolean useSnapshotSchema() {
      return useSnapshotSchema;
    }

    @Override
    protected TableScan newRefinedScan(Table table, Schema schema, TableScanContext context) {
      return new RequestedSchemaScan(table, schema, context, useSnapshotSchema);
    }

    /**
     * Filters are bound to the schema of the specs. Iceberg uses the table's schema for the current
     * snapshot, even if the snapshot is older than the schema.
     */
    @Override
    protected Map<Integer, PartitionSpec> specs() {
      if (!useSnapshotSchema || snapshotId() == null) {
        return super.specs();
      }
      return table().specs().values().stream()
          .collect(
              Collectors.toMap(
                  PartitionSpec::specId, spec -> spec.toUnbound().bind(tableSchema(), true)));
    }
  }
}
