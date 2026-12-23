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
package org.apache.polaris.extension.scanplanning.spi;

import com.google.common.annotations.Beta;
import java.util.Map;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Table;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.rest.requests.PlanTableScanRequest;

/**
 * SPI for planning Iceberg table scans on the server.
 *
 * <p>Polaris authorizes the request, prepares the table and builds the REST response. The planner
 * only decides which files the scan has to read. Implementations must support concurrent calls.
 */
@Beta
public interface ScanPlanner {

  /**
   * The files to read for a scan.
   *
   * @param fileScanTasks the planned tasks. The caller iterates them once and closes them. Planners
   *     should produce them lazily, so that a caller that stops early saves work.
   * @param specsById the partition specs of all planned data and delete files, by spec ID, as bound
   *     by the scan. They can differ from {@link Table#specs()} when the scan uses an older schema.
   */
  record ScanPlan(
      CloseableIterable<FileScanTask> fileScanTasks, Map<Integer, PartitionSpec> specsById) {}

  /**
   * Plans a scan of a single snapshot. Incremental scans are rejected before the planner is called.
   *
   * <p>A request that does not fit the table, for example because it names an unknown snapshot or
   * field, must fail with an {@link IllegalArgumentException} or a {@link ValidationException}. The
   * exception may also be thrown later, while the tasks are iterated.
   *
   * @param table the table to scan. Planners that read table files must use its {@code FileIO},
   *     which Polaris prepares for this request.
   */
  ScanPlan planTableScan(Table table, PlanTableScanRequest request);
}
