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

package org.apache.polaris.test.floci.az;

import com.azure.core.http.policy.HttpPipelinePolicy;
import com.azure.storage.common.StorageSharedKeyCredential;
import com.azure.storage.file.datalake.DataLakeServiceClient;
import java.util.Map;

public interface FlociAzureAccess {
  String endpoint();

  String endpointHostPort();

  String storageContainer();

  String account();

  String accountFq();

  String secret();

  String secretBase64();

  StorageSharedKeyCredential credential();

  DataLakeServiceClient serviceClient();

  /**
   * Host-style endpoint ({@code http://<account>.dfs.core.windows.net:<port>}), to be used together
   * with {@link #emulatorRoutingPolicy()}.
   */
  String dfsEndpoint();

  /**
   * Azure SDK pipeline policy that sends requests for {@code *.core.windows.net} hosts to the
   * emulator, retaining the original host name in the {@code Host} header.
   *
   * <p>The emulator serves ADLS Gen2 (DFS) operations, like listing paths, only for {@code
   * *.dfs.core.windows.net} host names, Blob operations for {@code *.blob.core.windows.net} or
   * path-style requests. Clients configured with {@link #dfsEndpoint()} and this policy use the DFS
   * host for DFS operations and the Blob host for Blob operations.
   */
  HttpPipelinePolicy emulatorRoutingPolicy();

  /**
   * Service client supporting both ADLS Gen2 (DFS) and Blob operations, using {@link
   * #dfsEndpoint()} and {@link #emulatorRoutingPolicy()}.
   */
  DataLakeServiceClient dfsServiceClient();

  void createStorageContainer();

  void deleteStorageContainer();

  String location(String path);

  Map<String, String> icebergProperties();

  Map<String, String> hadoopConfig();
}
