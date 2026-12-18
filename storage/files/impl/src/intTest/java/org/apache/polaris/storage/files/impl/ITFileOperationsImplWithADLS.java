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

package org.apache.polaris.storage.files.impl;

import java.util.Map;
import org.apache.iceberg.azure.adlsv2.ADLSFileIOBridge;
import org.apache.iceberg.io.FileIO;
import org.apache.polaris.test.floci.az.FlociAzure;
import org.apache.polaris.test.floci.az.FlociAzureAccess;
import org.apache.polaris.test.floci.az.FlociAzureExtension;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(FlociAzureExtension.class)
public class ITFileOperationsImplWithADLS extends BaseITFileOperationsImpl {

  @FlociAzure static FlociAzureAccess flociAzureAccess;

  @Override
  protected Map<String, String> icebergProperties() {
    return flociAzureAccess.icebergProperties();
  }

  @Override
  protected String prefix() {
    return flociAzureAccess.location("");
  }

  @Override
  protected FileIO createFileIO() {
    var serviceClient = flociAzureAccess.dfsServiceClient();
    return ADLSFileIOBridge.withFileSystemClients(serviceClient::getFileSystemClient);
  }

  @Override
  public FileIO initializedFileIO() {
    // The file-system clients are fully configured, no properties needed.
    return createFileIO();
  }

  @Override
  @Disabled(
      "The emulator does not return the 'creationTime' attribute when listing paths, "
          + "ADLSFileIO.listPrefix() fails with a NullPointerException, "
          + "see https://github.com/floci-io/floci-az/pull/855 and "
          + "https://github.com/floci-io/floci-az/pull/873")
  public void icebergIntegration() throws Exception {
    super.icebergIntegration();
  }
}
