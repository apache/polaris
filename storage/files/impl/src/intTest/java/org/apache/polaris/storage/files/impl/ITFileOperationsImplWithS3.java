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
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.polaris.test.floci.aws.FlociAws;
import org.apache.polaris.test.floci.aws.FlociAwsAccess;
import org.apache.polaris.test.floci.aws.FlociAwsExtension;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(FlociAwsExtension.class)
public class ITFileOperationsImplWithS3 extends BaseITFileOperationsImpl {

  @FlociAws(region = "eu-central-1")
  private static FlociAwsAccess flociAwsAccess;

  @Override
  protected Map<String, String> icebergProperties() {
    return flociAwsAccess.icebergProperties();
  }

  @Override
  protected FileIO createFileIO() {
    return new S3FileIO();
  }

  @Override
  protected String prefix() {
    return flociAwsAccess.s3BucketUri("").toString();
  }
}
