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
package org.apache.polaris.storage.files.api;

import static java.util.Objects.requireNonNull;

/**
 * Describes a file that could not be read while identifying the files referenced by a table or view
 * metadata. The files referenced by such a file are not included in the identification result.
 *
 * @param location the location of the file that could not be read
 * @param fileType the type of the file that could not be read
 * @param failure the reason why the file could not be read
 */
public record IdentificationFailure(String location, FileType fileType, Exception failure) {
  public IdentificationFailure {
    requireNonNull(location, "location");
    requireNonNull(fileType, "fileType");
    requireNonNull(failure, "failure");
  }
}
