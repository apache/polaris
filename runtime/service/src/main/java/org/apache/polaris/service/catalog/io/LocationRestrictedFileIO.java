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
package org.apache.polaris.service.catalog.io;

import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.polaris.core.storage.StorageLocation;

/**
 * A read-only {@link FileIO} that rejects files outside of the given locations.
 *
 * <p>Use it to read files whose paths come from untrusted table metadata, such as manifests. The
 * credentials of the wrapped FileIO are not enough to contain those paths: they are not scoped to
 * the table for every storage type and configuration.
 */
public class LocationRestrictedFileIO implements FileIO {
  private final FileIO io;
  private final Set<String> allowedLocations;

  public LocationRestrictedFileIO(FileIO io, Set<String> allowedLocations) {
    this.io = io;
    this.allowedLocations = Set.copyOf(allowedLocations);
  }

  private void checkAllowed(String path) {
    StorageLocation location = StorageLocation.of(path);
    // StorageLocation compares strings, so a parent directory segment could leave the location.
    if (Arrays.asList(path.split("/")).contains("..")
        || allowedLocations.stream()
            .noneMatch(allowed ->
                authority(path).equals(authority(allowed))
                    && location.isChildOf(StorageLocation.of(allowed)))) {
      throw new ForbiddenException("File '%s' is outside of the table's locations", path);
    }
  }

  /** The bucket or host of a location, empty for local files. */
  private static String authority(String location) {
    int schemeEnd = location.indexOf("://");
    return schemeEnd < 0 ? "" : location.substring(schemeEnd + 3).split("/", 2)[0];
  }

  @Override
  public InputFile newInputFile(String path) {
    checkAllowed(path);
    return io.newInputFile(path);
  }

  @Override
  public InputFile newInputFile(String path, long length) {
    checkAllowed(path);
    return io.newInputFile(path, length);
  }

  @Override
  public OutputFile newOutputFile(String path) {
    throw new UnsupportedOperationException("Read-only FileIO");
  }

  @Override
  public void deleteFile(String path) {
    throw new UnsupportedOperationException("Read-only FileIO");
  }

  @Override
  public Map<String, String> properties() {
    return io.properties();
  }

  @Override
  public void close() {
    io.close();
  }
}
