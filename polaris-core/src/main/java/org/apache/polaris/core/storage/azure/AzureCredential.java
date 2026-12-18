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

package org.apache.polaris.core.storage.azure;

import com.azure.core.credential.TokenCredential;
import com.azure.storage.common.StorageSharedKeyCredential;
import com.google.common.base.Function;
import com.google.common.base.Preconditions;
import java.util.Optional;
import org.jspecify.annotations.NonNull;

/** A holder for configurable base Azure credentials. */
public record AzureCredential(
    Optional<TokenCredential> token, Optional<StorageSharedKeyCredential> key) {
  public AzureCredential {
    Preconditions.checkState(
        token.isPresent() || key.isPresent(), "At least one credential should be present");
    Preconditions.checkState(
        token.isEmpty() || key.isEmpty(), "At most one credential should be present");
  }

  public AzureCredential(TokenCredential token) {
    this(Optional.of(token), Optional.empty());
  }

  public AzureCredential(StorageSharedKeyCredential key) {
    this(Optional.empty(), Optional.of(key));
  }

  public <T> T apply(
      Function<@NonNull StorageSharedKeyCredential, T> withKey,
      Function<@NonNull TokenCredential, T> withToken) {
    if (token.isPresent()) {
      return withToken.apply(token.get());
    } else if (key.isPresent()) {
      return withKey.apply(key.get());
    } else {
      throw new IllegalStateException("No credentials");
    }
  }
}
