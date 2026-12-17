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

package org.apache.polaris.service.catalog.iceberg;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.container.ContainerResponseContext;
import jakarta.ws.rs.core.HttpHeaders;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.jboss.resteasy.reactive.server.ServerResponseFilter;

@ApplicationScoped
public class StagedCredentialResponseFilter {
  @ServerResponseFilter
  public void preventCaching(ContainerRequestContext request, ContainerResponseContext response) {
    if (request.getHeaders().containsKey(StagedCredentialTokens.HEADER_NAME)
        || (response.getEntity() instanceof LoadTableResponse loadTableResponse
            && loadTableResponse.config().containsKey(StagedCredentialTokens.HEADER_CONFIG))) {
      response.getHeaders().putSingle(HttpHeaders.CACHE_CONTROL, "no-store");
    }
  }
}
