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

package org.apache.polaris.service.identity.provider;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import jakarta.enterprise.context.ApplicationScoped;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;

/**
 * Holds the one {@link DefaultCredentialsProvider} that service identities without static
 * credentials share.
 *
 * <p>{@link DefaultServiceIdentityProvider} is request scoped, so without this holder every request
 * would build a new default credentials provider, and each new one fetches the base credentials
 * again (e.g. a new STS web identity call on EKS). The default chain only depends on the server's
 * environment, so one provider serves all realms, and it refreshes the underlying session
 * credentials itself.
 */
@ApplicationScoped
public class DefaultAwsCredentialsProviderHolder {

  // Built in @PostConstruct rather than a field initializer, so the client proxy ArC generates for
  // this normal-scoped bean does not build (and never close) a second provider.
  private DefaultCredentialsProvider defaultCredentialsProvider;

  @PostConstruct
  void init() {
    defaultCredentialsProvider = DefaultCredentialsProvider.builder().build();
  }

  public AwsCredentialsProvider defaultCredentialsProvider() {
    return defaultCredentialsProvider;
  }

  @PreDestroy
  void shutdown() {
    defaultCredentialsProvider.close();
  }
}
