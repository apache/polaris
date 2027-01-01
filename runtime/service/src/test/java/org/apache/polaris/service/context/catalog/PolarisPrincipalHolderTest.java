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
package org.apache.polaris.service.context.catalog;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.quarkus.security.identity.CurrentIdentityAssociation;
import io.quarkus.security.identity.SecurityIdentity;
import io.quarkus.security.runtime.QuarkusPrincipal;
import io.smallrye.mutiny.Uni;
import java.security.Principal;
import java.util.Set;
import org.apache.polaris.core.auth.PolarisPrincipal;
import org.apache.polaris.core.collection.AttributeMap;
import org.junit.jupiter.api.Test;

class PolarisPrincipalHolderTest {

  @Test
  void returnsThePolarisPrincipalOfTheCurrentIdentity() {
    PolarisPrincipal principal = PolarisPrincipal.of("p", AttributeMap.EMPTY, Set.of());

    assertThat(new PolarisPrincipalHolder().get(identityOf(principal))).isSameAs(principal);
  }

  @Test
  void rejectsAnotherPrincipalType() {
    CurrentIdentityAssociation identity = identityOf(new QuarkusPrincipal("p"));

    assertThatThrownBy(() -> new PolarisPrincipalHolder().get(identity))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("Expected a PolarisPrincipal, but got " + QuarkusPrincipal.class.getName());
  }

  private static CurrentIdentityAssociation identityOf(Principal principal) {
    SecurityIdentity identity = mock(SecurityIdentity.class);
    when(identity.getPrincipal()).thenReturn(principal);
    CurrentIdentityAssociation association = mock(CurrentIdentityAssociation.class);
    when(association.getDeferredIdentity()).thenReturn(Uni.createFrom().item(identity));
    return association;
  }
}
