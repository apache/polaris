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
package org.apache.polaris.core;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class PolarisDefaultDiagServiceImplTest {

  private final PolarisDiagnostics diagnostics = new PolarisDefaultDiagServiceImpl();

  @Test
  void testFailRendersExtraInfoArgs() {
    assertThatThrownBy(() -> diagnostics.fail("someMethodName", "id=%s fileName=%s", 42, "foo.txt"))
        .hasMessageContaining("someMethodName")
        .hasMessageContaining("42")
        .hasMessageContaining("foo.txt")
        .hasMessageNotContaining("[Ljava.lang.Object");
  }

  @Test
  void testFailWithCauseRendersExtraInfoArgs() {
    Throwable cause = new IllegalArgumentException("boom");
    assertThatThrownBy(
            () -> diagnostics.fail("someMethodName", cause, "id=%s fileName=%s", 42, "foo.txt"))
        .hasMessageContaining("someMethodName")
        .hasMessageContaining("42")
        .hasMessageContaining("foo.txt")
        .hasMessageNotContaining("[Ljava.lang.Object");
  }

  @Test
  void testChecksFormatExtraInfoArgsOnlyOnFailure() {
    AtomicInteger formatted = new AtomicInteger();
    Object arg =
        new Object() {
          @Override
          public String toString() {
            formatted.incrementAndGet();
            return "extraInfo";
          }
        };

    diagnostics.check(true, "passing_check", "arg={}", arg);
    assertThat(diagnostics.checkNotNull("reference", "passing_check", "arg={}", arg))
        .isEqualTo("reference");
    assertThat(formatted).hasValue(0);

    assertThatThrownBy(() -> diagnostics.check(false, "failing_check", "arg={}", arg))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("failing_check: arg={}, [extraInfo]");
    assertThatThrownBy(() -> diagnostics.checkNotNull(null, "failing_check", "arg={}", arg))
        .isInstanceOf(NullPointerException.class)
        .hasMessage("failing_check: arg={}, [extraInfo]");
  }
}
