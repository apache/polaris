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
package org.apache.polaris.core.storage.aws;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;

class AwsSessionTagsBuilderTest {

  static Stream<Arguments> tagValues() {
    return Stream.of(
        Arguments.of("admin,reader", "admin_reader"),
        Arguments.of("role$name", "role_name"),
        Arguments.of("role#name", "role_name"),
        Arguments.of("role%name", "role_name"),
        Arguments.of("admin:reader", "admin:reader"),
        Arguments.of("db.schema", "db.schema"),
        Arguments.of("café", "café"));
  }

  @ParameterizedTest
  @MethodSource("tagValues")
  void sanitizeTagValueReplacesCharactersRejectedBySts(String input, String expected) {
    assertThat(AwsSessionTagsBuilder.sanitizeTagValue(input)).isEqualTo(expected);
    assertThat(AwsSessionTagsBuilder.sanitizeTagValue(input))
        .matches("[\\p{L}\\p{Z}\\p{N}_.:/=+\\-@]*");
  }

  @ParameterizedTest
  @NullAndEmptySource
  void sanitizeTagValueReturnsUnknownForNullOrEmpty(String input) {
    assertThat(AwsSessionTagsBuilder.sanitizeTagValue(input))
        .isEqualTo(AwsSessionTagsBuilder.TAG_VALUE_UNKNOWN);
  }

  @Test
  void sanitizeTagValueTruncatesToStsLimit() {
    String tooLong = "a".repeat(AwsSessionTagsBuilder.MAX_TAG_VALUE_LENGTH + 10);
    String sanitized = AwsSessionTagsBuilder.sanitizeTagValue(tooLong);
    assertThat(sanitized).hasSize(AwsSessionTagsBuilder.MAX_TAG_VALUE_LENGTH);
  }

  @Test
  void sanitizeTagValueTruncatesOnCodePointBoundary() {
    String supplementary = "\uD840\uDC00";
    String input = "a" + supplementary.repeat(130);
    String sanitized = AwsSessionTagsBuilder.sanitizeTagValue(input);
    assertThat(sanitized.length()).isLessThanOrEqualTo(AwsSessionTagsBuilder.MAX_TAG_VALUE_LENGTH);
    assertThat(Character.isHighSurrogate(sanitized.charAt(sanitized.length() - 1))).isFalse();
    assertThat(sanitized).matches("[\\p{L}\\p{Z}\\p{N}_.:/=+\\-@]*");
  }
}
