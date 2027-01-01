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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.Pair;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

public class CatalogHandlerUtilsTest {

  private static final List<String> ITEMS =
      List.of("n0", "n1", "n2", "n3", "n4", "n5", "n6", "n7", "n8", "n9");

  private final CatalogHandlerUtils utils = new CatalogHandlerUtils(5, true);

  @ParameterizedTest
  @MethodSource("validPaginationCases")
  void testPaginateValid(
      String pageToken, Integer pageSize, List<String> expectedItems, String expectedNextToken) {
    Pair<List<String>, String> page = utils.paginate(ITEMS, pageToken, pageSize);
    assertThat(page.first()).isEqualTo(expectedItems);
    assertThat(page.second()).isEqualTo(expectedNextToken);
  }

  static Stream<Arguments> validPaginationCases() {
    return Stream.of(
        Arguments.of(null, null, ITEMS, null),
        Arguments.of(null, 3, ITEMS, null),
        Arguments.of(null, -1, ITEMS, null),
        Arguments.of(CatalogHandlerUtils.INITIAL_PAGE_TOKEN, null, ITEMS, null),
        Arguments.of(CatalogHandlerUtils.INITIAL_PAGE_TOKEN, 3, List.of("n0", "n1", "n2"), "3"),
        Arguments.of("3", 3, List.of("n3", "n4", "n5"), "6"),
        Arguments.of("9", 3, List.of("n9"), null),
        Arguments.of("10", 3, List.of(), null),
        Arguments.of("99", 3, List.of(), null),
        Arguments.of(CatalogHandlerUtils.INITIAL_PAGE_TOKEN, 0, List.of(), null),
        Arguments.of("2", 0, List.of(), null),
        Arguments.of("2", Integer.MAX_VALUE, ITEMS.subList(2, ITEMS.size()), null));
  }

  @ParameterizedTest
  @MethodSource("invalidPaginationCases")
  void testPaginateInvalid(String pageToken, Integer pageSize, String expectedMessage) {
    assertThatIllegalArgumentException()
        .isThrownBy(() -> utils.paginate(ITEMS, pageToken, pageSize))
        .withMessage(expectedMessage);
  }

  static Stream<Arguments> invalidPaginationCases() {
    return Stream.of(
        Arguments.of("-5", 3, "Invalid page token"),
        Arguments.of("-1", null, "Invalid page token"),
        Arguments.of("abc", 3, "Invalid page token"),
        Arguments.of("2147483648", 3, "Invalid page token"),
        Arguments.of(CatalogHandlerUtils.INITIAL_PAGE_TOKEN, -1, "Invalid page size"),
        Arguments.of("2", -5, "Invalid page size"));
  }

  @Test
  void testCommitSkipsWhenAlreadyCommittedOnInitialAttempt() {
    Schema schema = new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
    TableMetadata base =
        TableMetadata.newTableMetadata(
            schema, PartitionSpec.unpartitioned(), "file:///tmp/tbl", Map.of("p", "v"));
    TableOperations ops = mock(TableOperations.class);
    when(ops.current()).thenReturn(base);

    UpdateTableRequest request =
        UpdateTableRequest.create(
            TableIdentifier.of("ns", "tbl"),
            List.of(new UpdateRequirement.AssertCurrentSchemaID(base.currentSchemaId() + 1)),
            List.of(new MetadataUpdate.SetProperties(Map.of("p", "v"))));

    TableMetadata result = utils.commit(ops, request, taskOps -> true);

    assertThat(result).isSameAs(base);
    verify(ops, never()).commit(any(), any());
    verify(ops, never()).refresh();
  }
}
