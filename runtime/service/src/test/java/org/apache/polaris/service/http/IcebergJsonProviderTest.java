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
package org.apache.polaris.service.http;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.core.JsonParseException;
import com.fasterxml.jackson.core.JsonProcessingException;
import jakarta.ws.rs.core.MediaType;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.lang.annotation.Annotation;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.rest.RESTMessage;
import org.apache.iceberg.rest.requests.CreateNamespaceRequest;
import org.apache.iceberg.rest.responses.GetNamespaceResponse;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class IcebergJsonProviderTest {

  private final IcebergJsonProvider provider = new IcebergJsonProvider("10K");

  @SuppressWarnings("unchecked")
  private <T extends RESTMessage> T read(Class<T> type, String json) throws IOException {
    return (T)
        provider.readFrom(
            (Class<RESTMessage>) (Class<?>) type,
            type,
            new Annotation[0],
            MediaType.APPLICATION_JSON_TYPE,
            null,
            new ByteArrayInputStream(json.getBytes(StandardCharsets.UTF_8)));
  }

  @Test
  void testReadsARequest() throws IOException {
    CreateNamespaceRequest request =
        read(CreateNamespaceRequest.class, "{\"namespace\":[\"a\",\"b\"],\"unknown\":1}");
    assertThat(request.namespace()).isEqualTo(Namespace.of("a", "b"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"", " \n "})
  void testReadsAnEmptyBodyAsNull(String body) throws IOException {
    assertThat(read(CreateNamespaceRequest.class, body)).isNull();
  }

  @ParameterizedTest
  @ValueSource(strings = {" garbage", " {}", " null", "}", ","})
  void testRejectsContentAfterTheMessage(String trailing) {
    assertThatThrownBy(
            () -> read(CreateNamespaceRequest.class, "{\"namespace\":[\"a\"]}" + trailing))
        .isInstanceOf(JsonParseException.class);
  }

  @Test
  void testAcceptsWhitespaceAfterTheMessage() throws IOException {
    CreateNamespaceRequest request =
        read(CreateNamespaceRequest.class, "{\"namespace\":[\"a\"]} \r\n\t");
    assertThat(request.namespace()).isEqualTo(Namespace.of("a"));
  }

  @Test
  void testRejectsABodyAboveTheMaximumSize() {
    String json = "{\"namespace\":[\"" + "a".repeat(50_000) + "\"]}";
    assertThatThrownBy(() -> read(CreateNamespaceRequest.class, json))
        .isInstanceOf(JsonProcessingException.class)
        .hasMessageContaining("exceeds the maximum allowed (10240");
  }

  /** Either would commit the response and prevent an error response if writing fails. */
  @Test
  void testWritingNeitherFlushesNorClosesTheStream() throws IOException {
    AtomicBoolean committed = new AtomicBoolean();
    ByteArrayOutputStream out =
        new ByteArrayOutputStream() {
          @Override
          public void flush() {
            committed.set(true);
          }

          @Override
          public void close() {
            committed.set(true);
          }
        };

    provider.writeTo(
        GetNamespaceResponse.builder().withNamespace(Namespace.of("a", "b")).build(),
        GetNamespaceResponse.class,
        GetNamespaceResponse.class,
        new Annotation[0],
        MediaType.APPLICATION_JSON_TYPE,
        null,
        out);

    assertThat(out.toString(StandardCharsets.UTF_8))
        .isEqualTo("{\"namespace\":[\"a\",\"b\"],\"properties\":{}}");
    assertThat(committed).isFalse();
  }
}
