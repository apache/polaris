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

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.PropertyAccessor;
import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParseException;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.StreamWriteFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.json.JsonMapper;
import io.quarkus.runtime.configuration.MemorySize;
import jakarta.inject.Inject;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.MultivaluedMap;
import jakarta.ws.rs.ext.MessageBodyReader;
import jakarta.ws.rs.ext.MessageBodyWriter;
import jakarta.ws.rs.ext.Provider;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.annotation.Annotation;
import java.lang.reflect.Type;
import org.apache.iceberg.rest.RESTMessage;
import org.apache.iceberg.rest.RESTSerializers;
import org.apache.iceberg.rest.responses.ErrorResponse;
import org.eclipse.microprofile.config.inject.ConfigProperty;

/**
 * Reads and writes Iceberg REST messages with an {@link ObjectMapper} of their own.
 *
 * <p>Iceberg's request and response classes only work with mapper-wide settings, such as access to
 * private fields and kebab-case names. Applied to the shared mapper, those settings also change the
 * JSON of Polaris' own types.
 *
 * <p>The message type decides which mapper is used, not the API: all Polaris APIs answer errors
 * with Iceberg's {@link ErrorResponse}.
 */
@Provider
@Consumes(MediaType.APPLICATION_JSON)
@Produces(MediaType.APPLICATION_JSON)
public class IcebergJsonProvider
    implements MessageBodyReader<RESTMessage>, MessageBodyWriter<RESTMessage> {

  private final ObjectMapper objectMapper;

  @Inject
  public IcebergJsonProvider(
      @ConfigProperty(name = "quarkus.http.limits.max-body-size") String maxBodySize) {
    this.objectMapper = createObjectMapper(MemorySize.of(maxBodySize).asLongValue());
  }

  /** Creates a mapper with the settings of Iceberg's own {@code RESTObjectMapper}. */
  public static ObjectMapper createObjectMapper(long maxDocumentLength) {
    ObjectMapper mapper =
        JsonMapper.builder(
                JsonFactory.builder()
                    .streamReadConstraints(
                        StreamReadConstraints.builder()
                            .maxDocumentLength(maxDocumentLength)
                            .build())
                    .build())
            .visibility(PropertyAccessor.FIELD, JsonAutoDetect.Visibility.ANY)
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
            .propertyNamingStrategy(PropertyNamingStrategies.KEBAB_CASE)
            // The response stream belongs to the server. Closing or flushing it here would commit
            // the response, so a failure while writing could no longer be answered with an error.
            .disable(
                StreamWriteFeature.AUTO_CLOSE_TARGET, StreamWriteFeature.FLUSH_PASSED_TO_STREAM)
            .build();
    RESTSerializers.registerAll(mapper);
    return mapper;
  }

  @Override
  public boolean isReadable(
      Class<?> type, Type genericType, Annotation[] annotations, MediaType mediaType) {
    return RESTMessage.class.isAssignableFrom(type);
  }

  @Override
  public RESTMessage readFrom(
      Class<RESTMessage> type,
      Type genericType,
      Annotation[] annotations,
      MediaType mediaType,
      MultivaluedMap<String, String> httpHeaders,
      InputStream entityStream)
      throws IOException {
    try (JsonParser parser = objectMapper.createParser(entityStream)) {
      // An empty body is passed on as null, as for all other request types.
      if (parser.nextToken() == null) {
        return null;
      }
      RESTMessage message = objectMapper.readValue(parser, type);
      // FAIL_ON_TRAILING_TOKENS cannot be used for this. Iceberg's deserializers read nested values
      // with ObjectMapper.readTree(), which would then reject the rest of the enclosing object.
      // TODO: Use FAIL_ON_TRAILING_TOKENS instead of this check after updating to an Iceberg
      //  release that contains https://github.com/apache/iceberg/pull/19462.
      if (parser.nextToken() != null) {
        throw new JsonParseException(parser, "Unexpected content after the JSON value");
      }
      return message;
    }
  }

  @Override
  public boolean isWriteable(
      Class<?> type, Type genericType, Annotation[] annotations, MediaType mediaType) {
    return RESTMessage.class.isAssignableFrom(type);
  }

  @Override
  public void writeTo(
      RESTMessage message,
      Class<?> type,
      Type genericType,
      Annotation[] annotations,
      MediaType mediaType,
      MultivaluedMap<String, Object> httpHeaders,
      OutputStream entityStream)
      throws IOException {
    objectMapper.writeValue(entityStream, message);
  }
}
