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
package org.apache.polaris.service.exception;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.assertArg;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.core.JsonGenerationException;
import com.fasterxml.jackson.core.JsonLocation;
import com.fasterxml.jackson.core.JsonParseException;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.MismatchedInputException;
import com.google.cloud.storage.StorageException;
import jakarta.ws.rs.ForbiddenException;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.ext.ExceptionMapper;
import java.io.IOException;
import java.lang.reflect.ParameterizedType;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.rest.responses.ErrorResponse;
import org.apache.iceberg.rest.responses.ErrorResponseParser;
import org.apache.polaris.core.admin.model.CreateCatalogRequest;
import org.apache.polaris.core.admin.model.UpdatePrincipalRequest;
import org.apache.polaris.core.exceptions.AlreadyExistsException;
import org.apache.polaris.core.exceptions.CommitConflictException;
import org.apache.polaris.core.exceptions.FileIOUnknownHostException;
import org.apache.polaris.core.exceptions.PolarisException;
import org.apache.polaris.core.exceptions.PolarisServiceUnavailableException;
import org.apache.polaris.core.persistence.PersistenceCommitStateUnknownException;
import org.apache.polaris.core.persistence.PolicyMappingAlreadyExistsException;
import org.apache.polaris.core.policy.exceptions.NoSuchMappingException;
import org.apache.polaris.core.policy.exceptions.NoSuchPolicyException;
import org.apache.polaris.core.policy.exceptions.PolicyAttachException;
import org.apache.polaris.core.policy.exceptions.PolicyInUseException;
import org.apache.polaris.core.policy.exceptions.PolicyVersionMismatchException;
import org.apache.polaris.core.policy.validator.InvalidPolicyException;
import org.apache.polaris.core.semantic.exceptions.NoSuchSemanticModelException;
import org.apache.polaris.core.semantic.exceptions.SemanticModelVersionMismatchException;
import org.jboss.logmanager.Level;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mockito;
import org.slf4j.Logger;
import org.slf4j.impl.Slf4jLogger;

/** Unit tests for exception mappers */
@SuppressWarnings("resource")
public class ExceptionMapperTest {
  private static final String MESSAGE = "this is the exception message";
  private static final String CAUSE = "this is the exception cause";

  private static final org.jboss.logmanager.Logger JBOSS_LOGGER =
      Mockito.mock(org.jboss.logmanager.Logger.class);

  @BeforeEach
  void setUp() {
    reset(JBOSS_LOGGER);
    when(JBOSS_LOGGER.isLoggable(any())).thenReturn(true);
  }

  @ParameterizedTest
  @MethodSource("testFullExceptionIsLogged")
  public void testFullExceptionIsLogged(
      ExceptionMapper<Exception> mapper, Exception exception, Level level) {

    mapper.toResponse(exception);

    verify(JBOSS_LOGGER)
        .logRaw(
            assertArg(record -> {
              assertThat(record.getLevel()).isEqualTo(level);

              String message = record.getMessage();
              if (message == null) {
                return;
              }

              Throwable error = record.getThrown();
              if (error == null) {
                return;
              }

              assertThat(
                      Optional.ofNullable(error.getCause())
                          .map(Throwable::getMessage)
                          .orElse(message))
                  .contains(CAUSE);
            }));
  }

  @Test
  public void testNamespaceException() {
    PolarisExceptionMapper mapper = new PolarisExceptionMapper();
    Response response = mapper.toResponse(new CommitConflictException("test"));
    assertThat(response.getStatus()).isEqualTo(409);
  }

  @Test
  public void testCloudExceptionWithNullMessageDoesNotNpe() {
    // Regression: containsAnyAccessDeniedHint used to dereference a null message. A cloud
    // exception with a null message reached the unguarded call in mapCloudExceptionToResponseCode,
    // NPE'd, and that NPE escaped toResponse -> generic 500 with no Iceberg envelope.
    assertThat(IcebergExceptionMapper.containsAnyAccessDeniedHint(null)).isFalse();

    StorageException nullMessageCloudException = new StorageException(0, null);
    assertThat(nullMessageCloudException.getMessage()).isNull();

    Optional<Integer> code =
        IcebergExceptionMapper.mapCloudExceptionToResponseCode(nullMessageCloudException);
    assertThat(code).contains(Response.Status.INTERNAL_SERVER_ERROR.getStatusCode());
  }

  @Test
  public void testCommitStateUnknownExceptionIsInternalServerError() {
    PolarisExceptionMapper mapper = new PolarisExceptionMapper();
    Response response =
        mapper.toResponse(
            new PersistenceCommitStateUnknownException(
                "commit outcome unknown", new RuntimeException("connection reset")));
    assertThat(response.getStatus()).isEqualTo(500);
  }

  @ParameterizedTest
  @CsvSource({"3, 3", "0, 0", "-1, 0"})
  public void testServiceUnavailableRetryAfter(int retryAfterSeconds, String expectedHeader) {
    PolarisExceptionMapper mapper = new PolarisExceptionMapper();
    Response response =
        mapper.toResponse(
            new PolarisServiceUnavailableException(retryAfterSeconds, "transient conflict"));
    assertThat(response.getStatus()).isEqualTo(503);
    assertThat(response.getHeaderString(HttpHeaders.RETRY_AFTER)).isEqualTo(expectedHeader);
  }

  @Test
  public void testMismatchedInputUsesIcebergErrorEnvelopeWithDetail() {
    IcebergMismatchedInputExceptionMapper mapper = new IcebergMismatchedInputExceptionMapper();
    MismatchedInputException exception =
        MismatchedInputException.from(
            (JsonParser) null, Integer.class, "Missing required creator property 'version'");

    Response response = mapper.toResponse(exception);

    assertThat(response.getStatus()).isEqualTo(400);
    assertThat(response.getMediaType()).isEqualTo(MediaType.APPLICATION_JSON_TYPE);
    ErrorResponse parsed = (ErrorResponse) response.getEntity();
    assertThat(parsed.code()).isEqualTo(400);
    assertThat(parsed.type()).isEqualTo(MismatchedInputException.class.getSimpleName());
    assertThat(parsed.message()).isEqualTo("Invalid value: missing required property 'version'");
  }

  @ParameterizedTest
  @MethodSource("requestBodyErrors")
  public void testRequestBodyErrorMessagesNameTheProblemWithoutInternalTypeNames(
      String json, Class<?> target, String expectedMessage) {
    JsonProcessingException exception =
        catchThrowableOfType(
            JsonProcessingException.class, () -> new ObjectMapper().readValue(json, target));
    Response response = new IcebergJsonProcessingExceptionMapper().toResponse(exception);

    assertThat(response.getStatus()).isEqualTo(400);
    assertThat(((ErrorResponse) response.getEntity()).message())
        .startsWith(expectedMessage)
        .doesNotContain("org.apache", "java.lang", "`");
  }

  static Stream<Arguments> requestBodyErrors() {
    return Stream.of(
        Arguments.of(
            "{\"properties\": {}}",
            UpdatePrincipalRequest.class,
            "Invalid value: missing required property 'currentEntityVersion'"),
        Arguments.of(
            "{\"currentEntityVersion\": \"abc\", \"properties\": {}}",
            UpdatePrincipalRequest.class,
            "Invalid value for property 'currentEntityVersion'"),
        Arguments.of(
            "{\"catalog\": {\"type\": \"INTERNAL\", \"name\": \"x\","
                + " \"properties\": {\"default-base-location\": \"s3://b/x\"},"
                + " \"storageConfigInfo\": {\"storageType\": \"NOPE\"}}}",
            CreateCatalogRequest.class,
            "Invalid value: unknown type id 'NOPE' for property"),
        Arguments.of(
            "{\"currentEntityVersion\": 1, ", UpdatePrincipalRequest.class, "Invalid JSON: "));
  }

  @Test
  public void testWebApplicationExceptionWithJsonCauseButOtherStatusIsNotUnwrapped() {
    IcebergExceptionMapper mapper = new IcebergExceptionMapper();
    JsonParseException cause = new JsonParseException((JsonParser) null, "Unexpected end-of-input");

    Response response =
        mapper.toResponse(
            new WebApplicationException(cause, Response.Status.INTERNAL_SERVER_ERROR));

    assertThat(response.getStatus()).isEqualTo(500);
    ErrorResponse parsed = (ErrorResponse) response.getEntity();
    assertThat(parsed.type()).isEqualTo(WebApplicationException.class.getSimpleName());
    assertThat(parsed.message()).doesNotContain("Unexpected end-of-input");
  }

  @Test
  public void testWebApplicationExceptionWrappingJsonParseFailureReportsDetail() {
    IcebergExceptionMapper mapper = new IcebergExceptionMapper();
    JsonParseException cause = new JsonParseException((JsonParser) null, "Unexpected end-of-input");

    Response response =
        mapper.toResponse(new WebApplicationException(cause, Response.Status.BAD_REQUEST));

    assertThat(response.getStatus()).isEqualTo(400);
    ErrorResponse parsed = (ErrorResponse) response.getEntity();
    assertThat(parsed.type()).isEqualTo(JsonParseException.class.getSimpleName());
    assertThat(parsed.message()).isEqualTo("Invalid JSON: Unexpected end-of-input");
  }

  @Test
  public void testWebApplicationExceptionWithoutJsonCauseIsMappedAsBefore() {
    IcebergExceptionMapper mapper = new IcebergExceptionMapper();

    Response response = mapper.toResponse(new WebApplicationException(Response.Status.CONFLICT));

    assertThat(response.getStatus()).isEqualTo(409);
    assertThat(((ErrorResponse) response.getEntity()).type())
        .isEqualTo(WebApplicationException.class.getSimpleName());
  }

  @Test
  public void testServerSideJsonErrorUsesIcebergErrorEnvelope() {
    IcebergJsonProcessingExceptionMapper mapper = new IcebergJsonProcessingExceptionMapper();
    Response response =
        mapper.toResponse(new JsonGenerationException(MESSAGE, new RuntimeException(CAUSE), null));

    assertThat(response.getStatus()).isEqualTo(500);
    assertThat(response.getEntity()).isInstanceOf(ErrorResponse.class);

    // The body must be a well-formed Iceberg error envelope so clients using
    // ErrorResponseParser can parse the 500 instead of failing on an off-schema shape.
    String json = ErrorResponseParser.toJson((ErrorResponse) response.getEntity());
    assertThat(json).contains("\"error\"");
    ErrorResponse parsed = ErrorResponseParser.fromJson(json);
    assertThat(parsed.code()).isEqualTo(500);
    assertThat(parsed.type()).isEqualTo(JsonGenerationException.class.getSimpleName());
    // Generic, log-correlated message only — no internal exception detail leaked.
    assertThat(parsed.message()).contains("has been logged").doesNotContain(MESSAGE);
  }

  @ParameterizedTest
  @MethodSource("polarisExceptionStatusCodes")
  public void testPolarisExceptionStatusCodes(PolarisException exception, int expectedStatus) {
    assertThat(exception.httpStatusCode()).isEqualTo(expectedStatus);

    PolarisExceptionMapper mapper = new PolarisExceptionMapper();
    Response response = mapper.toResponse(exception);
    assertThat(response.getStatus()).isEqualTo(expectedStatus);
  }

  @Test
  public void testFileIOUnknownHostSelectedMapperReturns404() {
    // JAX-RS picks the ExceptionMapper whose type is the closest superclass of the
    // thrown exception. FileIOUnknownHostException extends PolarisException, so
    // PolarisExceptionMapper wins over IcebergExceptionMapper (RuntimeException) --
    // which is why the 404 branch that used to live in IcebergExceptionMapper never
    // ran. Exercise that selection here instead of calling a mapper directly, so a
    // hierarchy or mapper-type change that reroutes this exception fails the test.
    FileIOUnknownHostException exception =
        new FileIOUnknownHostException("msg", new RuntimeException());

    ExceptionMapper<?> selected =
        List.of(new PolarisExceptionMapper(), new IcebergExceptionMapper()).stream()
            .filter(mapper -> mapperType(mapper).isInstance(exception))
            .min(Comparator.comparingInt(mapper -> superclassDistance(exception, mapper)))
            .orElseThrow();

    assertThat(selected).isInstanceOf(PolarisExceptionMapper.class);
    @SuppressWarnings("unchecked")
    Response response =
        ((ExceptionMapper<FileIOUnknownHostException>) selected).toResponse(exception);
    assertThat(response.getStatus()).isEqualTo(404);
  }

  private static Class<?> mapperType(ExceptionMapper<?> mapper) {
    for (java.lang.reflect.Type type : mapper.getClass().getGenericInterfaces()) {
      if (type instanceof ParameterizedType parameterized
          && parameterized.getRawType() == ExceptionMapper.class) {
        return (Class<?>) parameterized.getActualTypeArguments()[0];
      }
    }
    throw new IllegalStateException("No ExceptionMapper type for " + mapper.getClass());
  }

  private static int superclassDistance(Throwable exception, ExceptionMapper<?> mapper) {
    Class<?> target = mapperType(mapper);
    int distance = 0;
    for (Class<?> type = exception.getClass(); type != null; type = type.getSuperclass()) {
      if (type == target) {
        return distance;
      }
      distance++;
    }
    return Integer.MAX_VALUE;
  }

  static Stream<Arguments> polarisExceptionStatusCodes() {
    return Stream.of(
        Arguments.of(new AlreadyExistsException("msg"), 409),
        Arguments.of(new CommitConflictException("msg"), 409),
        Arguments.of(new PolarisServiceUnavailableException(0, "msg"), 503),
        Arguments.of(new InvalidPolicyException("msg"), 400),
        Arguments.of(new PolicyAttachException("msg"), 400),
        Arguments.of(new PolicyInUseException("msg"), 400),
        Arguments.of(new NoSuchPolicyException("msg"), 404),
        Arguments.of(new NoSuchMappingException("msg"), 404),
        Arguments.of(new PolicyVersionMismatchException("msg"), 409),
        Arguments.of(new PolicyMappingAlreadyExistsException("msg"), 409),
        Arguments.of(new NoSuchSemanticModelException("msg"), 404),
        Arguments.of(new SemanticModelVersionMismatchException("msg"), 409),
        Arguments.of(new FileIOUnknownHostException("msg", new RuntimeException()), 404));
  }

  static Stream<Arguments> testFullExceptionIsLogged() {
    // ConstraintViolationException isn't included because it doesn't propagate any info to its
    // inherited Exception
    return Stream.of(
        Arguments.of(
            new IcebergExceptionMapper() {
              @Override
              Logger getLoggerForExceptionLogging() {
                return new Slf4jLogger(JBOSS_LOGGER);
              }
            },
            new RuntimeException(MESSAGE, new RuntimeException(CAUSE)),
            Level.ERROR),
        Arguments.of(
            new IcebergExceptionMapper() {
              @Override
              Logger getLoggerForExceptionLogging() {
                return new Slf4jLogger(JBOSS_LOGGER);
              }
            },
            new RuntimeIOException(new IOException(new RuntimeException(CAUSE)), "%s", MESSAGE),
            Level.INFO),
        Arguments.of(
            new IcebergExceptionMapper() {
              @Override
              Logger getLoggerForExceptionLogging() {
                return new Slf4jLogger(JBOSS_LOGGER);
              }
            },
            new ForbiddenException(MESSAGE, new RuntimeException(CAUSE)),
            Level.DEBUG),
        Arguments.of(
            new IcebergJsonProcessingExceptionMapper() {
              @Override
              Logger getLoggerForExceptionLogging() {
                return new Slf4jLogger(JBOSS_LOGGER);
              }
            },
            new TestJsonProcessingException(MESSAGE, null, new RuntimeException(CAUSE)),
            Level.DEBUG),
        Arguments.of(
            new IcebergJsonProcessingExceptionMapper() {
              @Override
              Logger getLoggerForExceptionLogging() {
                return new Slf4jLogger(JBOSS_LOGGER);
              }
            },
            new TestJsonProcessingException(MESSAGE, null, new RuntimeException(CAUSE)),
            Level.DEBUG),
        Arguments.of(
            new IcebergJsonProcessingExceptionMapper() {
              @Override
              Logger getLoggerForExceptionLogging() {
                return new Slf4jLogger(JBOSS_LOGGER);
              }
            },
            new JsonGenerationException(MESSAGE, new RuntimeException(CAUSE), null),
            Level.ERROR),
        Arguments.of(
            new PolarisExceptionMapper() {
              @Override
              Logger getLogger() {
                return new Slf4jLogger(JBOSS_LOGGER);
              }
            },
            new AlreadyExistsException(MESSAGE, new RuntimeException(CAUSE)),
            Level.DEBUG));
  }

  private static class TestJsonProcessingException extends JsonProcessingException {
    protected TestJsonProcessingException(String msg, JsonLocation loc, Throwable rootCause) {
      super(msg, loc, rootCause);
    }
  }
}
