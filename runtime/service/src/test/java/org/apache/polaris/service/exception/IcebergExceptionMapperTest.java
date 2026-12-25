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

import com.azure.core.exception.AzureException;
import com.azure.core.exception.ClientAuthenticationException;
import com.azure.core.exception.HttpResponseException;
import com.google.api.client.http.HttpHeaders;
import com.google.api.gax.grpc.GrpcStatusCode;
import com.google.api.gax.rpc.ApiExceptionFactory;
import com.google.cloud.storage.StorageException;
import com.microsoft.aad.msal4j.MsalServiceException;
import io.grpc.Status;
import jakarta.ws.rs.core.Response;
import java.io.IOException;
import java.net.UnknownHostException;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.polaris.core.exceptions.FileIOUnknownHostException;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.sts.model.StsException;

public class IcebergExceptionMapperTest {
  private static com.google.api.client.http.HttpResponseException gcpHttpResponseException(
      int statusCode) {
    return new com.google.api.client.http.HttpResponseException.Builder(
            statusCode, "", new HttpHeaders())
        .build();
  }

  private static RuntimeException gcpApiException(Status.Code code) {
    return ApiExceptionFactory.createException("", null, GrpcStatusCode.of(code), false);
  }

  static Stream<Arguments> fileIOExceptionMapping() {
    Map<Integer, Integer> cloudCodeMappings =
        Map.of(
            // Map of HTTP code returned from a cloud provider to the HTTP code Polaris is expected
            // to return. We create a test case for each of these mappings for each cloud provider.
            // We also create a test case for cloud provider exceptions wrapped as
            // RuntimeIOExceptions,
            // which is what the Iceberg SDK sometimes wraps them with if the error happens during
            // IO.
            302, 422,
            400, 400,
            401, 403,
            403, 403,
            404, 400,
            408, 408,
            429, 429,
            503, 502,
            504, 504);

    return Stream.concat(
        Stream.of(
            Arguments.of(new AzureException("Unknown"), 500),
            // azure-identity reports a failed sign-in without an HTTP response.
            Arguments.of(new ClientAuthenticationException("Authentication failed", null), 500),
            Arguments.of(
                new RuntimeException(
                    "Failed to fetch Azure access token",
                    new ClientAuthenticationException(
                        "AADSTS7000215: Invalid client secret", null)),
                500),
            Arguments.of(new AzureException("Forbidden"), 403),
            Arguments.of(new AzureException("FORBIDDEN"), 403),
            Arguments.of(new AzureException("Not Authorized"), 403),
            Arguments.of(new AzureException("Access Denied"), 403),
            Arguments.of(S3Exception.builder().message("Access denied").build(), 403),
            Arguments.of(
                StsException.builder()
                    .message("is not authorized to perform: sts:AssumeRole")
                    .statusCode(Response.Status.FORBIDDEN.getStatusCode())
                    .build(),
                Response.Status.FORBIDDEN.getStatusCode()),
            Arguments.of(
                StsException.builder().message("Request failed").build(),
                Response.Status.INTERNAL_SERVER_ERROR.getStatusCode()),
            Arguments.of(new StorageException(1, "access denied"), 403),
            Arguments.of(
                new FileIOUnknownHostException(
                    "mybucket.blob.core.windows.net: Name or service not known",
                    new RuntimeException(new UnknownHostException())),
                404),
            Arguments.of(new RuntimeException("Error persisting entity"), 500),
            // Shape of a failed downscoping in GcpCredentialsStorageIntegration
            Arguments.of(
                new RuntimeException(
                    "Unable to fetch access credentials",
                    new IOException(gcpHttpResponseException(403))),
                403),
            Arguments.of(gcpApiException(Status.Code.PERMISSION_DENIED), 403),
            Arguments.of(gcpApiException(Status.Code.UNAUTHENTICATED), 403),
            Arguments.of(gcpApiException(Status.Code.NOT_FOUND), 400),
            Arguments.of(gcpApiException(Status.Code.INVALID_ARGUMENT), 400),
            Arguments.of(gcpApiException(Status.Code.RESOURCE_EXHAUSTED), 429),
            Arguments.of(gcpApiException(Status.Code.DEADLINE_EXCEEDED), 504),
            Arguments.of(gcpApiException(Status.Code.UNAVAILABLE), 502),
            Arguments.of(gcpApiException(Status.Code.INTERNAL), 502),
            Arguments.of(gcpApiException(Status.Code.ALREADY_EXISTS), 500)),
        cloudCodeMappings.entrySet().stream()
            .flatMap(entry ->
                Stream.of(
                        Arguments.of(
                            new HttpResponseException(
                                "", new FakeAzureHttpResponse(entry.getKey()), ""),
                            entry.getValue()),
                        Arguments.of(
                            S3Exception.builder().message("").statusCode(entry.getKey()).build(),
                            entry.getValue()),
                        Arguments.of(
                            new MsalServiceException(
                                "AADSTS7000222: The provided client secret keys for app "
                                    + "'abc12345-abcd-4abc-8abc-1234567890ab' are expired. "
                                    + "Visit the Azure portal to create new keys for your "
                                    + "app: https://aka.ms/NewClientSecret, or consider using "
                                    + "certificate credentials for added security: "
                                    + "https://aka.ms/certCreds. Trace ID: "
                                    + "abc12345-abcd-4abc-8abc-1234567890ac Correlation ID: "
                                    + "abc12345-abcd-4abc-8abc-1234567890ad Timestamp: "
                                    + "2026-09-24 07:59:05Z",
                                "service_error") {
                              @Override
                              public Integer statusCode() {
                                return entry.getKey();
                              }
                            },
                            entry.getValue()),
                        Arguments.of(
                            new MsalServiceException("Authentication failed", "service_error"),
                            Response.Status.INTERNAL_SERVER_ERROR.getStatusCode()),
                        Arguments.of(
                            StsException.builder().message("").statusCode(entry.getKey()).build(),
                            entry.getValue()),
                        Arguments.of(new StorageException(entry.getKey(), ""), entry.getValue()),
                        Arguments.of(
                            new RuntimeException(gcpHttpResponseException(entry.getKey())),
                            entry.getValue()))
                    .flatMap(args ->
                        Stream.of(
                            args,
                            Arguments.of(
                                new RuntimeIOException(new IOException((Throwable) args.get()[0])),
                                args.get()[1])))));
  }

  @ParameterizedTest
  @MethodSource
  void fileIOExceptionMapping(RuntimeException ex, int statusCode) {
    IcebergExceptionMapper mapper = new IcebergExceptionMapper();
    try (Response response = mapper.toResponse(ex)) {
      assertThat(response.getStatus()).isEqualTo(statusCode);
      assertThat(response.getEntity()).extracting("message").isEqualTo(ex.getMessage());
    }
  }

  static Stream<Arguments> coreExceptionMapping() {
    return Stream.of(
        // Commit state unknown means the commit may or may not have been applied; per the Iceberg
        // REST spec it must be a 5xx so clients do not mistake it for a rejected request.
        Arguments.of(new CommitStateUnknownException(new RuntimeException("db timeout")), 500),
        Arguments.of(new CommitFailedException("commit failed"), 409),
        Arguments.of(new AlreadyExistsException("already exists"), 409),
        Arguments.of(new ValidationException("invalid"), 400));
  }

  @ParameterizedTest
  @MethodSource
  void coreExceptionMapping(RuntimeException ex, int statusCode) {
    IcebergExceptionMapper mapper = new IcebergExceptionMapper();
    try (Response response = mapper.toResponse(ex)) {
      assertThat(response.getStatus()).isEqualTo(statusCode);
      assertThat(response.getEntity()).extracting("message").isEqualTo(ex.getMessage());
    }
  }
}
