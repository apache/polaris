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
package org.apache.polaris.core.storage.gcp;

import static com.google.auth.Credentials.GOOGLE_DEFAULT_UNIVERSE;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.ThrowableProxy;
import ch.qos.logback.core.read.ListAppender;
import com.auth0.jwt.JWT;
import com.auth0.jwt.interfaces.DecodedJWT;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.google.api.client.http.HttpHeaders;
import com.google.api.client.http.HttpResponseException;
import com.google.api.client.http.LowLevelHttpRequest;
import com.google.api.client.http.LowLevelHttpResponse;
import com.google.api.client.http.javanet.NetHttpTransport;
import com.google.api.client.testing.http.MockHttpTransport;
import com.google.api.client.testing.http.MockLowLevelHttpRequest;
import com.google.api.client.testing.http.MockLowLevelHttpResponse;
import com.google.api.client.util.NanoClock;
import com.google.api.client.util.Sleeper;
import com.google.api.gax.grpc.GrpcStatusCode;
import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.ApiExceptionFactory;
import com.google.auth.http.HttpTransportFactory;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.CredentialAccessBoundary;
import com.google.auth.oauth2.DownscopedCredentials;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.IdentityPoolCredentials;
import com.google.cloud.ServiceOptions;
import com.google.cloud.iam.credentials.v1.GenerateAccessTokenRequest;
import com.google.cloud.iam.credentials.v1.GenerateAccessTokenResponse;
import com.google.cloud.iam.credentials.v1.IamCredentialsClient;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.apache.polaris.core.config.RealmConfig;
import org.apache.polaris.core.config.RealmConfigImpl;
import org.apache.polaris.core.config.RealmConfigurationSource;
import org.apache.polaris.core.storage.BaseStorageIntegrationTest;
import org.apache.polaris.core.storage.CredentialVendingContext;
import org.apache.polaris.core.storage.LocationGrant;
import org.apache.polaris.core.storage.PolarisStorageActions;
import org.apache.polaris.core.storage.StorageAccessConfig;
import org.apache.polaris.core.storage.StorageAccessProperty;
import org.assertj.core.api.Assertions;
import org.assertj.core.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

class GcpCredentialsStorageIntegrationTest extends BaseStorageIntegrationTest {

  private final String gcsServiceKeyJsonFileLocation =
      System.getenv("GOOGLE_APPLICATION_CREDENTIALS");

  private static final String REFRESH_ENDPOINT = "get/credentials";

  private static final ObjectMapper MAPPER =
      JsonMapper.builder()
          .changeDefaultPropertyInclusion(incl ->
              incl.withValueInclusion(JsonInclude.Include.NON_NULL)
                  .withContentInclusion(JsonInclude.Include.NON_NULL))
          .build();

  /** Fake time seen by folder creation, advanced by the fake sleeper and by the fake transport. */
  private final AtomicLong folderNanos = new AtomicLong();

  /** The backoff delays requested by folder creation retries; nothing actually sleeps. */
  private final List<Long> folderRetrySleeps = new ArrayList<>();

  /** The timeouts of each folder request attempt, as "connect/read" in milliseconds. */
  private final List<String> folderTimeouts = new ArrayList<>();

  private final NanoClock folderClock = folderNanos::get;

  private final Sleeper folderRetrySleeper =
      millis -> {
        folderRetrySleeps.add(millis);
        folderNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(millis));
      };

  /** Makes {@code integration} create folders in fake time. */
  private GcpCredentialsStorageIntegration withFakeTime(
      GcpCredentialsStorageIntegration integration) {
    integration.setFolderRetrySleeper(folderRetrySleeper);
    integration.setFolderClock(folderClock);
    return integration;
  }

  private static List<LocationGrant> toGrants(
      Set<String> readLocations, Set<String> listLocations, Set<String> writeLocations) {
    List<LocationGrant> grants = new ArrayList<>();
    if (!readLocations.isEmpty()) {
      grants.add(new LocationGrant(readLocations, Set.of(PolarisStorageActions.READ)));
    }
    if (!listLocations.isEmpty()) {
      grants.add(new LocationGrant(listLocations, Set.of(PolarisStorageActions.LIST)));
    }
    if (!writeLocations.isEmpty()) {
      grants.add(new LocationGrant(writeLocations, Set.of(PolarisStorageActions.WRITE)));
    }
    return grants;
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testSubscope(boolean allowedListAction) throws Exception {
    Assumptions.assumeThat(gcsServiceKeyJsonFileLocation)
        .describedAs("Environment variable GOOGLE_APPLICATION_CREDENTIALS not exits")
        .isNotNull()
        .isNotEmpty();

    List<String> allowedRead =
        Arrays.asList(
            "gs://sfc-dev1-regtest/polaris-test/subscoped-test/read1/",
            "gs://sfc-dev1-regtest/polaris-test/subscoped-test/read2/");
    List<String> allowedWrite =
        Arrays.asList(
            "gs://sfc-dev1-regtest/polaris-test/subscoped-test/write1/",
            "gs://sfc-dev1-regtest/polaris-test/subscoped-test/write2/");
    Storage storageClient = setupStorageClient(allowedRead, allowedWrite, allowedListAction);
    BlobInfo blobInfoGoodWrite =
        createStorageBlob("sfc-dev1-regtest", "polaris-test/subscoped-test/write1/", "file.txt");
    BlobInfo blobInfoBad =
        createStorageBlob("sfc-dev1-regtest", "polaris-test/subscoped-test/write3/", "file.txt");
    BlobInfo blobInfoGoodRead =
        createStorageBlob("sfc-dev1-regtest", "polaris-test/subscoped-test/read1/", "file.txt");
    final byte[] fileContent = "hello-polaris".getBytes(UTF_8);
    // GOOD WRITE
    Assertions.assertThatNoException()
        .isThrownBy(() -> storageClient.create(blobInfoGoodWrite, fileContent));

    // BAD WROTE
    Assertions.assertThatThrownBy(() -> storageClient.create(blobInfoBad, fileContent))
        .isInstanceOf(StorageException.class);

    Assertions.assertThatNoException()
        .isThrownBy(() -> storageClient.get(blobInfoGoodRead.getBlobId()));
    Assertions.assertThatThrownBy(() -> storageClient.get(blobInfoBad.getBlobId()))
        .isInstanceOf(StorageException.class);

    // LIST
    if (allowedListAction) {
      Assertions.assertThatNoException()
          .isThrownBy(() ->
              storageClient.list(
                  "sfc-dev1-regtest",
                  Storage.BlobListOption.prefix("polaris-test/subscoped-test/read1/")));
    } else {
      Assertions.assertThatThrownBy(() ->
              storageClient.list(
                  "sfc-dev1-regtest",
                  Storage.BlobListOption.prefix("polaris-test/subscoped-test/read1/")))
          .isInstanceOf(StorageException.class);
    }
    // DELETE
    List<String> allowedWrite2 =
        Arrays.asList(
            "gs://sfc-dev1-regtest/polaris-test/subscoped-test/write2/",
            "gs://sfc-dev1-regtest/polaris-test/subscoped-test/write3/");
    Storage clientForDelete = setupStorageClient(List.of(), allowedWrite2, allowedListAction);

    // can not delete because it is not in allowed write path for this client
    Assertions.assertThatThrownBy(() -> clientForDelete.delete(blobInfoGoodWrite.getBlobId()))
        .isInstanceOf(StorageException.class);

    // good to delete allowed location
    Assertions.assertThatNoException()
        .isThrownBy(() -> storageClient.delete(blobInfoGoodWrite.getBlobId()));
  }

  private Storage setupStorageClient(
      List<String> allowedReadLoc, List<String> allowedWriteLoc, boolean allowListAction)
      throws IOException {
    return createStorageClient(
        subscopedCredsForOperations(allowedReadLoc, allowedWriteLoc, allowListAction));
  }

  BlobInfo createStorageBlob(String bucket, String prefix, String fileName) {
    BlobId blobId = BlobId.of(bucket, prefix + fileName);
    return BlobInfo.newBuilder(blobId).build();
  }

  private Storage createStorageClient(StorageAccessConfig storageAccessConfig) {
    AccessToken accessToken =
        new AccessToken(
            storageAccessConfig.get(StorageAccessProperty.GCS_ACCESS_TOKEN),
            new Date(
                Long.parseLong(
                    storageAccessConfig.get(
                        StorageAccessProperty.GCS_ACCESS_TOKEN_EXPIRES_AT_MS))));
    return StorageOptions.newBuilder()
        .setCredentials(GoogleCredentials.create(accessToken))
        .build()
        .getService();
  }

  private StorageAccessConfig subscopedCredsForOperations(
      List<String> allowedReadLoc, List<String> allowedWriteLoc, boolean allowListAction)
      throws IOException {
    GcpStorageConfigurationInfo gcpConfig =
        GcpStorageConfigurationInfo.builder()
            .addAllAllowedLocations(allowedReadLoc)
            .addAllAllowedLocations(allowedWriteLoc)
            .build();
    GcpCredentialsStorageIntegration gcpCredsIntegration =
        new GcpCredentialsStorageIntegration(
            GoogleCredentials.getApplicationDefault(),
            ServiceOptions.getFromServiceLoader(HttpTransportFactory.class, NetHttpTransport::new),
            gcpConfig,
            EMPTY_REALM_CONFIG);
    return gcpCredsIntegration.getStorageAccessConfig(
        toGrants(
            new HashSet<>(allowedReadLoc),
            allowListAction ? new HashSet<>(allowedReadLoc) : Set.of(),
            new HashSet<>(allowedWriteLoc)),
        Optional.of(REFRESH_ENDPOINT),
        org.apache.polaris.core.storage.CredentialVendingContext.empty());
  }

  private JsonNode readResource(String name) throws IOException {
    try (InputStream in = GcpCredentialsStorageIntegrationTest.class.getResourceAsStream(name)) {
      return MAPPER.readTree(in);
    }
  }

  private Set<JsonNode> canonicalRules(JsonNode rules) {
    Set<JsonNode> canonical = new HashSet<>();
    for (JsonNode rule : rules.path("accessBoundaryRules")) {
      JsonNode copy = rule.deepCopy();
      JsonNode condition = copy.path("availabilityCondition");
      JsonNode expression = condition.path("expression");
      if (expression.isString()) {
        String[] clauses = expression.asString().split(" \\|\\| ");
        Arrays.sort(clauses);
        ((ObjectNode) condition).put("expression", String.join(" || ", clauses));
      }
      canonical.add(copy);
    }
    return canonical;
  }

  @Test
  public void testGenerateAccessBoundary() throws IOException {
    CredentialAccessBoundary credentialAccessBoundary =
        GcpCredentialsStorageIntegration.generateAccessBoundaryRules(
            Set.of("gs://bucket1/path/to/data"),
            Set.of("gs://bucket1/path/to/data"),
            Set.of("gs://bucket1/path/to/data"));
    assertThat(credentialAccessBoundary).isNotNull();
    JsonNode parsedRules = MAPPER.convertValue(credentialAccessBoundary, JsonNode.class);
    JsonNode refRules = readResource("gcp-testGenerateAccessBoundary.json");
    assertThat(canonicalRules(parsedRules)).isEqualTo(canonicalRules(refRules));
  }

  @Test
  public void testGenerateAccessBoundaryWithMultipleBuckets() throws IOException {
    CredentialAccessBoundary credentialAccessBoundary =
        GcpCredentialsStorageIntegration.generateAccessBoundaryRules(
            Set.of(
                "gs://bucket1/normal/path/to/data",
                "gs://bucket1/awesome/path/to/data",
                "gs://bucket2/a/super/path/to/data"),
            Set.of(
                "gs://bucket1/normal/path/to/data",
                "gs://bucket1/awesome/path/to/data",
                "gs://bucket2/a/super/path/to/data"),
            Set.of("gs://bucket1/normal/path/to/data"));
    assertThat(credentialAccessBoundary).isNotNull();
    JsonNode parsedRules = MAPPER.convertValue(credentialAccessBoundary, JsonNode.class);
    JsonNode refRules = readResource("gcp-testGenerateAccessBoundaryWithMultipleBuckets.json");
    assertThat(canonicalRules(parsedRules)).isEqualTo(canonicalRules(refRules));
  }

  @Test
  public void testGenerateAccessBoundaryWithoutList() throws IOException {
    CredentialAccessBoundary credentialAccessBoundary =
        GcpCredentialsStorageIntegration.generateAccessBoundaryRules(
            Set.of("gs://bucket1/path/to/data", "gs://bucket1/another/path/to/data"),
            Set.of(),
            Set.of("gs://bucket1/path/to/data"));
    assertThat(credentialAccessBoundary).isNotNull();
    JsonNode parsedRules = MAPPER.convertValue(credentialAccessBoundary, JsonNode.class);
    JsonNode refRules = readResource("gcp-testGenerateAccessBoundaryWithoutList.json");
    assertThat(canonicalRules(parsedRules)).isEqualTo(canonicalRules(refRules));
  }

  @Test
  public void testGenerateAccessBoundaryWithoutWrites() throws IOException {
    CredentialAccessBoundary credentialAccessBoundary =
        GcpCredentialsStorageIntegration.generateAccessBoundaryRules(
            Set.of("gs://bucket1/normal/path/to/data", "gs://bucket1/awesome/path/to/data"),
            Set.of(),
            Set.of());
    assertThat(credentialAccessBoundary).isNotNull();
    JsonNode parsedRules = MAPPER.convertValue(credentialAccessBoundary, JsonNode.class);
    JsonNode refRules = readResource("gcp-testGenerateAccessBoundaryWithoutWrites.json");
    assertThat(canonicalRules(parsedRules)).isEqualTo(canonicalRules(refRules));
  }

  @Test
  public void testGenerateAccessBoundaryQuotesCelLiteralCharacters() {
    String path = "a'b\"c\\d";
    CredentialAccessBoundary credentialAccessBoundary =
        GcpCredentialsStorageIntegration.generateAccessBoundaryRules(
            Set.of("gs://bucket1/" + path),
            Set.of("gs://bucket1/" + path),
            Set.of("gs://bucket1/" + path));

    JsonNode parsedRules = MAPPER.convertValue(credentialAccessBoundary, JsonNode.class);
    assertThat(parsedRules.path("accessBoundaryRules")).hasSize(2);

    assertThat(expressionAt(parsedRules, 0))
        .isEqualTo(
            "resource.name.startsWith('projects/_/buckets/bucket1/objects/"
                + "a\\'b\\\"c\\\\d"
                + "/') || api.getAttribute('storage.googleapis.com/objectListPrefix', '').startsWith('"
                + "a\\'b\\\"c\\\\d"
                + "/')");
    assertThat(expressionAt(parsedRules, 1))
        .isEqualTo(
            "resource.name.startsWith('projects/_/buckets/bucket1/objects/a\\'b\\\"c\\\\d/')");
  }

  @ParameterizedTest
  @CsvSource(
      delimiter = '|',
      quoteCharacter = '`',
      emptyValue = "",
      value = {
        "``|``",
        "plain|plain",
        "'|\\'",
        "\\\"|\\\\\\\"",
        "\\\\|\\\\\\\\",
        "a'b\\\\c|a\\'b\\\\\\\\c",
        "a\tb|a\\tb",
      })
  public void testQuoteForCelString(String input, String expectedOutput) {
    assertThat(GcpCredentialsStorageIntegration.escapeCelLiteral(input)).isEqualTo(expectedOutput);
  }

  @ParameterizedTest
  @MethodSource("handledControlCharacterCases")
  public void testQuoteForCelStringEscapesHandledControlCharacters(
      String input, String expectedOutput) {
    assertThat(GcpCredentialsStorageIntegration.escapeCelLiteral(input)).isEqualTo(expectedOutput);
  }

  private static Stream<Arguments> handledControlCharacterCases() {
    return Stream.of(
        Arguments.of("\b", "\\b"),
        Arguments.of("a\bb", "a\\bb"),
        Arguments.of("\f", "\\f"),
        Arguments.of("a\fb", "a\\fb"),
        Arguments.of("\n", "\\n"),
        Arguments.of("a\nb", "a\\nb"),
        Arguments.of("\r", "\\r"),
        Arguments.of("a\rb", "a\\rb"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"\uD83D\uDE00", "prefix-\uD834\uDD1E-suffix"})
  public void testQuoteForCelStringPreservesValidSurrogatePairs(String input) {
    assertThat(GcpCredentialsStorageIntegration.escapeCelLiteral(input)).isEqualTo(input);
  }

  @ParameterizedTest
  @MethodSource("unpairedSurrogateCases")
  public void testQuoteForCelStringRejectsUnpairedSurrogates(String input) {
    Assertions.assertThatThrownBy(() -> GcpCredentialsStorageIntegration.escapeCelLiteral(input))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Unsupported unpaired surrogate");
  }

  private static Stream<String> unpairedSurrogateCases() {
    return Stream.of(
        String.valueOf((char) 0xD83D),
        String.valueOf((char) 0xDE00),
        new String(new char[] {(char) 0xD83D, 'a'}),
        new String(new char[] {'a', (char) 0xDE00}));
  }

  @ParameterizedTest
  @ValueSource(ints = {0x0000, 0x0001, 0x0007, 0x000B, 0x001F, 0x007F})
  public void testQuoteForCelStringRejectsUnsupportedControlCharacters(int codePoint) {
    String input = "a" + (char) codePoint + "b";

    Assertions.assertThatThrownBy(() -> GcpCredentialsStorageIntegration.escapeCelLiteral(input))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Unsupported control character");
  }

  @Test
  public void testGenerateAccessBoundaryRejectsUnsupportedCelLiteralCharacters() {
    Assertions.assertThatThrownBy(() ->
            GcpCredentialsStorageIntegration.generateAccessBoundaryRules(
                Set.of("gs://bucket1/a\u001fb"), Set.of("gs://bucket1/a\u001fb"), Set.of()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Unsupported control character");
  }

  @Test
  public void testGenerateAccessBoundaryPreservesLiteralQuestionMarksInPath() {
    CredentialAccessBoundary credentialAccessBoundary =
        GcpCredentialsStorageIntegration.generateAccessBoundaryRules(
            Set.of("gs://bucket1/path/to/data?with?question"),
            Set.of("gs://bucket1/path/to/data?with?question"),
            Set.of());

    JsonNode parsedRules = MAPPER.convertValue(credentialAccessBoundary, JsonNode.class);

    assertThat(
            parsedRules
                .path("accessBoundaryRules")
                .get(0)
                .path("availabilityCondition")
                .path("expression")
                .asString())
        .contains("projects/_/buckets/bucket1/objects/path/to/data?with?question")
        .contains("path/to/data?with?question");
  }

  @Test
  public void testRefreshCredentialsEndpointIsReturned() throws IOException {
    Assumptions.assumeThat(gcsServiceKeyJsonFileLocation)
        .describedAs("Environment variable GOOGLE_APPLICATION_CREDENTIALS not exits")
        .isNotNull()
        .isNotEmpty();

    StorageAccessConfig storageAccessConfig =
        subscopedCredsForOperations(
            List.of("gs://bucket1/path/to/data"), List.of("gs://bucket1/path/to/data"), true);
    assertThat(storageAccessConfig.get(StorageAccessProperty.GCS_REFRESH_CREDENTIALS_ENDPOINT))
        .isEqualTo(REFRESH_ENDPOINT);
  }

  @ParameterizedTest
  @CsvSource({",3600", "900,900", "3600,3600", "7200,3600"})
  public void testImpersonation(String configuredSeconds, int expectedSeconds) throws IOException {
    RealmConfig realmConfig =
        configuredSeconds == null
            ? EMPTY_REALM_CONFIG
            : configWith(Map.of("STORAGE_CREDENTIAL_DURATION_SECONDS", configuredSeconds));
    Date downscopedExpiration = Date.from(Instant.now().plusSeconds(300));
    String serviceAccount = "test-sa@project.iam.gserviceaccount.com";
    GcpStorageConfigurationInfo config =
        GcpStorageConfigurationInfo.builder()
            .addAllAllowedLocations(List.of("gs://bucket/path"))
            .gcpServiceAccount(serviceAccount)
            .build();

    IamCredentialsClient mockIamClient = Mockito.mock(IamCredentialsClient.class);
    GenerateAccessTokenResponse mockResponse =
        GenerateAccessTokenResponse.newBuilder()
            .setAccessToken("impersonated-token")
            .setExpireTime(
                Timestamp.newBuilder().setSeconds(System.currentTimeMillis() / 1000 + 3600).build())
            .build();
    Mockito.when(mockIamClient.generateAccessToken(Mockito.any(GenerateAccessTokenRequest.class)))
        .thenReturn(mockResponse);

    GoogleCredentials mockCreds = Mockito.mock(GoogleCredentials.class);
    Mockito.when(mockCreds.createScoped(Mockito.any(String.class))).thenReturn(mockCreds);
    GcpCredentialOps testOps = Mockito.mock(GcpCredentialOps.class);
    Mockito.when(testOps.createIamCredentialsClient(mockCreds)).thenReturn(mockIamClient);
    Mockito.when(testOps.refreshAccessToken(Mockito.any()))
        .thenReturn(new AccessToken("downscoped-token", downscopedExpiration));
    GcpCredentialsStorageIntegration integration =
        new GcpCredentialsStorageIntegration(
            mockCreds,
            ServiceOptions.getFromServiceLoader(HttpTransportFactory.class, NetHttpTransport::new),
            config,
            realmConfig,
            testOps);

    StorageAccessConfig accessConfig =
        integration.getStorageAccessConfig(
            toGrants(
                Set.of("gs://bucket/path"), Set.of("gs://bucket/path"), Set.of("gs://bucket/path")),
            Optional.empty(),
            CredentialVendingContext.empty());

    ArgumentCaptor<GenerateAccessTokenRequest> request =
        ArgumentCaptor.forClass(GenerateAccessTokenRequest.class);
    Mockito.verify(mockIamClient).generateAccessToken(request.capture());
    assertThat(request.getValue().getName())
        .isEqualTo(GcpCredentialsStorageIntegration.SERVICE_ACCOUNT_PREFIX + serviceAccount);
    assertThat(request.getValue().getScopeList())
        .contains(GcpCredentialsStorageIntegration.IMPERSONATION_SCOPE);
    assertThat(request.getValue().getLifetime().getSeconds()).isEqualTo(expectedSeconds);
    assertThat(accessConfig.get(StorageAccessProperty.GCS_ACCESS_TOKEN_EXPIRES_AT_MS))
        .isEqualTo(Long.toString(downscopedExpiration.getTime()));
  }

  @Test
  void testCredentialDurationWithoutServiceAccount() throws IOException {
    GoogleCredentials source = Mockito.mock(GoogleCredentials.class);
    Mockito.when(source.createScoped(Mockito.any(String.class))).thenReturn(source);
    Mockito.when(source.getUniverseDomain()).thenReturn(GOOGLE_DEFAULT_UNIVERSE);
    GcpCredentialOps ops = Mockito.mock(GcpCredentialOps.class);
    Mockito.when(ops.refreshAccessToken(Mockito.any()))
        .thenReturn(new AccessToken("downscoped-token", Date.from(Instant.now().plusSeconds(600))));
    GcpCredentialsStorageIntegration integration =
        new GcpCredentialsStorageIntegration(
            source,
            NetHttpTransport::new,
            GcpStorageConfigurationInfo.builder().addAllowedLocations("gs://bucket/path").build(),
            configWith(Map.of("STORAGE_CREDENTIAL_DURATION_SECONDS", "900")),
            ops);

    StorageAccessConfig accessConfig =
        integration.getStorageAccessConfig(
            toGrants(Set.of("gs://bucket/path"), Set.of(), Set.of()),
            Optional.empty(),
            CredentialVendingContext.empty());

    Mockito.verify(ops, Mockito.never()).createIamCredentialsClient(Mockito.any());
    assertThat(accessConfig.get(StorageAccessProperty.GCS_ACCESS_TOKEN))
        .isEqualTo("downscoped-token");
  }

  @Test
  void testDownscopingFailureIsLoggedAndDropsCause() throws IOException {
    GoogleCredentials source = Mockito.mock(GoogleCredentials.class);
    Mockito.when(source.createScoped(Mockito.any(String.class))).thenReturn(source);
    Mockito.when(source.getUniverseDomain()).thenReturn(GOOGLE_DEFAULT_UNIVERSE);
    IOException downscopingFailure =
        new IOException(
            "Error getting access token",
            new HttpResponseException.Builder(400, "Bad Request", new HttpHeaders()).build());
    GcpCredentialOps ops = Mockito.mock(GcpCredentialOps.class);
    Mockito.when(ops.refreshAccessToken(Mockito.any())).thenThrow(downscopingFailure);
    GcpCredentialsStorageIntegration integration =
        new GcpCredentialsStorageIntegration(
            source,
            NetHttpTransport::new,
            GcpStorageConfigurationInfo.builder().addAllowedLocations("gs://bucket/path").build(),
            EMPTY_REALM_CONFIG,
            ops);

    try (LogCapture logs = new LogCapture()) {
      assertThatThrownBy(() ->
              integration.getStorageAccessConfig(
                  toGrants(Set.of("gs://bucket/path"), Set.of(), Set.of()),
                  Optional.empty(),
                  CredentialVendingContext.empty()))
          .isExactlyInstanceOf(RuntimeException.class)
          .hasMessage("Unable to fetch access credentials")
          .hasNoCause();
      assertThat(logs.events())
          .filteredOn(event -> event.getLevel() == Level.ERROR)
          .singleElement()
          .satisfies(event ->
              assertThat(((ThrowableProxy) event.getThrowableProxy()).getThrowable())
                  .isSameAs(downscopingFailure));
    }
  }

  @Test
  void testServerLoginFailureIsLoggedAndDropsCause() throws IOException {
    GoogleCredentials source = Mockito.mock(GoogleCredentials.class);
    Mockito.when(source.createScoped(Mockito.any(String.class))).thenReturn(source);
    HttpResponseException tokenEndpointError =
        new HttpResponseException.Builder(400, "Bad Request", new HttpHeaders())
            .setContent("invalid_grant")
            .build();
    IOException loginFailure =
        new IOException("Error getting access token for service account", tokenEndpointError);
    Mockito.doThrow(loginFailure).when(source).refresh();
    GcpCredentialsStorageIntegration integration =
        new GcpCredentialsStorageIntegration(
            source,
            NetHttpTransport::new,
            GcpStorageConfigurationInfo.builder().addAllowedLocations("gs://bucket/path").build(),
            EMPTY_REALM_CONFIG,
            Mockito.mock(GcpCredentialOps.class));

    try (LogCapture logs = new LogCapture()) {
      // With the cause, IcebergExceptionMapper would answer with the token endpoint's status.
      assertThatThrownBy(() ->
              integration.getStorageAccessConfig(
                  toGrants(Set.of("gs://bucket/path"), Set.of(), Set.of()),
                  Optional.empty(),
                  CredentialVendingContext.empty()))
          .isExactlyInstanceOf(RuntimeException.class)
          .hasMessage("Unable to refresh GCP credentials")
          .hasNoCause();
      assertThat(logs.events())
          .filteredOn(event -> event.getLevel() == Level.ERROR)
          .singleElement()
          .satisfies(event ->
              assertThat(((ThrowableProxy) event.getThrowableProxy()).getThrowable())
                  .isSameAs(loginFailure));
    }
  }

  @Test
  void testImpersonationFailureIsLoggedAndKeepsCause() throws IOException {
    GcpStorageConfigurationInfo config =
        GcpStorageConfigurationInfo.builder()
            .addAllAllowedLocations(List.of("gs://bucket/path"))
            .gcpServiceAccount("test-sa@project.iam.gserviceaccount.com")
            .build();
    ApiException permissionDenied =
        ApiExceptionFactory.createException(
            "Permission 'iam.serviceAccounts.getAccessToken' denied",
            null,
            GrpcStatusCode.of(Status.Code.PERMISSION_DENIED),
            false);
    IamCredentialsClient mockIamClient = Mockito.mock(IamCredentialsClient.class);
    Mockito.when(mockIamClient.generateAccessToken(Mockito.any(GenerateAccessTokenRequest.class)))
        .thenThrow(permissionDenied);
    GoogleCredentials mockCreds = Mockito.mock(GoogleCredentials.class);
    Mockito.when(mockCreds.createScoped(Mockito.any(String.class))).thenReturn(mockCreds);
    GcpCredentialOps ops = Mockito.mock(GcpCredentialOps.class);
    Mockito.when(ops.createIamCredentialsClient(mockCreds)).thenReturn(mockIamClient);
    GcpCredentialsStorageIntegration integration =
        new GcpCredentialsStorageIntegration(
            mockCreds, NetHttpTransport::new, config, EMPTY_REALM_CONFIG, ops);

    try (LogCapture logs = new LogCapture()) {
      assertThatThrownBy(() ->
              integration.getStorageAccessConfig(
                  toGrants(Set.of("gs://bucket/path"), Set.of(), Set.of()),
                  Optional.empty(),
                  CredentialVendingContext.empty()))
          .hasMessage("Unable to impersonate the configured GCP service account")
          .cause()
          .isSameAs(permissionDenied);
      assertThat(logs.events())
          .filteredOn(event -> event.getLevel() == Level.ERROR)
          .singleElement()
          .satisfies(event -> {
            assertThat(event.getFormattedMessage())
                .contains("test-sa@project.iam.gserviceaccount.com");
            assertThat(((ThrowableProxy) event.getThrowableProxy()).getThrowable())
                .isSameAs(permissionDenied);
          });
    }
  }

  @Test
  public void testGenerateAccessBoundaryNormalizesTrailingSlashConsistently() {
    CredentialAccessBoundary noSlash =
        GcpCredentialsStorageIntegration.generateAccessBoundaryRules(
            Set.of("gs://bucket1/data"), Set.of("gs://bucket1/data"), Set.of("gs://bucket1/data"));
    CredentialAccessBoundary withSlash =
        GcpCredentialsStorageIntegration.generateAccessBoundaryRules(
            Set.of("gs://bucket1/data/"),
            Set.of("gs://bucket1/data/"),
            Set.of("gs://bucket1/data/"));

    ObjectMapper mapper = JsonMapper.builder().build();
    assertThat(mapper.convertValue(noSlash, JsonNode.class))
        .isEqualTo(mapper.convertValue(withSlash, JsonNode.class));
  }

  @Test
  public void testGenerateAccessBoundaryHandlesBucketRootLocationWithoutTrailingSlash() {
    // A bucket-root location (e.g. a table `location` or `write.data.path` of "gs://bucket")
    // parses to an empty raw path; it must not throw and should match the trailing-slash form.
    CredentialAccessBoundary bareBucket =
        GcpCredentialsStorageIntegration.generateAccessBoundaryRules(
            Set.of("gs://bucket1"), Set.of("gs://bucket1"), Set.of("gs://bucket1"));
    CredentialAccessBoundary bucketWithSlash =
        GcpCredentialsStorageIntegration.generateAccessBoundaryRules(
            Set.of("gs://bucket1/"), Set.of("gs://bucket1/"), Set.of("gs://bucket1/"));

    ObjectMapper mapper = JsonMapper.builder().build();
    assertThat(mapper.convertValue(bareBucket, JsonNode.class))
        .isEqualTo(mapper.convertValue(bucketWithSlash, JsonNode.class));

    // A bucket-root grant must authorize every object in the bucket: the prefix is the bare
    // "objects/" (and an empty list prefix), not "objects//", which matches no object name.
    JsonNode parsedRules = mapper.convertValue(bareBucket, JsonNode.class);
    assertThat(expressionAt(parsedRules, 0))
        .isEqualTo(
            "resource.name.startsWith('projects/_/buckets/bucket1/objects/')"
                + " || api.getAttribute('storage.googleapis.com/objectListPrefix', '')"
                + ".startsWith('')");
    assertThat(expressionAt(parsedRules, 1))
        .isEqualTo("resource.name.startsWith('projects/_/buckets/bucket1/objects/')");
  }

  @Test
  public void testGenerateAccessBoundaryAppendsTrailingSlashToGuardAgainstSiblingAccess() {
    CredentialAccessBoundary credentialAccessBoundary =
        GcpCredentialsStorageIntegration.generateAccessBoundaryRules(
            Set.of("gs://bucket1/data"), Set.of("gs://bucket1/data"), Set.of("gs://bucket1/data"));

    ObjectMapper mapper = JsonMapper.builder().build();
    JsonNode parsedRules = mapper.convertValue(credentialAccessBoundary, JsonNode.class);

    assertThat(expressionAt(parsedRules, 0))
        .isEqualTo(
            "resource.name.startsWith('projects/_/buckets/bucket1/objects/data/')"
                + " || api.getAttribute('storage.googleapis.com/objectListPrefix', '')"
                + ".startsWith('data/')");
    assertThat(expressionAt(parsedRules, 1))
        .isEqualTo("resource.name.startsWith('projects/_/buckets/bucket1/objects/data/')");
  }

  @Test
  public void testGenerateAccessBoundaryWriteRuleCoversHnsFolders() {
    // HNS buckets check storage.folders.* against folders/<path>, not objects/<path>.
    CredentialAccessBoundary credentialAccessBoundary =
        GcpCredentialsStorageIntegration.generateAccessBoundaryRules(
            Set.of("gs://bucket1/data"), Set.of(), Set.of("gs://bucket1/data"), true);

    ObjectMapper mapper = JsonMapper.builder().build();
    JsonNode parsedRules = mapper.convertValue(credentialAccessBoundary, JsonNode.class);

    assertThat(expressionAt(parsedRules, 0))
        .isEqualTo("resource.name.startsWith('projects/_/buckets/bucket1/objects/data/')");
    assertThat(expressionAt(parsedRules, 1))
        .isEqualTo(
            "resource.name.startsWith('projects/_/buckets/bucket1/objects/data/')"
                + " || resource.name.startsWith('projects/_/buckets/bucket1/folders/data/')");
  }

  @Test
  public void testGenerateAccessBoundaryHasNoRuleForParentFolders() {
    // Missing parent folders are created by Polaris before vending. A folders.create grant on them
    // would also authorize renaming a folder from one write location into a missing parent of
    // another, so the boundary covers folders only inside the write locations.
    CredentialAccessBoundary credentialAccessBoundary =
        GcpCredentialsStorageIntegration.generateAccessBoundaryRules(
            Set.of(), Set.of(), Set.of("gs://bucket1/warehouse/ns/table1"), true);

    JsonNode parsedRules = MAPPER.convertValue(credentialAccessBoundary, JsonNode.class);

    assertThat(parsedRules.path("accessBoundaryRules")).hasSize(1);
    assertThat(expressionOf(parsedRules, "bucket1", "inRole:roles/storage.legacyBucketWriter"))
        .isEqualTo(
            "resource.name.startsWith('projects/_/buckets/bucket1/objects/warehouse/ns/table1/')"
                + " || resource.name.startsWith('projects/_/buckets/bucket1/folders/warehouse/ns/table1/')");
  }

  @Test
  public void testGenerateAccessBoundaryWriteRuleCoversFoldersOfEachWriteLocation() {
    CredentialAccessBoundary credentialAccessBoundary =
        GcpCredentialsStorageIntegration.generateAccessBoundaryRules(
            Set.of(),
            Set.of(),
            Set.of("gs://bucket1/warehouse/t1", "gs://bucket1/warehouse/t2"),
            true);

    JsonNode parsedRules = MAPPER.convertValue(credentialAccessBoundary, JsonNode.class);

    assertThat(parsedRules.path("accessBoundaryRules")).hasSize(1);
    assertThat(
            expressionOf(parsedRules, "bucket1", "inRole:roles/storage.legacyBucketWriter")
                .split(" \\|\\| "))
        .containsExactlyInAnyOrder(
            "resource.name.startsWith('projects/_/buckets/bucket1/objects/warehouse/t1/')",
            "resource.name.startsWith('projects/_/buckets/bucket1/folders/warehouse/t1/')",
            "resource.name.startsWith('projects/_/buckets/bucket1/objects/warehouse/t2/')",
            "resource.name.startsWith('projects/_/buckets/bucket1/folders/warehouse/t2/')");
  }

  @Test
  public void testGenerateAccessBoundaryEscapesCelLiteralCharactersInFolderExpressions() {
    CredentialAccessBoundary credentialAccessBoundary =
        GcpCredentialsStorageIntegration.generateAccessBoundaryRules(
            Set.of(), Set.of(), Set.of("gs://bucket1/a'b/c\"d"), true);

    JsonNode parsedRules = MAPPER.convertValue(credentialAccessBoundary, JsonNode.class);

    assertThat(expressionOf(parsedRules, "bucket1", "inRole:roles/storage.legacyBucketWriter"))
        .isEqualTo(
            "resource.name.startsWith('projects/_/buckets/bucket1/objects/a\\'b/c\\\"d/')"
                + " || resource.name.startsWith('projects/_/buckets/bucket1/folders/a\\'b/c\\\"d/')");
  }

  @Test
  public void testGenerateAccessBoundaryWriteRulesForCustomNamespaceLocations() {
    // With ALLOW_NAMESPACE_CUSTOM_LOCATION a namespace (and its tables) can live at an arbitrary
    // path, possibly in another bucket than the catalog base (e.g. a table under
    // gs://bucket2/custom/ns/ whose catalog base is gs://bucket1/warehouse/). The rules are derived
    // only from the table's own write locations, so each bucket gets its own write rule.
    CredentialAccessBoundary credentialAccessBoundary =
        GcpCredentialsStorageIntegration.generateAccessBoundaryRules(
            Set.of(),
            Set.of(),
            Set.of("gs://bucket2/custom/ns/t1", "gs://bucket1/warehouse/data/t1"),
            true);

    JsonNode parsedRules = MAPPER.convertValue(credentialAccessBoundary, JsonNode.class);

    assertThat(parsedRules.path("accessBoundaryRules")).hasSize(2);
    assertThat(expressionOf(parsedRules, "bucket2", "inRole:roles/storage.legacyBucketWriter"))
        .isEqualTo(
            "resource.name.startsWith('projects/_/buckets/bucket2/objects/custom/ns/t1/')"
                + " || resource.name.startsWith('projects/_/buckets/bucket2/folders/custom/ns/t1/')");
    assertThat(expressionOf(parsedRules, "bucket1", "inRole:roles/storage.legacyBucketWriter"))
        .isEqualTo(
            "resource.name.startsWith('projects/_/buckets/bucket1/objects/warehouse/data/t1/')"
                + " || resource.name.startsWith("
                + "'projects/_/buckets/bucket1/folders/warehouse/data/t1/')");
  }

  @ParameterizedTest
  @ValueSource(strings = {"gs://bucket1", "gs://bucket1/"})
  public void testGenerateAccessBoundaryFolderClauseForBucketRoot(String location) {
    // A bucket-root write location covers every folder: the prefix is the bare "folders/", never
    // "folders//", which matches no folder name.
    CredentialAccessBoundary credentialAccessBoundary =
        GcpCredentialsStorageIntegration.generateAccessBoundaryRules(
            Set.of(), Set.of(), Set.of(location), true);

    JsonNode parsedRules = MAPPER.convertValue(credentialAccessBoundary, JsonNode.class);

    assertThat(expressionOf(parsedRules, "bucket1", "inRole:roles/storage.legacyBucketWriter"))
        .isEqualTo(
            "resource.name.startsWith('projects/_/buckets/bucket1/objects/')"
                + " || resource.name.startsWith('projects/_/buckets/bucket1/folders/')")
        .doesNotContain("folders//");
  }

  @Test
  public void testGenerateAccessBoundaryWithoutFoldersMatchesDefault() {
    // With HNS support off the boundary is the one the 3-argument method builds, with no folder
    // clause.
    Set<String> read = Set.of("gs://bucket1/a/b", "gs://bucket2/c");
    Set<String> list = Set.of("gs://bucket1/a/b");
    Set<String> write = Set.of("gs://bucket1/a/b", "gs://bucket2/c");
    CredentialAccessBoundary withoutFolders =
        GcpCredentialsStorageIntegration.generateAccessBoundaryRules(read, list, write, false);

    assertThat(MAPPER.convertValue(withoutFolders, JsonNode.class))
        .isEqualTo(
            MAPPER.convertValue(
                GcpCredentialsStorageIntegration.generateAccessBoundaryRules(read, list, write),
                JsonNode.class));
    assertThat(MAPPER.convertValue(withoutFolders, JsonNode.class).toString())
        .doesNotContain("/folders/");
  }

  private static Stream<Arguments> parentFolderCases() {
    return Stream.of(
        Arguments.of(Set.of("gs://b1/ns/tbl"), Map.of("b1", Set.of("ns/"))),
        Arguments.of(Set.of("gs://b1/a/b/c/tbl/"), Map.of("b1", Set.of("a/b/c/"))),
        // Bucket-root and single-segment locations have no parent folder.
        Arguments.of(Set.of("gs://b1/tbl"), Map.of()),
        Arguments.of(Set.of("gs://b1"), Map.of()),
        Arguments.of(Set.of("gs://b1/"), Map.of()),
        // A parent that a deeper parent's recursive creation also creates is dropped.
        Arguments.of(
            Set.of("gs://b1/wh/ns/t1", "gs://b1/wh/ns/t1/data/x"),
            Map.of("b1", Set.of("wh/ns/t1/data/"))),
        // Two write locations in different subtrees of one bucket: both parent chains.
        Arguments.of(
            Set.of("gs://b1/wh/ns/tbl", "gs://b1/wh2/d1/d2/data"),
            Map.of("b1", Set.of("wh/ns/", "wh2/d1/d2/"))),
        // A shared ancestor is dropped while each of its subtrees keeps its own parent.
        Arguments.of(
            Set.of("gs://b1/a/t", "gs://b1/a/b/t", "gs://b1/a/c/t"),
            Map.of("b1", Set.of("a/b/", "a/c/"))),
        // Sibling folders that only share a string prefix are not ancestors of each other.
        Arguments.of(
            Set.of("gs://b1/a/b/t", "gs://b1/a/b-x/t", "gs://b1/a/bc/t"),
            Map.of("b1", Set.of("a/b/", "a/b-x/", "a/bc/"))),
        Arguments.of(
            Set.of("gs://b1/x/t", "gs://b2/y/z/t"),
            Map.of("b1", Set.of("x/"), "b2", Set.of("y/z/"))),
        // Consecutive slashes are kept as they are.
        Arguments.of(Set.of("gs://b1/a//t"), Map.of("b1", Set.of("a//"))),
        Arguments.of(Set.of("gs://b1/a//b//t"), Map.of("b1", Set.of("a//b//"))),
        // A parent with "//" is dropped under its deeper parent, and is not confused with "a/b/".
        Arguments.of(
            Set.of("gs://b1/a//b/t", "gs://b1/a//b/c/t", "gs://b1/a/b/t"),
            Map.of("b1", Set.of("a//b/c/", "a/b/"))),
        // "a//" is a folder under "a/", so creating it recursively also creates "a/".
        Arguments.of(Set.of("gs://b1/a/t", "gs://b1/a//t"), Map.of("b1", Set.of("a//"))));
  }

  @ParameterizedTest
  @MethodSource("parentFolderCases")
  public void testParentFoldersToCreate(
      Set<String> writeLocations, Map<String, Set<String>> expected) {
    assertThat(GcpCredentialsStorageIntegration.parentFoldersToCreate(writeLocations))
        .isEqualTo(expected);
  }

  /** Vends with a fake transport that answers the folder requests with {@code statuses}. */
  private List<String> vendAndRecordFolderRequests(
      Set<String> readLocations, Set<String> writeLocations, int... statuses) {
    List<String> requests = new ArrayList<>();
    vend(
        toGrants(readLocations, Set.of(), writeLocations),
        FOLDER_CREATION_ENABLED,
        folderTransport(requests, statuses));
    return requests;
  }

  /**
   * A transport factory whose requests are recorded in {@code requests} as "method url body
   * authorization" and answered with {@code statuses} in turn, repeating the last one; a negative
   * status throws an {@link IOException} instead. The timeouts of each attempt are recorded in
   * {@link #folderTimeouts}.
   */
  private HttpTransportFactory folderTransport(List<String> requests, int... statuses) {
    return slowFolderTransport(requests, 0, statuses);
  }

  /**
   * Like {@link #folderTransport}, but each request takes {@code millisPerRequest} of fake time.
   */
  private HttpTransportFactory slowFolderTransport(
      List<String> requests, long millisPerRequest, int... statuses) {
    MockHttpTransport transport =
        new MockHttpTransport() {
          @Override
          public LowLevelHttpRequest buildRequest(String method, String url) {
            return new MockLowLevelHttpRequest(url) {
              @Override
              public void setTimeout(int connectTimeout, int readTimeout) {
                folderTimeouts.add(connectTimeout + "/" + readTimeout);
              }

              @Override
              public LowLevelHttpResponse execute() throws IOException {
                requests.add(
                    method
                        + " "
                        + url
                        + " "
                        + getContentAsString()
                        + " "
                        + getHeaderValues("Authorization"));
                folderNanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(millisPerRequest));
                int status = statuses[Math.min(requests.size(), statuses.length) - 1];
                if (status < 0) {
                  throw new IOException("connection refused");
                }
                return new MockLowLevelHttpResponse().setStatusCode(status);
              }
            };
          }
        };
    return () -> transport;
  }

  /**
   * Vends {@code grants} with service account impersonation and a stubbed downscoping call, and
   * returns the access boundary the token was downscoped with.
   */
  private CredentialAccessBoundary vend(
      List<LocationGrant> grants, RealmConfig realmConfig, HttpTransportFactory transportFactory) {
    return vend(GCS_CONFIG, grants, realmConfig, transportFactory);
  }

  private CredentialAccessBoundary vend(
      GcpStorageConfigurationInfo storageConfig,
      List<LocationGrant> grants,
      RealmConfig realmConfig,
      HttpTransportFactory transportFactory) {
    AtomicReference<CredentialAccessBoundary> boundary = new AtomicReference<>();
    StorageAccessConfig accessConfig =
        withFakeTime(
                new GcpCredentialsStorageIntegration(
                    sourceCredentials(),
                    transportFactory,
                    storageConfig,
                    realmConfig,
                    credentialOps(boundary, new Date())))
            .getStorageAccessConfig(grants, Optional.empty(), CredentialVendingContext.empty());
    assertThat(accessConfig.get(StorageAccessProperty.GCS_ACCESS_TOKEN))
        .isEqualTo("downscoped-token");
    return boundary.get();
  }

  private static final GcpStorageConfigurationInfo GCS_CONFIG =
      GcpStorageConfigurationInfo.builder()
          .addAllAllowedLocations(List.of("gs://bucket/"))
          .gcpServiceAccount("test-sa@project.iam.gserviceaccount.com")
          .build();

  private static GoogleCredentials sourceCredentials() {
    GoogleCredentials sourceCredentials = Mockito.mock(GoogleCredentials.class);
    Mockito.when(sourceCredentials.createScoped(Mockito.any(String.class)))
        .thenReturn(sourceCredentials);
    try {
      // Downscoping checks it when there is no gcpServiceAccount to impersonate.
      Mockito.when(sourceCredentials.getUniverseDomain()).thenReturn(GOOGLE_DEFAULT_UNIVERSE);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return sourceCredentials;
  }

  /**
   * Credential operations that impersonate through a stubbed IAM client and return a {@code
   * downscoped-token} expiring at {@code tokenExpiry}, recording the access boundary in {@code
   * boundary}.
   */
  private static GcpCredentialOps credentialOps(
      AtomicReference<CredentialAccessBoundary> boundary, Date tokenExpiry) {
    IamCredentialsClient iamClient = Mockito.mock(IamCredentialsClient.class);
    Mockito.when(iamClient.generateAccessToken(Mockito.any(GenerateAccessTokenRequest.class)))
        .thenReturn(
            GenerateAccessTokenResponse.newBuilder()
                .setAccessToken("impersonated-token")
                .setExpireTime(
                    Timestamp.newBuilder()
                        .setSeconds(System.currentTimeMillis() / 1000 + 3600)
                        .build())
                .build());
    return new GcpCredentialOps() {
      @Override
      public IamCredentialsClient createIamCredentialsClient(GoogleCredentials credentials) {
        return iamClient;
      }

      @Override
      public AccessToken refreshAccessToken(DownscopedCredentials credentials) {
        boundary.set(credentials.getCredentialAccessBoundary());
        return new AccessToken("downscoped-token", tokenExpiry);
      }
    };
  }

  private static final String L = "gs://bucket/ns/tbl";

  /** Builds the cache key for a single grant of {@code actions} on {@link #L}. */
  private GcpStorageCredentialCacheKey keyFor(
      boolean folderCreationEnabled, Set<PolarisStorageActions> actions) {
    return (GcpStorageCredentialCacheKey)
        withFakeTime(
                new GcpCredentialsStorageIntegration(
                    sourceCredentials(),
                    folderTransport(new ArrayList<>(), 200),
                    GCS_CONFIG,
                    configWith(
                        Map.of(
                            "GCS_HNS_PARENT_FOLDER_CREATION_ENABLED",
                            String.valueOf(folderCreationEnabled))),
                    credentialOps(new AtomicReference<>(), new Date())))
            .buildCacheKey(
                List.of(new LocationGrant(Set.of(L), actions)), CredentialVendingContext.empty());
  }

  @Test
  public void testCreateParentFoldersInCacheKeyFollowsFlag() {
    Set<PolarisStorageActions> all = Set.of(PolarisStorageActions.ALL);
    Set<PolarisStorageActions> writer =
        Set.of(PolarisStorageActions.READ, PolarisStorageActions.LIST, PolarisStorageActions.WRITE);
    Set<PolarisStorageActions> deleteOnly =
        Set.of(
            PolarisStorageActions.READ, PolarisStorageActions.LIST, PolarisStorageActions.DELETE);

    // Whatever the flag, ALL, writer and delete-only grants share one key: folder creation does not
    // depend on the grant.
    for (boolean enabled : List.of(false, true)) {
      GcpStorageCredentialCacheKey writerKey = keyFor(enabled, writer);
      assertThat(writerKey.createParentFolders()).isEqualTo(enabled);
      for (GcpStorageCredentialCacheKey key :
          List.of(keyFor(enabled, all), keyFor(enabled, deleteOnly))) {
        assertThat(key).isEqualTo(writerKey).hasSameHashCodeAs(writerKey);
        assertThat(key.allowedWriteLocations()).containsExactly(L);
      }
    }

    // The flag is part of key identity.
    assertThat(keyFor(false, writer)).isNotEqualTo(keyFor(true, writer));
  }

  @Test
  public void testComputeCreatesFoldersFromKeyWhenFlagIsUnset() {
    // The flag is unset in EMPTY_REALM_CONFIG; compute() follows the key's createParentFolders()
    // alone.
    List<String> requests = new ArrayList<>();
    GcpCredentialsStorageIntegration.compute(
        GcpStorageCredentialCacheKey.of(
            "test-realm",
            GCS_CONFIG,
            Set.of(L),
            Set.of(L),
            Set.of(L),
            true,
            Optional.empty(),
            sourceCredentials(),
            folderTransport(requests, 200),
            EMPTY_REALM_CONFIG,
            credentialOps(new AtomicReference<>(), new Date()),
            Optional.empty(),
            folderRetrySleeper,
            folderClock));
    assertThat(requests)
        .containsExactly(
            "POST https://storage.googleapis.com/storage/v1/b/bucket/folders?recursive=true"
                + " {\"name\":\"ns/\"} [Bearer impersonated-token]");
  }

  @Test
  public void testWriteVendCreatesParentFolders() {
    assertThat(vendAndRecordFolderRequests(Set.of(), Set.of("gs://bucket/ns/tbl"), 200))
        .containsExactly(
            "POST https://storage.googleapis.com/storage/v1/b/bucket/folders?recursive=true"
                + " {\"name\":\"ns/\"} [Bearer impersonated-token]");
  }

  @Test
  public void testParentFolderCreationIsOffByDefault() {
    List<String> requests = new ArrayList<>();
    vend(
        toGrants(Set.of(), Set.of(), Set.of("gs://bucket/ns/tbl")),
        EMPTY_REALM_CONFIG,
        folderTransport(requests, 200));
    assertThat(requests).isEmpty();
  }

  @Test
  public void testParentFolderCreationCanBeDisabled() {
    List<String> requests = new ArrayList<>();
    vend(
        toGrants(Set.of(), Set.of(), Set.of("gs://bucket/ns/tbl")),
        configWith(Map.of("GCS_HNS_PARENT_FOLDER_CREATION_ENABLED", "false")),
        folderTransport(requests, 200));
    assertThat(requests).isEmpty();
  }

  @Test
  public void testFolderClientFailureDoesNotFailTheVend() {
    HttpTransportFactory failingFactory =
        () -> {
          throw new IllegalStateException("no transport");
        };
    try (LogCapture logs = new LogCapture()) {
      // vend() asserts that the token is still returned.
      vend(
          toGrants(Set.of(), Set.of(), Set.of("gs://bucket/ns/tbl")),
          FOLDER_CREATION_ENABLED,
          failingFactory);
      assertThat(logs.events())
          .filteredOn(event -> event.getLevel() == Level.WARN)
          .singleElement()
          .satisfies(event -> assertThat(event.getFormattedMessage()).contains("ns/", "bucket"));
    }
  }

  @Test
  public void testDeleteWithoutWriteCreatesFoldersLikeAll() {
    // Parent folders are created for every write location, whoever the caller is: a DELETE grant
    // without WRITE creates them like an ALL grant and gets the same access boundary.
    String location = "gs://bucket/ns/tbl";
    List<String> deleteOnlyRequests = new ArrayList<>();
    CredentialAccessBoundary deleteOnlyBoundary =
        vend(
            List.of(
                new LocationGrant(
                    Set.of(location),
                    Set.of(
                        PolarisStorageActions.READ,
                        PolarisStorageActions.LIST,
                        PolarisStorageActions.DELETE))),
            FOLDER_CREATION_ENABLED,
            folderTransport(deleteOnlyRequests, 200));
    List<String> allRequests = new ArrayList<>();
    CredentialAccessBoundary allBoundary =
        vend(
            List.of(new LocationGrant(Set.of(location), Set.of(PolarisStorageActions.ALL))),
            FOLDER_CREATION_ENABLED,
            folderTransport(allRequests, 200));

    assertThat(deleteOnlyRequests).hasSize(1).isEqualTo(allRequests);
    assertThat(MAPPER.convertValue(deleteOnlyBoundary, JsonNode.class))
        .isEqualTo(MAPPER.convertValue(allBoundary, JsonNode.class));
  }

  @Test
  public void testReadOnlyVendCreatesNoFolders() {
    assertThat(vendAndRecordFolderRequests(Set.of("gs://bucket/ns/tbl"), Set.of(), 200)).isEmpty();
  }

  @ParameterizedTest
  @CsvSource({"400, 1, 0", "403, 1, 0", "409, 1, 0", "500, 3, 2", "-1, 3, 2"})
  public void testFolderCreationFailureDoesNotFailTheVend(
      int status, int expectedRequests, int expectedSleeps) {
    // 409: already exists, or no hierarchical namespace. 403: missing permission, or no
    // hierarchical namespace. -1: transport failure. Only 5xx, 429 and transport failures are
    // retried. The token is returned in every case.
    assertThat(vendAndRecordFolderRequests(Set.of(), Set.of("gs://bucket/ns/tbl"), status))
        .hasSize(expectedRequests);
    assertThat(folderRetrySleeps).hasSize(expectedSleeps);
  }

  @ParameterizedTest
  @ValueSource(ints = {503, 429, -1})
  public void testTransientFolderCreationFailureIsRetried(int firstStatus) {
    try (LogCapture logs = new LogCapture()) {
      assertThat(
              vendAndRecordFolderRequests(Set.of(), Set.of("gs://bucket/ns/tbl"), firstStatus, 200))
          .hasSize(2);
      assertThat(folderRetrySleeps).hasSize(1);
      assertThat(logs.events()).noneMatch(event -> event.getLevel() == Level.WARN);
    }
  }

  @Test
  public void testPersistentFolderCreationFailureStopsAfterThreeAttempts() {
    try (LogCapture logs = new LogCapture()) {
      assertThat(vendAndRecordFolderRequests(Set.of(), Set.of("gs://bucket/ns/tbl"), 503))
          .hasSize(3);
      assertThat(folderRetrySleeps).containsExactly(500L, 1000L);
      assertThat(logs.events()).filteredOn(event -> event.getLevel() == Level.WARN).hasSize(1);
    }
  }

  @Test
  public void testFolderCreationRefreshesSourceCredentialsOn401() {
    // Without gcpServiceAccount the folder is created with the source credentials, which the
    // credentials adapter refreshes on a 401 before sending the request again.
    GcpStorageConfigurationInfo withoutServiceAccount =
        GcpStorageConfigurationInfo.builder()
            .addAllAllowedLocations(List.of("gs://bucket/"))
            .build();
    List<String> requests = new ArrayList<>();
    try (LogCapture logs = new LogCapture()) {
      vend(
          withoutServiceAccount,
          toGrants(Set.of(), Set.of(), Set.of("gs://bucket/ns/tbl")),
          FOLDER_CREATION_ENABLED,
          folderTransport(requests, 401, 200));
      assertThat(requests).hasSize(2);
      assertThat(logs.events()).noneMatch(event -> event.getLevel() == Level.WARN);
    }
  }

  @Test
  public void testConsecutiveSlashesAreKeptInFolderRequest() {
    assertThat(vendAndRecordFolderRequests(Set.of(), Set.of("gs://bucket/a//b/tbl"), 200))
        .containsExactly(
            "POST https://storage.googleapis.com/storage/v1/b/bucket/folders?recursive=true"
                + " {\"name\":\"a//b/\"} [Bearer impersonated-token]");
  }

  @Test
  public void testPercentEncodedSegmentIsNotDecodedInFolderRequest() {
    // Folder names follow the raw location path, like the access boundary conditions.
    assertThat(vendAndRecordFolderRequests(Set.of(), Set.of("gs://bucket/a%20b/tbl"), 200))
        .containsExactly(
            "POST https://storage.googleapis.com/storage/v1/b/bucket/folders?recursive=true"
                + " {\"name\":\"a%20b/\"} [Bearer impersonated-token]");
  }

  @ParameterizedTest
  @CsvSource({"200, 0", "409, 0", "403, 2", "500, 2", "-1, 2"})
  public void testEveryFailedFolderCreationLogsAWarning(int status, int expectedWarnings) {
    // Two vends against the same bucket: a failure is logged every time, not once per bucket.
    try (LogCapture logs = new LogCapture()) {
      for (int i = 0; i < 2; i++) {
        vendAndRecordFolderRequests(Set.of(), Set.of("gs://bucket/ns/tbl"), status);
      }
      assertThat(logs.events())
          .filteredOn(event -> event.getLevel() == Level.WARN)
          .hasSize(expectedWarnings);
    }
  }

  @Test
  public void testVendedWriteRuleHasFolderClauseOnlyWhenFlagIsOn() {
    List<LocationGrant> grants = toGrants(Set.of(), Set.of(), Set.of("gs://bucket/ns/tbl"));
    String writer = "inRole:roles/storage.legacyBucketWriter";
    String objects = "resource.name.startsWith('projects/_/buckets/bucket/objects/ns/tbl/')";
    String folders = "resource.name.startsWith('projects/_/buckets/bucket/folders/ns/tbl/')";

    CredentialAccessBoundary flagOff =
        vend(grants, EMPTY_REALM_CONFIG, folderTransport(new ArrayList<>(), 200));
    assertThat(expressionOf(MAPPER.convertValue(flagOff, JsonNode.class), "bucket", writer))
        .isEqualTo(objects);

    CredentialAccessBoundary flagOn =
        vend(grants, FOLDER_CREATION_ENABLED, folderTransport(new ArrayList<>(), 200));
    assertThat(expressionOf(MAPPER.convertValue(flagOn, JsonNode.class), "bucket", writer))
        .isEqualTo(objects + " || " + folders);
  }

  @Test
  public void testFoldersLeftAfterTheDeadlineAreSkippedWithOneWarning() {
    GcpStorageConfigurationInfo twoBuckets =
        GcpStorageConfigurationInfo.builder()
            .addAllAllowedLocations(List.of("gs://bucket/", "gs://bucket2/"))
            .gcpServiceAccount("test-sa@project.iam.gserviceaccount.com")
            .build();
    List<String> requests = new ArrayList<>();
    try (LogCapture logs = new LogCapture()) {
      // The first folder, bucket/a/, succeeds but takes the whole deadline. vend() asserts that
      // the token is still returned.
      vend(
          twoBuckets,
          toGrants(
              Set.of(), Set.of(), Set.of("gs://bucket/a/t", "gs://bucket/b/t", "gs://bucket2/c/t")),
          FOLDER_CREATION_ENABLED,
          slowFolderTransport(requests, 10_000, 200));
      assertThat(requests).singleElement().asString().contains("/b/bucket/", "\"a/\"");
      assertThat(logs.events())
          .filteredOn(event -> event.getLevel() == Level.WARN)
          .singleElement()
          .satisfies(event ->
              assertThat(event.getFormattedMessage())
                  .contains("gs://bucket/b/", "gs://bucket2/c/")
                  .doesNotContain("gs://bucket/a/"));
    }
  }

  @Test
  public void testFolderRequestTimeoutsAreCappedByTheTimeLeft() {
    List<String> requests = new ArrayList<>();
    try (LogCapture logs = new LogCapture()) {
      vend(
          toGrants(Set.of(), Set.of(), Set.of("gs://bucket/a/t", "gs://bucket/b/t")),
          FOLDER_CREATION_ENABLED,
          slowFolderTransport(requests, 7_000, 200));
      assertThat(requests).hasSize(2);
      assertThat(folderTimeouts).containsExactly("5000/5000", "3000/3000");
      assertThat(logs.events()).noneMatch(event -> event.getLevel() == Level.WARN);
    }
  }

  @Test
  public void testRetryTimeoutsAreCappedByTheTimeLeft() {
    // The timeouts are set again for every attempt, after the backoff sleep.
    List<String> requests = new ArrayList<>();
    try (LogCapture logs = new LogCapture()) {
      vend(
          toGrants(Set.of(), Set.of(), Set.of("gs://bucket/ns/tbl")),
          FOLDER_CREATION_ENABLED,
          slowFolderTransport(requests, 6_000, 503, 200));
      assertThat(requests).hasSize(2);
      assertThat(folderRetrySleeps).containsExactly(500L);
      assertThat(folderTimeouts).containsExactly("5000/5000", "3500/3500");
      assertThat(logs.events()).noneMatch(event -> event.getLevel() == Level.WARN);
    }
  }

  @Test
  public void testNoRetryWhenTheBackoffDoesNotFitInTheTimeLeft() {
    List<String> requests = new ArrayList<>();
    try (LogCapture logs = new LogCapture()) {
      vend(
          toGrants(Set.of(), Set.of(), Set.of("gs://bucket/ns/tbl")),
          FOLDER_CREATION_ENABLED,
          slowFolderTransport(requests, 9_800, 503));
      assertThat(requests).hasSize(1);
      assertThat(folderRetrySleeps).isEmpty();
      assertThat(logs.events())
          .filteredOn(event -> event.getLevel() == Level.WARN)
          .singleElement()
          .satisfies(event -> assertThat(event.getFormattedMessage()).contains("HTTP 503"));
    }
  }

  @Test
  public void testNoAttemptStartsAfterTheDeadline() {
    // Without gcpServiceAccount the credentials adapter retries a 401 after refreshing, without a
    // backoff. Once the deadline has passed that attempt is refused instead of being sent with no
    // timeout.
    GcpStorageConfigurationInfo withoutServiceAccount =
        GcpStorageConfigurationInfo.builder()
            .addAllAllowedLocations(List.of("gs://bucket/"))
            .build();
    List<String> requests = new ArrayList<>();
    try (LogCapture logs = new LogCapture()) {
      vend(
          withoutServiceAccount,
          toGrants(Set.of(), Set.of(), Set.of("gs://bucket/ns/tbl")),
          FOLDER_CREATION_ENABLED,
          slowFolderTransport(requests, 10_000, 401, 200));
      assertThat(requests).hasSize(1);
      assertThat(folderTimeouts).containsExactly("5000/5000");
      assertThat(logs.events())
          .filteredOn(event -> event.getLevel() == Level.WARN)
          .singleElement()
          .satisfies(event -> assertThat(event.getFormattedMessage()).contains("IOException"));
    }
  }

  /**
   * Captures the log events of {@link GcpCredentialsStorageIntegration} at DEBUG and above while it
   * is open. Use it in a try-with-resources block, which restores the logger.
   */
  private static final class LogCapture implements AutoCloseable {
    private final Logger logger =
        (Logger) LoggerFactory.getLogger(GcpCredentialsStorageIntegration.class);
    private final ListAppender<ILoggingEvent> appender = new ListAppender<>();
    private final Level original = logger.getLevel();

    LogCapture() {
      appender.start();
      logger.setLevel(Level.DEBUG);
      logger.addAppender(appender);
    }

    List<ILoggingEvent> events() {
      return List.copyOf(appender.list);
    }

    @Override
    public void close() {
      logger.detachAppender(appender);
      appender.stop();
      logger.setLevel(original);
    }
  }

  private static String expressionAt(JsonNode parsedRules, int ruleIndex) {
    return parsedRules
        .path("accessBoundaryRules")
        .path(ruleIndex)
        .path("availabilityCondition")
        .path("expression")
        .asString();
  }

  /**
   * Returns the expression of the only rule on {@code bucket} whose permissions are exactly {@code
   * permission}. Rule order follows {@code Set.of} iteration order, so tests with several buckets
   * must not look rules up by index.
   */
  private static String expressionOf(JsonNode parsedRules, String bucket, String permission) {
    List<JsonNode> matches = new ArrayList<>();
    for (JsonNode rule : parsedRules.path("accessBoundaryRules")) {
      if (rule.path("availableResource")
              .asString()
              .equals("//storage.googleapis.com/projects/_/buckets/" + bucket)
          && rule.path("availablePermissions").size() == 1
          && rule.path("availablePermissions").path(0).asString().equals(permission)) {
        matches.add(rule);
      }
    }
    assertThat(matches).hasSize(1);
    return matches.get(0).path("availabilityCondition").path("expression").asString();
  }

  private static final RealmConfig FOLDER_CREATION_ENABLED =
      configWith(Map.of("GCS_HNS_PARENT_FOLDER_CREATION_ENABLED", "true"));

  private static RealmConfig configWith(Map<String, String> values) {
    RealmConfigurationSource source = (rc, name) -> values.get(name);
    return new RealmConfigImpl(source, () -> "test-realm");
  }

  @Test
  void resolveAttributionParamsDisabledByDefault() {
    assertThat(GcpCredentialsStorageIntegration.resolveAttributionParams(EMPTY_REALM_CONFIG))
        .isEmpty();
  }

  @Test
  void resolveAttributionParamsReturnsParamsWhenFullyConfigured() {
    RealmConfig config =
        configWith(
            Map.of(
                "GCS_PRINCIPAL_ATTRIBUTION_ENABLED", "true",
                "GCS_PRINCIPAL_ATTRIBUTION_WIF_AUDIENCE",
                    "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/p/providers/pr",
                "GCS_PRINCIPAL_ATTRIBUTION_TOKEN_ISSUER", "https://issuer.example.com",
                "GCS_PRINCIPAL_ATTRIBUTION_SIGNING_KEY_FILE", "/tmp/key.pem"));
    Optional<GcpAttributionParams> result =
        GcpCredentialsStorageIntegration.resolveAttributionParams(config);
    assertThat(result).isPresent();
    assertThat(result.get().wifAudience())
        .isEqualTo(
            "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/p/providers/pr");
    assertThat(result.get().tokenIssuer()).isEqualTo("https://issuer.example.com");
    assertThat(result.get().signingKeyFile()).isEqualTo("/tmp/key.pem");
  }

  @Test
  void resolveAttributionParamsThrowsWhenEnabledButAudienceMissing() {
    RealmConfig config =
        configWith(
            Map.of(
                "GCS_PRINCIPAL_ATTRIBUTION_ENABLED", "true",
                "GCS_PRINCIPAL_ATTRIBUTION_TOKEN_ISSUER", "https://issuer.example.com",
                "GCS_PRINCIPAL_ATTRIBUTION_SIGNING_KEY_FILE", "/tmp/key.pem"));
    assertThatThrownBy(() -> GcpCredentialsStorageIntegration.resolveAttributionParams(config))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("GCS_PRINCIPAL_ATTRIBUTION_WIF_AUDIENCE");
  }

  @Test
  void resolveAttributionParamsThrowsWhenMultipleRequiredParamsMissing() {
    RealmConfig config = configWith(Map.of("GCS_PRINCIPAL_ATTRIBUTION_ENABLED", "true"));
    assertThatThrownBy(() -> GcpCredentialsStorageIntegration.resolveAttributionParams(config))
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("GCS_PRINCIPAL_ATTRIBUTION_WIF_AUDIENCE")
        .hasMessageContaining("GCS_PRINCIPAL_ATTRIBUTION_TOKEN_ISSUER")
        .hasMessageContaining("GCS_PRINCIPAL_ATTRIBUTION_SIGNING_KEY_FILE");
  }

  @Test
  void testWifAttributionFlowUsesFederatedCredentials(@TempDir Path tempDir) throws Exception {
    String serviceAccount = "test-sa@project.iam.gserviceaccount.com";
    GcpStorageConfigurationInfo config =
        GcpStorageConfigurationInfo.builder()
            .addAllAllowedLocations(List.of("gs://bucket/path"))
            .gcpServiceAccount(serviceAccount)
            .build();

    AtomicReference<GoogleCredentials> capturedSource = new AtomicReference<>();
    AtomicInteger stsRequests = new AtomicInteger();

    IamCredentialsClient mockIamClient = Mockito.mock(IamCredentialsClient.class);
    GenerateAccessTokenResponse mockResponse =
        GenerateAccessTokenResponse.newBuilder()
            .setAccessToken("wif-impersonated-token")
            .setExpireTime(
                Timestamp.newBuilder().setSeconds(System.currentTimeMillis() / 1000 + 3600).build())
            .build();
    Mockito.when(mockIamClient.generateAccessToken(Mockito.any(GenerateAccessTokenRequest.class)))
        .thenReturn(mockResponse);

    GoogleCredentials mockCreds = Mockito.mock(GoogleCredentials.class);
    Mockito.when(mockCreds.createScoped(Mockito.any(String.class))).thenReturn(mockCreds);

    GcpCredentialOps testOps =
        new GcpCredentialOps() {
          @Override
          public IamCredentialsClient createIamCredentialsClient(GoogleCredentials credentials) {
            capturedSource.set(credentials);
            return mockIamClient;
          }

          @Override
          public AccessToken refreshAccessToken(DownscopedCredentials credentials) {
            return new AccessToken("downscoped-token", new Date());
          }
        };

    Path keyFile = tempDir.resolve("attribution-key.pem");
    writeSigningKey(keyFile);

    GcpAttributionParams params =
        GcpAttributionParams.of(
            "https://issuer.example.com",
            "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/p/providers/pr",
            keyFile.toString(),
            "key-1");

    GcpCredentialsStorageIntegration integration =
        new GcpCredentialsStorageIntegration(
            mockCreds,
            stsTransport(stsRequests, 200),
            null,
            config,
            configWith(Map.of("STORAGE_CREDENTIAL_DURATION_SECONDS", "1800")),
            testOps,
            Optional.of(params));

    integration.getStorageAccessConfig(
        toGrants(
            Set.of("gs://bucket/path"), Set.of("gs://bucket/path"), Set.of("gs://bucket/path")),
        Optional.empty(),
        CredentialVendingContext.builder()
            .realm(Optional.of("realm1"))
            .principalName(Optional.of("principal1"))
            .build());

    ArgumentCaptor<GenerateAccessTokenRequest> request =
        ArgumentCaptor.forClass(GenerateAccessTokenRequest.class);
    Mockito.verify(mockIamClient).generateAccessToken(request.capture());
    assertThat(request.getValue().getName())
        .isEqualTo(GcpCredentialsStorageIntegration.SERVICE_ACCOUNT_PREFIX + serviceAccount);
    assertThat(request.getValue().getLifetime().getSeconds()).isEqualTo(1800);

    // The source credential used for impersonation must be a federated identity, not the raw
    // source credential. This ensures the attribution JWT (not the ambient SA key) is what
    // reaches GCP STS and surfaces in serviceAccountDelegationInfo of audit logs.
    assertThat(capturedSource.get()).isInstanceOf(IdentityPoolCredentials.class);

    // The token of the login is cached, so using the credentials needs no second exchange.
    assertThat(capturedSource.get().getRequestMetadata().get("Authorization"))
        .containsExactly("Bearer federated-token");
    assertThat(stsRequests).hasValue(1);

    // Verify the JWT minted by the supplier carries the correct attribution subject.
    // retrieveSubjectToken() invokes the supplier locally (no HTTP); it signs the JWT with the
    // test RSA key, so we can decode it and assert the sub and realm claims are correct.
    IdentityPoolCredentials idp = (IdentityPoolCredentials) capturedSource.get();
    DecodedJWT jwt = JWT.decode(idp.retrieveSubjectToken());
    assertThat(jwt.getSubject()).isEqualTo("realm1/principal1");
    assertThat(jwt.getClaim("realm").asString()).isEqualTo("realm1");
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void testAttributionLoginFailureIsLoggedAndDropsCause(
      boolean signingKeyExists, @TempDir Path tempDir) throws Exception {
    Path keyFile = tempDir.resolve("attribution-key.pem");
    if (signingKeyExists) {
      writeSigningKey(keyFile);
    }
    GoogleCredentials mockCreds = Mockito.mock(GoogleCredentials.class);
    Mockito.when(mockCreds.createScoped(Mockito.any(String.class))).thenReturn(mockCreds);
    GcpCredentialOps ops = Mockito.mock(GcpCredentialOps.class);
    GcpCredentialsStorageIntegration integration =
        new GcpCredentialsStorageIntegration(
            mockCreds,
            stsTransport(new AtomicInteger(), 400),
            null,
            GcpStorageConfigurationInfo.builder()
                .addAllowedLocations("gs://bucket/path")
                .gcpServiceAccount("test-sa@project.iam.gserviceaccount.com")
                .build(),
            EMPTY_REALM_CONFIG,
            ops,
            Optional.of(
                GcpAttributionParams.of(
                    "https://issuer.example.com",
                    "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/p/providers/pr",
                    keyFile.toString(),
                    "key-1")));

    try (LogCapture logs = new LogCapture()) {
      assertThatThrownBy(() ->
              integration.getStorageAccessConfig(
                  toGrants(Set.of("gs://bucket/path"), Set.of(), Set.of()),
                  Optional.empty(),
                  CredentialVendingContext.builder()
                      .realm(Optional.of("realm1"))
                      .principalName(Optional.of("principal1"))
                      .build()))
          .isExactlyInstanceOf(RuntimeException.class)
          .hasMessage("Unable to refresh GCP credentials")
          .hasNoCause();
      assertThat(logs.events())
          .filteredOn(event -> event.getLevel() == Level.ERROR)
          .singleElement()
          .satisfies(event ->
              assertThat(((ThrowableProxy) event.getThrowableProxy()).getThrowable())
                  .isInstanceOf(IOException.class));
    }
    Mockito.verifyNoInteractions(ops);
  }

  /** A transport that counts the token exchanges and answers all of them with {@code status}. */
  private static HttpTransportFactory stsTransport(AtomicInteger requests, int status) {
    String body =
        status == 200
            ? """
            {"access_token": "federated-token", "token_type": "Bearer", "expires_in": 3600,
             "issued_token_type": "urn:ietf:params:oauth:token-type:access_token"}
            """
            : "{\"error\": \"invalid_grant\"}";
    MockHttpTransport transport =
        new MockHttpTransport() {
          @Override
          public LowLevelHttpRequest buildRequest(String method, String url) {
            return new MockLowLevelHttpRequest(url) {
              @Override
              public LowLevelHttpResponse execute() {
                requests.incrementAndGet();
                return new MockLowLevelHttpResponse()
                    .setStatusCode(status)
                    .setContentType("application/json")
                    .setContent(body);
              }
            };
          }
        };
    return () -> transport;
  }

  private static void writeSigningKey(Path keyFile) throws Exception {
    KeyPairGenerator gen = KeyPairGenerator.getInstance("RSA");
    gen.initialize(2048);
    KeyPair keyPair = gen.generateKeyPair();
    String pem =
        "-----BEGIN PRIVATE KEY-----\n"
            + Base64.getMimeEncoder(64, "\n".getBytes(UTF_8))
                .encodeToString(keyPair.getPrivate().getEncoded())
            + "\n-----END PRIVATE KEY-----\n";
    Files.writeString(keyFile, pem);
  }
}
