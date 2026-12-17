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
package org.apache.polaris.service.it;

import static org.apache.polaris.containerspec.ContainerSpecHelper.containerSpecHelper;
import static org.apache.polaris.core.config.FeatureConfiguration.DEFAULT_UNIQUE_TABLE_LOCATION_ENABLED;
import static org.apache.polaris.core.config.FeatureConfiguration.ENABLE_STAGED_CREDENTIAL_REFRESH;
import static org.apache.polaris.core.storage.StorageAccessProperty.AWS_REFRESH_CREDENTIALS_ENDPOINT;
import static org.apache.polaris.core.storage.StorageAccessProperty.AWS_SESSION_TOKEN_EXPIRES_AT_MS;
import static org.apache.polaris.core.storage.StorageAccessProperty.AWS_TOKEN;
import static org.apache.polaris.service.auth.DefaultAuthenticator.PRINCIPAL_ROLE_PREFIX;
import static org.apache.polaris.service.it.env.PolarisClient.polarisClient;
import static org.apache.polaris.test.commons.FlociAwsProfile.ACCESS_KEY;
import static org.apache.polaris.test.commons.FlociAwsProfile.SECRET_KEY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import com.auth0.jwt.JWT;
import com.auth0.jwt.algorithms.Algorithm;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import jakarta.ws.rs.client.Entity;
import jakarta.ws.rs.core.Response;
import java.io.IOException;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.security.interfaces.RSAPrivateKey;
import java.security.interfaces.RSAPublicKey;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import javax.crypto.KeyGenerator;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.LocationProviders;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.avro.Avro;
import org.apache.iceberg.avro.AvroSchemaUtil;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.rest.auth.AuthProperties;
import org.apache.iceberg.rest.auth.OAuth2Properties;
import org.apache.iceberg.rest.requests.CreateTableRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.responses.LoadCredentialsResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.types.Types;
import org.apache.polaris.core.admin.model.AwsStorageConfigInfo;
import org.apache.polaris.core.admin.model.Catalog;
import org.apache.polaris.core.admin.model.CatalogProperties;
import org.apache.polaris.core.admin.model.StorageConfigInfo;
import org.apache.polaris.service.it.env.CatalogApi;
import org.apache.polaris.service.it.env.ClientCredentials;
import org.apache.polaris.service.it.env.PolarisApiEndpoints;
import org.apache.polaris.test.commons.PostgresRelationalJdbcLifeCycleManagement;
import org.apache.polaris.test.floci.aws.FlociAwsAccess;
import org.apache.polaris.test.floci.aws.FlociAwsContainer;
import org.jose4j.jwe.JsonWebEncryption;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.postgresql.PostgreSQLContainer;
import software.amazon.awssdk.services.s3.model.S3Exception;

class StagedCredentialRefreshS3IT {
  private static final String REGION = "us-west-2";
  private static final String CATALOG = "warehouse";
  private static final String NAMESPACE = "db";
  private static final TableIdentifier TABLE = TableIdentifier.of(NAMESPACE, "orders");
  private static final String TABLES = "v1/warehouse/namespaces/db/tables";
  private static final String TABLE_PATH = TABLES + "/orders";
  private static final String DELEGATION_HEADER = "X-Iceberg-Access-Delegation";
  private static final String STAGING_TOKEN_HEADER = "X-Polaris-Staging-Token";
  private static final String WRITER = "staged_writer";
  private static final String WRITER_ROLE = "staged_writer_role";
  private static final ClientCredentials ADMIN = new ClientCredentials("test-admin", "test-secret");
  private static final Schema SCHEMA =
      new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));

  @TempDir Path tempDir;

  @Test
  void renewsOnSecondReplicaAndCommitsOnOriginalPath() throws Exception {
    runWithStorage(false);
  }

  // Keep the 15-minute STS expiry wait out of the default integration suite.
  @Test
  @EnabledIfEnvironmentVariable(named = "POLARIS_TEST_STAGED_S3_EXPIRY", matches = "true")
  @Timeout(value = 20, unit = TimeUnit.MINUTES)
  void renewsAfterS3SessionExpiresAndCommitsOnOriginalPath() throws Exception {
    runWithStorage(true);
  }

  private void runWithStorage(boolean waitForExpiry) throws Exception {
    try (var postgres =
            new PostgreSQLContainer(
                containerSpecHelper("postgres", PostgresRelationalJdbcLifeCycleManagement.class)
                    .dockerImageName(null)
                    .asCompatibleSubstituteFor("postgres"));
        var s3 = new FlociAwsContainer(null, ACCESS_KEY, SECRET_KEY, null, REGION, true)) {
      postgres.start();
      s3.start();
      try (var connection = postgres.createConnection("");
          var statement = connection.createStatement()) {
        statement.execute("CREATE SCHEMA POLARIS_SCHEMA");
      }

      var keys = KeyPairGenerator.getInstance("RSA");
      keys.initialize(2048);
      var pair = keys.generateKeyPair();
      Path privateKey = writePem("private", "PRIVATE KEY", pair.getPrivate().getEncoded());
      Path publicKey = writePem("public", "PUBLIC KEY", pair.getPublic().getEncoded());
      var aes = KeyGenerator.getInstance("AES");
      aes.init(256);
      Path encryptionKey = tempDir.resolve("staged.aes");
      Files.write(encryptionKey, aes.generateKey().getEncoded());
      try (var first = startReplica("first", postgres, privateKey, publicKey, encryptionKey, null);
          var firstClient = polarisClient(first.endpoints())) {
        String adminToken = firstClient.obtainToken(ADMIN);
        var management = firstClient.managementApi(adminToken);
        var writer = management.createPrincipalWithRole(WRITER, WRITER_ROLE);
        management.createCatalog(WRITER_ROLE, storageCatalog(s3));
        var firstApi = firstClient.catalogApi(firstClient.obtainToken(writer));
        firstApi.createNamespace(CATALOG, NAMESPACE);

        try (var oidc = new TestIdentityProvider();
            var second =
                startReplica(
                    "second", postgres, privateKey, publicKey, encryptionKey, oidc.issuer());
            var secondClient = polarisClient(second.endpoints())) {
          assertThat(second.endpoints().catalogApiEndpoint())
              .isNotEqualTo(first.endpoints().catalogApiEndpoint());
          var secondApi = secondClient.catalogApi(oidc.accessToken);
          testRenewal(firstApi, secondApi, second, oidc, s3.bucket(), waitForExpiry);
        }
      }
    }
  }

  private static void testRenewal(
      CatalogApi firstApi,
      CatalogApi secondApi,
      Replica second,
      TestIdentityProvider oidc,
      String bucket,
      boolean waitForExpiry)
      throws Exception {
    var create =
        CreateTableRequest.builder()
            .withName(TABLE.name())
            .withSchema(SCHEMA)
            .stageCreate()
            .build();
    LoadTableResponse staged = stageTable(firstApi, create);
    var metadata = staged.tableMetadata();
    String location = metadata.location();
    String refreshEndpoint =
        staged.config().get(AWS_REFRESH_CREDENTIALS_ENDPOINT.getPropertyName());
    assertThat(location).startsWith("s3://" + bucket + "/warehouse/db/orders-");
    assertThat(refreshEndpoint).isEqualTo(TABLE_PATH + "/credentials");
    String stagingToken = staged.config().get("header." + STAGING_TOKEN_HEADER);
    assertThat(stagingToken).isNotBlank();
    var competingStage = stageTable(firstApi, create);
    String competingLocation = competingStage.tableMetadata().location();
    assertThat(competingLocation).isNotEqualTo(location);
    var competingProperties = new HashMap<>(competingStage.config());
    competingProperties.remove(AWS_REFRESH_CREDENTIALS_ENDPOINT.getPropertyName());
    try (var response = secondApi.request(TABLE_PATH + "/credentials").get()) {
      assertStatus(response, 404);
    }

    var expiration =
        Instant.ofEpochMilli(
            Long.parseLong(staged.config().get(AWS_SESSION_TOKEN_EXPIRES_AT_MS.getPropertyName())));
    assertThat(expiration).isAfter(Instant.now());
    DataFile firstFile;
    var firstWorkerProperties = new HashMap<>(staged.config());
    firstWorkerProperties.remove(AWS_REFRESH_CREDENTIALS_ENDPOINT.getPropertyName());
    try (var firstWorker = fileIO(firstWorkerProperties)) {
      firstFile = writeRow(firstWorker, metadata, 1);
      try (var competingWorker = fileIO(competingProperties)) {
        String key = URI.create(firstFile.location()).getPath().substring(1);
        assertThatThrownBy(() ->
                competingWorker
                    .client()
                    .getObjectAsBytes(request -> request.bucket(bucket).key(key)))
            .isInstanceOfSatisfying(
                S3Exception.class, error -> assertThat(error.statusCode()).isEqualTo(403));
      }
      if (waitForExpiry) {
        await()
            .atMost(Duration.ofMinutes(16))
            .pollInterval(Duration.ofSeconds(1))
            .until(() -> !Instant.now().isBefore(expiration));
        String key = URI.create(firstFile.location()).getPath().substring(1);
        assertThatThrownBy(() ->
                firstWorker.client().getObjectAsBytes(request -> request.bucket(bucket).key(key)))
            .isInstanceOfSatisfying(
                S3Exception.class, error -> assertThat(error.statusCode()).isIn(400, 403));
      }
    }

    var workerProperties = new HashMap<>(staged.config());
    workerProperties.put("uri", second.endpoints().catalogApiEndpoint().toString());
    workerProperties.put(OAuth2Properties.CREDENTIAL, TestIdentityProvider.CREDENTIAL);
    workerProperties.put(OAuth2Properties.OAUTH2_SERVER_URI, oidc.issuer() + "/token");
    workerProperties.put(AuthProperties.AUTH_TYPE, AuthProperties.AUTH_TYPE_OAUTH2);
    workerProperties.putAll(second.endpoints().extraHeaders("header."));
    if (!waitForExpiry) {
      // Exercise the initial credentials fetch without waiting for the staged session to expire.
      workerProperties.remove(AWS_SESSION_TOKEN_EXPIRES_AT_MS.getPropertyName());
    }
    try (var secondWorker = fileIO(workerProperties)) {
      DataFile secondFile = writeRow(secondWorker, metadata, 2);
      try (var response =
          secondApi.request(refreshEndpoint).header(STAGING_TOKEN_HEADER, stagingToken).get()) {
        assertStatus(response, 200);
        assertThat(response.getHeaderString("Cache-Control")).isEqualTo("no-store");
        assertThat(response.readEntity(LoadCredentialsResponse.class).credentials())
            .singleElement()
            .satisfies(credential -> {
              assertThat(credential.prefix()).isEqualTo(location);
              assertThat(credential.config().get(AWS_TOKEN.getPropertyName()))
                  .isNotEqualTo(staged.config().get(AWS_TOKEN.getPropertyName()));
            });
      }
      var operations = new StagedTableOperations(metadata, secondWorker);
      new BaseTable(operations, TABLE.name())
          .newFastAppend()
          .appendFile(firstFile)
          .appendFile(secondFile)
          .commit();

      var updates =
          TableMetadata.buildFromEmpty()
              .assignUUID(metadata.uuid())
              .upgradeFormatVersion(metadata.formatVersion())
              .setCurrentSchema(metadata.schema(), metadata.lastColumnId())
              .setDefaultPartitionSpec(metadata.spec())
              .setDefaultSortOrder(metadata.sortOrder())
              .setLocation(location)
              .setProperties(metadata.properties())
              .setBranchSnapshot(operations.current().currentSnapshot(), SnapshotRef.MAIN_BRANCH)
              .build()
              .changes();
      var commit =
          UpdateTableRequest.create(
              TABLE, List.of(new UpdateRequirement.AssertTableDoesNotExist()), updates);
      try (var response = secondApi.request(TABLE_PATH).post(Entity.json(commit))) {
        assertStatus(response, 200);
        var committed = response.readEntity(LoadTableResponse.class).tableMetadata();
        assertThat(committed.location()).isEqualTo(location);
        assertThat(committed.uuid()).isEqualTo(metadata.uuid());
        var table = new BaseTable(new StaticTableOperations(committed, secondWorker), TABLE.name());
        try (var files = table.newScan().planFiles()) {
          assertThat(files)
              .extracting(task -> task.file().location())
              .containsExactlyInAnyOrder(firstFile.location(), secondFile.location());
        }
      }
    }

    try (var response =
        secondApi.request(refreshEndpoint).header(STAGING_TOKEN_HEADER, stagingToken).get()) {
      assertStatus(response, 200);
      assertThat(response.getHeaderString("Cache-Control")).isEqualTo("no-store");
      assertThat(response.readEntity(LoadCredentialsResponse.class).credentials())
          .singleElement()
          .satisfies(credential -> assertThat(credential.prefix()).isEqualTo(location));
    }
    // A worker still using the staged URL can fetch committed-table credentials through FileIO.
    workerProperties.remove(AWS_SESSION_TOKEN_EXPIRES_AT_MS.getPropertyName());
    try (var worker = fileIO(workerProperties)) {
      assertThat(worker.newInputFile(firstFile.location()).getLength()).isPositive();
    }
    try (var response = firstApi.request(TABLE_PATH + "/credentials").get()) {
      assertStatus(response, 200);
      assertThat(response.readEntity(LoadCredentialsResponse.class).credentials())
          .singleElement()
          .satisfies(credential -> assertThat(credential.prefix()).isEqualTo(location));
    }
    assertThat(oidc.forwardedStagingTokens).containsOnly(stagingToken);
    var forwarded = new JsonWebEncryption();
    forwarded.setCompactSerialization(oidc.forwardedStagingTokens.element());
    assertThat(forwarded.getAlgorithmHeaderValue()).isEqualTo("A256KW");
    assertThat(forwarded.getEncryptionMethodHeaderParameter()).isEqualTo("A256GCM");
    assertThat(forwarded.getContentTypeHeaderValue()).isEqualTo("JWT");
    assertThat(forwarded.getHeaders().getFullHeaderAsJsonString())
        .doesNotContain("realm", "catalog", "namespace", "actor", "location", TABLE.name());
    String accessLogs = Files.readString(second.log());
    assertThat(accessLogs)
        .contains("GET /api/catalog/" + refreshEndpoint)
        .doesNotContain(stagingToken);
  }

  private static LoadTableResponse stageTable(CatalogApi api, CreateTableRequest create) {
    try (var response =
        api.request(TABLES)
            .header(DELEGATION_HEADER, "vended-credentials")
            .post(Entity.json(create))) {
      assertStatus(response, 200);
      assertThat(response.getHeaderString("Cache-Control")).isEqualTo("no-store");
      return response.readEntity(LoadTableResponse.class);
    }
  }

  private static void assertStatus(Response response, int expected) {
    int status = response.getStatus();
    if (status != expected && status >= 400 && response.hasEntity()) {
      assertThat(status)
          .as("Polaris response: %s", response.readEntity(String.class))
          .isEqualTo(expected);
    }
    assertThat(status).isEqualTo(expected);
  }

  private static S3FileIO fileIO(Map<String, String> properties) {
    var io = new S3FileIO();
    io.initialize(properties);
    return io;
  }

  private static DataFile writeRow(FileIO io, TableMetadata metadata, int id) throws IOException {
    String location = metadata.location() + "/data/row-" + id + ".avro";
    var schema = AvroSchemaUtil.convert(metadata.schema(), "row");
    var row = new GenericData.Record(schema);
    row.put("id", id);
    // A HEAD on the new key can return 403 with prefix-scoped credentials.
    try (var writer =
        Avro.write(io.newOutputFile(location))
            .overwrite()
            .schema(metadata.schema())
            .named("row")
            .createWriterFunc(GenericDatumWriter<GenericRecord>::new)
            .<GenericRecord>build()) {
      writer.add(row);
    }
    var file = io.newInputFile(location);
    assertThat(Avro.rowCount(file)).isEqualTo(1);
    return DataFiles.builder(metadata.spec())
        .withPath(location)
        .withFormat(FileFormat.AVRO)
        .withFileSizeInBytes(file.getLength())
        .withRecordCount(1)
        .build();
  }

  private static Catalog storageCatalog(FlociAwsAccess s3) {
    String roleName = "staged-s3";
    s3.iamClient()
        .createRole(request ->
            request
                .roleName(roleName)
                .assumeRolePolicyDocument(
                    """
                    {"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam::%s:root"},"Action":"sts:AssumeRole"}]}
                    """
                        .formatted(s3.accountId())));
    s3.iamClient()
        .putRolePolicy(request ->
            request
                .roleName(roleName)
                .policyName("warehouse")
                .policyDocument(
                    """
                    {"Version":"2012-10-17","Statement":[
                      {"Effect":"Allow","Action":["s3:GetObject","s3:PutObject","s3:DeleteObject","s3:AbortMultipartUpload"],"Resource":"arn:aws:s3:::%1$s/*"},
                      {"Effect":"Allow","Action":["s3:ListBucket","s3:GetBucketLocation"],"Resource":"arn:aws:s3:::%1$s"}]}
                    """
                        .formatted(s3.bucket())));
    String base = s3.s3BucketUri("/warehouse").toString();
    var storage =
        AwsStorageConfigInfo.builder()
            .setStorageType(StorageConfigInfo.StorageTypeEnum.S3)
            .setAllowedLocations(List.of(base))
            .setEndpoint(s3.s3endpoint())
            .setStsEndpoint(s3.stsEndpoint())
            .setRegion(REGION)
            .setPathStyleAccess(true)
            .setKmsUnavailable(true)
            .setRoleArn("arn:aws:iam::" + s3.accountId() + ":role/" + roleName)
            .build();
    var properties =
        CatalogProperties.builder()
            .setDefaultBaseLocation(base)
            .putAll(
                Map.of(
                    ENABLE_STAGED_CREDENTIAL_REFRESH.catalogConfig(), "true",
                    DEFAULT_UNIQUE_TABLE_LOCATION_ENABLED.catalogConfig(), "true"))
            .build();
    return new Catalog(Catalog.TypeEnum.INTERNAL, CATALOG, properties, null, null, null, storage);
  }

  private Replica startReplica(
      String name,
      PostgreSQLContainer postgres,
      Path privateKey,
      Path publicKey,
      Path encryptionKey,
      String issuer)
      throws IOException {
    Path jar =
        Path.of(System.getProperty("build.output.directory"), "quarkus-app", "quarkus-run.jar");
    Path log = tempDir.resolve(name + ".log");
    var command =
        new ArrayList<>(
            List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-XX:ActiveProcessorCount=2",
                "-Dquarkus.profile=it",
                "-Dquarkus.http.port=0",
                "-Dquarkus.management.port=0",
                "-Dquarkus.log.file.enabled=false",
                "-Dpolaris.persistence.type=relational-jdbc",
                "-Dpolaris.persistence.auto-bootstrap-types=relational-jdbc",
                "-Dquarkus.datasource.jdbc.url=" + postgres.getJdbcUrl(),
                "-Dquarkus.datasource.username=" + postgres.getUsername(),
                "-Dquarkus.datasource.password=" + postgres.getPassword(),
                "-Dpolaris.storage.aws.access-key=" + ACCESS_KEY,
                "-Dpolaris.storage.aws.secret-key=" + SECRET_KEY,
                "-Dpolaris.features.\"SKIP_CREDENTIAL_SUBSCOPING_INDIRECTION\"=false",
                "-Dpolaris.features.\"ALLOW_CLIENT_SPECIFIED_TABLE_LOCATION\"=false",
                "-Dpolaris.features.\"STORAGE_CREDENTIAL_DURATION_SECONDS\"=900",
                "-Dpolaris.features.\"STORAGE_CREDENTIAL_CACHE_DURATION_SECONDS\"=300",
                "-Dpolaris.staged-credential-refresh.active-key-id=test",
                "-Dpolaris.staged-credential-refresh.private-key-file=" + privateKey,
                "-Dpolaris.staged-credential-refresh.public-key-files.test=" + publicKey,
                "-Dpolaris.staged-credential-refresh.active-encryption-key-id=test",
                "-Dpolaris.staged-credential-refresh.encryption-key-files.test=" + encryptionKey));
    if (issuer != null) {
      command.addAll(
          List.of(
              "-Dpolaris.authentication.type=external",
              "-Dpolaris.authentication.credential-mode=internal",
              "-Dpolaris.oidc.principal-mapper.name-claim-path=preferred_username",
              "-Dquarkus.oidc.tenant-enabled=true",
              "-Dquarkus.oidc.auth-server-url=" + issuer,
              "-Dquarkus.oidc.client-id=polaris",
              "-Dquarkus.oidc.discovery-enabled=false",
              "-Dquarkus.oidc.jwks-path=/jwks",
              "-Dquarkus.oidc.token.issuer=" + issuer,
              "-Dquarkus.oidc.roles.role-claim-path=groups"));
    }
    command.addAll(List.of("-jar", jar.toAbsolutePath().toString()));
    var builder = new ProcessBuilder(command);
    builder
        .environment()
        .put(
            "POLARIS_BOOTSTRAP_CREDENTIALS",
            "POLARIS,test-admin,test-secret;OTHER,test-other,test-other-secret");
    var process = builder.redirectErrorStream(true).redirectOutput(log.toFile()).start();
    var listen = Pattern.compile("Listening on: http://[^\\s:]+:(\\d+)");
    try {
      await()
          .atMost(Duration.ofMinutes(1))
          .untilAsserted(() -> {
            String output = Files.readString(log);
            assertThat(process.isAlive()).as("Replica %s startup log:%n%s", name, output).isTrue();
            assertThat(listen.matcher(output).find())
                .as("Replica %s startup log:%n%s", name, output)
                .isTrue();
          });
      var match = listen.matcher(Files.readString(log));
      assertThat(match.find()).isTrue();
      var uri = URI.create("http://127.0.0.1:" + match.group(1));
      return new Replica(process, new PolarisApiEndpoints(uri, "POLARIS", Map.of()), log);
    } catch (RuntimeException | AssertionError | IOException e) {
      process.destroyForcibly();
      throw e;
    }
  }

  private Path writePem(String name, String type, byte[] key) throws IOException {
    return Files.writeString(
        tempDir.resolve(name + ".pem"),
        "-----BEGIN "
            + type
            + "-----\n"
            + Base64.getMimeEncoder(64, new byte[] {'\n'}).encodeToString(key)
            + "\n-----END "
            + type
            + "-----\n");
  }

  private record Replica(Process process, PolarisApiEndpoints endpoints, Path log)
      implements AutoCloseable {
    @Override
    public void close() {
      process.destroy();
      try {
        if (!process.waitFor(10, TimeUnit.SECONDS)) {
          process.destroyForcibly();
        }
      } catch (InterruptedException e) {
        process.destroyForcibly();
        Thread.currentThread().interrupt();
      }
    }
  }

  private static final class TestIdentityProvider implements AutoCloseable {
    private static final String CREDENTIAL = "polaris:staged-test-secret";
    private final HttpServer server;
    private final String accessToken;
    private final ConcurrentLinkedQueue<String> forwardedStagingTokens =
        new ConcurrentLinkedQueue<>();

    private TestIdentityProvider() throws Exception {
      var generator = KeyPairGenerator.getInstance("RSA");
      generator.initialize(2048);
      var keyPair = generator.generateKeyPair();
      var publicKey = (RSAPublicKey) keyPair.getPublic();
      var privateKey = (RSAPrivateKey) keyPair.getPrivate();
      server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
      accessToken =
          JWT.create()
              .withKeyId("external-test-key")
              .withIssuer(issuer())
              .withSubject(WRITER)
              .withAudience("polaris")
              .withClaim("preferred_username", WRITER)
              .withArrayClaim("groups", new String[] {PRINCIPAL_ROLE_PREFIX + WRITER_ROLE})
              .withIssuedAt(Instant.now())
              .withExpiresAt(Instant.now().plus(Duration.ofHours(1)))
              .sign(Algorithm.RSA256(publicKey, privateKey));
      String keys =
          """
          {"keys":[{"kid":"external-test-key","kty":"RSA","alg":"RS256","use":"sig","n":"%s","e":"%s"}]}
          """
              .formatted(unsigned(publicKey.getModulus()), unsigned(publicKey.getPublicExponent()));
      server.createContext("/jwks", exchange -> sendJson(exchange, 200, keys));
      server.createContext("/token", this::issueToken);
      server.start();
    }

    private void issueToken(HttpExchange exchange) throws IOException {
      String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
      String stagingToken = exchange.getRequestHeaders().getFirst(STAGING_TOKEN_HEADER);
      if (stagingToken != null) {
        forwardedStagingTokens.add(stagingToken);
      }
      if (!"POST".equals(exchange.getRequestMethod())
          || !body.contains("grant_type=client_credentials")
          || !body.contains("client_id=polaris")
          || !body.contains("client_secret=staged-test-secret")) {
        sendJson(exchange, 400, "{\"error\":\"invalid_request\"}");
        return;
      }
      sendJson(
          exchange,
          200,
          """
          {"access_token":"%s","token_type":"Bearer","expires_in":3600}
          """
              .formatted(accessToken));
    }

    private String issuer() {
      return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    private static String unsigned(BigInteger integer) {
      byte[] bytes = integer.toByteArray();
      if (bytes[0] == 0) {
        bytes = Arrays.copyOfRange(bytes, 1, bytes.length);
      }
      return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    private static void sendJson(HttpExchange exchange, int status, String json)
        throws IOException {
      byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
      try (exchange) {
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
      }
    }

    @Override
    public void close() {
      server.stop(0);
    }
  }

  /** Holds client-side metadata while Iceberg creates the manifests for the staged commit. */
  private static final class StagedTableOperations implements TableOperations {
    private final FileIO io;
    private TableMetadata metadata;

    private StagedTableOperations(TableMetadata metadata, FileIO io) {
      this.metadata = metadata;
      this.io = io;
    }

    @Override
    public TableMetadata current() {
      return metadata;
    }

    @Override
    public TableMetadata refresh() {
      return metadata;
    }

    @Override
    public void commit(TableMetadata previous, TableMetadata updated) {
      metadata = updated;
    }

    @Override
    public FileIO io() {
      return io;
    }

    @Override
    public String metadataFileLocation(String fileName) {
      return metadata.location() + "/metadata/" + fileName;
    }

    @Override
    public LocationProvider locationProvider() {
      return LocationProviders.locationsFor(metadata.location(), metadata.properties());
    }
  }
}
