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
import static org.apache.polaris.core.storage.StorageAccessProperty.AWS_REFRESH_CREDENTIALS_ENDPOINT;
import static org.apache.polaris.core.storage.StorageAccessProperty.AWS_SESSION_TOKEN_EXPIRES_AT_MS;
import static org.apache.polaris.core.storage.StorageAccessProperty.AWS_TOKEN;
import static org.apache.polaris.service.it.env.PolarisClient.polarisClient;
import static org.apache.polaris.test.commons.FlociAwsProfile.ACCESS_KEY;
import static org.apache.polaris.test.commons.FlociAwsProfile.SECRET_KEY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import jakarta.ws.rs.client.Entity;
import jakarta.ws.rs.core.Response;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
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
  private static final String OPT_IN_HEADER = "Polaris-Staged-Credential-Refresh";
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
      try (var first = startReplica("first", postgres, privateKey, publicKey);
          var firstClient = polarisClient(first.endpoints())) {
        String adminToken = firstClient.obtainToken(ADMIN);
        var management = firstClient.managementApi(adminToken);
        var writer = management.createPrincipalWithRole("staged_writer", "staged_writer_role");
        management.createCatalog("staged_writer_role", storageCatalog(s3));
        var firstApi = firstClient.catalogApi(firstClient.obtainToken(writer));
        firstApi.createNamespace(CATALOG, NAMESPACE);

        try (var second = startReplica("second", postgres, privateKey, publicKey);
            var secondClient = polarisClient(second.endpoints())) {
          assertThat(second.endpoints().catalogApiEndpoint())
              .isNotEqualTo(first.endpoints().catalogApiEndpoint());
          String secondToken = secondClient.obtainToken(writer);
          var secondApi = secondClient.catalogApi(secondToken);
          testRenewal(
              firstApi, secondApi, second.endpoints(), secondToken, s3.bucket(), waitForExpiry);
        }
      }
    }
  }

  private static void testRenewal(
      CatalogApi firstApi,
      CatalogApi secondApi,
      PolarisApiEndpoints secondEndpoints,
      String secondToken,
      String bucket,
      boolean waitForExpiry)
      throws IOException {
    var create =
        CreateTableRequest.builder()
            .withName(TABLE.name())
            .withSchema(SCHEMA)
            .stageCreate()
            .build();
    LoadTableResponse staged;
    try (var response =
        firstApi
            .request(TABLES)
            .header(DELEGATION_HEADER, "vended-credentials")
            .header(OPT_IN_HEADER, "true")
            .post(Entity.json(create))) {
      assertStatus(response, 200);
      staged = response.readEntity(LoadTableResponse.class);
    }
    var metadata = staged.tableMetadata();
    String location = metadata.location();
    String refreshEndpoint =
        staged.config().get(AWS_REFRESH_CREDENTIALS_ENDPOINT.getPropertyName());
    assertThat(location).startsWith("s3://" + bucket + "/warehouse/db/orders-");
    assertThat(refreshEndpoint).startsWith(TABLE_PATH + "/credentials?polaris.staging.token=");
    var refreshUri = URI.create(refreshEndpoint);
    var query = refreshUri.getQuery().split("=", 2);
    assertThat(query[1]).isNotBlank();
    var refreshQuery = Map.of(query[0], query[1]);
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
    workerProperties.put("uri", secondEndpoints.catalogApiEndpoint().toString());
    workerProperties.put(OAuth2Properties.TOKEN, secondToken);
    workerProperties.put(AuthProperties.AUTH_TYPE, AuthProperties.AUTH_TYPE_OAUTH2);
    workerProperties.putAll(secondEndpoints.extraHeaders("header."));
    if (!waitForExpiry) {
      // Exercise the initial credentials fetch without waiting for the staged session to expire.
      workerProperties.remove(AWS_SESSION_TOKEN_EXPIRES_AT_MS.getPropertyName());
    }
    try (var secondWorker = fileIO(workerProperties)) {
      DataFile secondFile = writeRow(secondWorker, metadata, 2);
      try (var response = secondApi.request(refreshUri.getPath(), Map.of(), refreshQuery).get()) {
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

    try (var response = secondApi.request(refreshUri.getPath(), Map.of(), refreshQuery).get()) {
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
    try (var writer =
        Avro.write(io.newOutputFile(location))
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
    var properties = CatalogProperties.builder().setDefaultBaseLocation(base).build();
    return new Catalog(Catalog.TypeEnum.INTERNAL, CATALOG, properties, null, null, null, storage);
  }

  private Replica startReplica(
      String name, PostgreSQLContainer postgres, Path privateKey, Path publicKey)
      throws IOException {
    Path jar =
        Path.of(System.getProperty("build.output.directory"), "quarkus-app", "quarkus-run.jar");
    Path log = tempDir.resolve(name + ".log");
    var builder =
        new ProcessBuilder(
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
            "-Dpolaris.features.\"ENABLE_STAGED_CREDENTIAL_REFRESH\"=true",
            "-Dpolaris.features.\"DEFAULT_UNIQUE_TABLE_LOCATION_ENABLED\"=true",
            "-Dpolaris.features.\"ALLOW_CLIENT_SPECIFIED_TABLE_LOCATION\"=false",
            "-Dpolaris.features.\"STORAGE_CREDENTIAL_DURATION_SECONDS\"=900",
            "-Dpolaris.features.\"STORAGE_CREDENTIAL_CACHE_DURATION_SECONDS\"=300",
            "-Dpolaris.staged-credential-refresh.active-key-id=test",
            "-Dpolaris.staged-credential-refresh.private-key-file=" + privateKey,
            "-Dpolaris.staged-credential-refresh.public-key-files.test=" + publicKey,
            "-jar",
            jar.toAbsolutePath().toString());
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
      return new Replica(process, new PolarisApiEndpoints(uri, "POLARIS", Map.of()));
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

  private record Replica(Process process, PolarisApiEndpoints endpoints) implements AutoCloseable {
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
