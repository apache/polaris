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

plugins {
  alias(libs.plugins.quarkus)
  id("org.kordamp.gradle.jandex")
  id("polaris-runtime")
  id("java-test-fixtures")
}

dependencies {
  implementation(project(":polaris-core"))
  implementation(project(":polaris-api-management-model"))
  implementation(project(":polaris-api-management-service"))
  implementation(project(":polaris-api-iceberg-service"))
  implementation(project(":polaris-api-catalog-service"))
  implementation(project(":polaris-extensions-metrics-reports-api"))
  implementation(project(":polaris-extensions-metrics-reports-spi"))

  runtimeOnly(project(":polaris-relational-jdbc"))

  implementation(project(":polaris-runtime-defaults"))
  implementation(project(":polaris-runtime-common"))

  compileOnly(project(":polaris-immutables"))
  annotationProcessor(project(":polaris-immutables", configuration = "processor"))

  compileOnly(project(":polaris-config-docs-annotations"))

  runtimeOnly(project(":polaris-persistence-nosql-metastore"))
  runtimeOnly(project(":polaris-persistence-nosql-cdi-quarkus"))
  runtimeOnly(project(":polaris-persistence-nosql-cdi-quarkus-distcache"))
  runtimeOnly(project(":polaris-persistence-nosql-inmemory")) {
    capabilities {
      requireCapability("org.apache.polaris:polaris-persistence-nosql-inmemory-quarkus")
    }
  }
  runtimeOnly(project(":polaris-persistence-nosql-mongodb")) {
    capabilities {
      requireCapability("org.apache.polaris:polaris-persistence-nosql-mongodb-quarkus")
    }
  }
  runtimeOnly(project(":polaris-persistence-nosql-maintenance-impl"))
  runtimeOnly(project(":polaris-persistence-nosql-metastore-maintenance"))

  implementation(platform(libs.iceberg.bom))
  implementation("org.apache.iceberg:iceberg-api")
  implementation("org.apache.iceberg:iceberg-core")
  implementation("org.apache.iceberg:iceberg-aws")

  implementation(platform(libs.quarkus.bom))
  implementation("io.quarkus:quarkus-logging-json")
  implementation("io.quarkus:quarkus-rest-jackson")
  implementation("io.quarkus:quarkus-reactive-routes")
  implementation("io.quarkus:quarkus-hibernate-validator")
  implementation("io.quarkus:quarkus-smallrye-health")
  implementation("io.quarkus:quarkus-micrometer")
  implementation("io.quarkus:quarkus-micrometer-registry-prometheus")
  implementation("io.quarkus:quarkus-oidc")
  implementation("io.quarkus:quarkus-opentelemetry")
  implementation("io.quarkus:quarkus-security")
  implementation("io.quarkus:quarkus-smallrye-context-propagation")
  implementation("io.quarkus:quarkus-smallrye-fault-tolerance")
  runtimeOnly("io.quarkus:quarkus-jdbc-postgresql")

  implementation(libs.jakarta.enterprise.cdi.api)
  implementation(libs.jakarta.inject.api)
  implementation(libs.jakarta.validation.api)
  implementation(libs.jakarta.ws.rs.api)

  implementation(libs.caffeine)
  implementation(libs.guava)
  implementation(libs.slf4j.api)

  implementation(libs.hadoop.client.api)
  implementation(libs.hadoop.client.runtime)

  implementation(libs.auth0.jwt)
  implementation("org.bitbucket.b_c:jose4j")

  implementation(libs.smallrye.common.annotation)
  implementation(libs.microprofile.fault.tolerance.api)

  compileOnly(libs.jspecify)
  compileOnly(libs.jakarta.annotation.api)

  implementation(platform(libs.google.cloud.storage.bom))
  implementation("com.google.cloud:google-cloud-storage")
  implementation(platform(libs.awssdk.bom))
  implementation("software.amazon.awssdk:sts")
  implementation("software.amazon.awssdk:iam-policy-builder")
  implementation("software.amazon.awssdk:s3")
  implementation("software.amazon.awssdk:kms")
  implementation("software.amazon.awssdk:cloudwatchlogs")
  implementation("software.amazon.awssdk:apache5-client")
  // Iceberg 1.11.0 still requires Apache 4 for its default S3 HTTP client.
  runtimeOnly("software.amazon.awssdk:apache-client") {
    exclude("commons-logging", "commons-logging")
  }
  implementation(platform(libs.azuresdk.bom))
  implementation("com.azure:azure-core")
  implementation("com.azure:azure-identity")
  implementation("com.azure:azure-storage-blob")
  implementation("com.azure:azure-storage-file-datalake")
  implementation(libs.msal4j)

  compileOnly(libs.swagger.annotations)

  implementation(platform(libs.jackson.bom))
  implementation("com.fasterxml.jackson.core:jackson-annotations")
  implementation("com.fasterxml.jackson.core:jackson-core")
  implementation("com.fasterxml.jackson.core:jackson-databind")
  implementation("com.fasterxml.jackson.dataformat:jackson-dataformat-smile")

  implementation(platform(libs.jackson3.bom))
  implementation("com.fasterxml.jackson.core:jackson-annotations")
  implementation("tools.jackson.core:jackson-core")
  implementation("tools.jackson.core:jackson-databind")

  implementation(libs.jakarta.servlet.api)

  runtimeOnly(project(":polaris-async-vertx"))

  testCompileOnly(project(":polaris-immutables"))
  testAnnotationProcessor(project(":polaris-immutables", configuration = "processor"))

  testFixturesApi(project(":polaris-tests")) {
    // exclude all spark dependencies
    exclude(group = "org.apache.iceberg", module = "iceberg-spark-3.5_2.12")
    exclude(group = "org.apache.iceberg", module = "iceberg-spark-extensions-3.5_2.12")
    exclude(group = "org.apache.spark", module = "spark-sql_2.12")
  }

  testImplementation(project(":polaris-api-management-model"))
  testImplementation(project(":polaris-relational-jdbc"))

  testImplementation("org.apache.iceberg:iceberg-api:${libs.versions.iceberg.get()}:tests")
  testImplementation("org.apache.iceberg:iceberg-core:${libs.versions.iceberg.get()}:tests")

  testImplementation("software.amazon.awssdk:glue")
  testImplementation("software.amazon.awssdk:kms")
  testImplementation("software.amazon.awssdk:dynamodb")

  testImplementation(enforcedPlatform(libs.quarkus.bom)) {
    // Quarkus 3.40 downgraded Jackson from 2.22 to 2.21, but we need jackson-annotations version
    // 2.22 for Jackson 3. Remove this for for the Quarkus 4 upgrade.
    exclude(group = "com.fasterxml.jackson.core", module = "jackson-annotations")
  }
  testImplementation("io.quarkus:quarkus-junit")
  testImplementation("io.quarkus:quarkus-junit-mockito")
  testImplementation("io.quarkus:quarkus-test-oidc-server")
  testImplementation("io.quarkus:quarkus-rest-client")
  testImplementation("io.quarkus:quarkus-rest-client-jackson")
  testImplementation("io.quarkus:quarkus-jdbc-h2")

  testImplementation("io.opentelemetry:opentelemetry-sdk-testing")

  testImplementation(project(":polaris-async-api"))

  testImplementation("io.rest-assured:rest-assured")

  testImplementation(platform(libs.testcontainers.bom))
  testImplementation("org.testcontainers:testcontainers")
  testImplementation("org.testcontainers:testcontainers-postgresql")
  testImplementation(project(":polaris-floci-aws-testcontainer"))
  testImplementation(project(":polaris-floci-az-testcontainer"))
  testImplementation(project(":polaris-floci-gcp-testcontainer"))
  testImplementation(project(":polaris-rustfs-testcontainer"))

  testImplementation(project(":polaris-runtime-test-common"))
  testImplementation(project(":polaris-container-spec-helper"))

  testImplementation(libs.threeten.extra)
  testImplementation(libs.hawkular.agent.prometheus.scraper)

  testImplementation(libs.awaitility)

  testImplementation(libs.junit.pioneer)

  testImplementation(project(":polaris-persistence-nosql-api"))
  testImplementation(testFixtures(project(":polaris-persistence-nosql-api")))
  testImplementation(project(":polaris-persistence-nosql-impl"))

  testFixturesImplementation(project(":polaris-core"))
  testFixturesImplementation(project(":polaris-api-management-model"))
  testFixturesImplementation(project(":polaris-api-management-service"))
  testFixturesImplementation(project(":polaris-api-iceberg-service"))
  testFixturesImplementation(project(":polaris-api-catalog-service"))

  testFixturesImplementation(libs.jakarta.enterprise.cdi.api)
  testFixturesImplementation(libs.jakarta.annotation.api)
  testFixturesImplementation(libs.jakarta.ws.rs.api)

  testFixturesImplementation(platform(libs.quarkus.bom))
  testFixturesImplementation("io.quarkus:quarkus-junit-config")
  testFixturesImplementation("io.quarkus:quarkus-rest-client")
  testFixturesImplementation("io.quarkus:quarkus-rest-client-jackson")
  testFixturesImplementation("io.quarkus:quarkus-test-common")

  testFixturesImplementation(platform(libs.iceberg.bom))
  testFixturesImplementation("org.apache.iceberg:iceberg-api")
  testFixturesImplementation("org.apache.iceberg:iceberg-core")
  testFixturesImplementation("org.apache.iceberg:iceberg-aws")

  testFixturesImplementation(platform(libs.google.cloud.storage.bom))
  testFixturesImplementation("com.google.cloud:google-cloud-storage")
  testFixturesImplementation(platform(libs.awssdk.bom))
  testFixturesImplementation("software.amazon.awssdk:sts")
  testFixturesImplementation("software.amazon.awssdk:iam-policy-builder")
  testFixturesImplementation("software.amazon.awssdk:s3")
  testFixturesImplementation("software.amazon.awssdk:kms")

  testFixturesImplementation(platform(libs.azuresdk.bom))
  testFixturesImplementation("com.azure:azure-core")
  testFixturesImplementation("com.azure:azure-storage-blob")
  testFixturesImplementation("com.azure:azure-storage-file-datalake")
}

tasks.named("javadoc") { dependsOn("jandex") }

val buildDir = project.layout.buildDirectory

// Example: to attach a debugger to the spawned JVM running Quarkus, add
// -Dquarkus.test.arg-line=-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=*:5005
// to your test configuration.
val quarkusTestArgLine = providers.systemProperty("quarkus.test.arg-line").orElse("").get()

val quarkusProperties = providers.systemPropertiesPrefixedBy("quarkus.")
val stagedS3Expiry = providers.environmentVariable("POLARIS_TEST_STAGED_S3_EXPIRY").orElse("false")

tasks.withType(Test::class.java).configureEach {
  environment("AWS_REGION", providers.environmentVariable("AWS_REGION").getOrElse("us-west-2"))
  // Note: the test secrets are referenced in
  // org.apache.polaris.service.it.ServerManager
  environment("POLARIS_BOOTSTRAP_CREDENTIALS", "POLARIS,test-admin,test-secret")
  jvmArgs("--add-exports", "java.base/sun.nio.ch=ALL-UNNAMED")

  // Quarkus tests run "in isolated class loaders", which means that class-statically active
  // resources pile up used JVM, as those classes cannot be GC'd.
  // Examples of those statically held active resources are:
  // - Iceberg's worker pools (thread pools, executors, etc.)
  // - Hadoop's stats-cleaner (org.apache.hadoop.fs.FileSystem.Statistics.STATS_DATA_CLEANER)
  // - Guava's 'MoreExecutors' (via Iceberg `ThreadPools`)`
  // Forcing a new JVM after each test class works around this issue.
  forkEvery = 1
  // enlarge the max heap size to avoid out of memory error
  maxHeapSize = "4g"

  if ("intTest" == name) {
    inputs.property("POLARIS_TEST_STAGED_S3_EXPIRY", stagedS3Expiry)
    environment("POLARIS_TEST_STAGED_S3_EXPIRY", stagedS3Expiry.get())
  }

  if ("intTest" == name || "cloutTest" == name) {
    val logsDir = buildDir.map { b -> b.asFile.resolve("logs") }

    // JVM arguments provider does not interfere with Gradle's cache keys
    jvmArgumentProviders.add(
      IntTestArgumentProvider(logsDir, quarkusProperties, quarkusTestArgLine),
    )

    // delete files from previous runs
    doFirst(IntTestCleanup(logsDir, buildDir))
  }
}

class IntTestCleanup(
  @get:Internal val logsDir: Provider<File>,
  @get:Internal val buildDir: DirectoryProperty,
) : Action<Task> {
  override fun execute(t: Task) {
    // delete log files written by Polaris
    logsDir.get().deleteRecursively()
    // delete quarkus.log file (captured Polaris stdout/stderr)
    buildDir.get().asFile.resolve("quarkus.log").delete()
  }
}

class IntTestArgumentProvider(
  @get:Internal val logsDir: Provider<File>,
  @get:Input val quarkusProperties: Provider<Map<String, String>>,
  @get:Input val quarkusTestArgLine: String,
) : CommandLineArgumentProvider {
  override fun asArguments(): Iterable<String?> {
    val args = mutableListOf<String>()

    if (quarkusTestArgLine.isNotBlank()) {
      args.add("-Dquarkus.test.arg-line=$quarkusTestArgLine")
    }
    // This property is not honored in a per-profile application.properties file,
    // so we need to set it here.
    args.add("-Dquarkus.log.file.path=${logsDir.get().resolve("polaris.log").absolutePath}")

    // Add `quarkus.*` system properties, other than the ones explicitly set above
    quarkusProperties
      .get()
      .filter { e -> "quarkus.test.arg-line" != e.key && "quarkus.log.file.path" != e.key }
      .forEach { e -> args.add("${e.key}=${e.value}") }

    return args
  }
}
