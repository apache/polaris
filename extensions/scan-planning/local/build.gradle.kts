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

import org.gradle.api.plugins.jvm.JvmTestSuite

plugins {
  id("polaris-server")
  id("org.kordamp.gradle.jandex")
  id("polaris-server-test-runner")
}

dependencies {
  // The full Polaris server, with this extension assembled in, that the intTest suite runs against.
  polarisServer(project(path = ":polaris-server", configuration = "quarkusRunner"))

  implementation(project(":polaris-extensions-scan-planning-spi"))

  implementation(platform(libs.iceberg.bom))
  implementation("org.apache.iceberg:iceberg-api")
  implementation("org.apache.iceberg:iceberg-core")

  implementation(libs.jakarta.enterprise.cdi.api)

  compileOnly(platform(libs.quarkus.bom))
  compileOnly("io.quarkus.arc:arc")

  testImplementation(platform(libs.junit.bom))
  testImplementation("org.junit.jupiter:junit-jupiter")
  testImplementation(libs.assertj.core)
}

testing {
  suites {
    @Suppress("UnstableApiUsage")
    register<JvmTestSuite>("intTest") {
      dependencies {
        implementation(project(":polaris-tests"))
        implementation(project(":polaris-rustfs-testcontainer"))
        implementation(project(":polaris-api-management-model"))
        implementation(platform(libs.iceberg.bom))
        implementation("org.apache.iceberg:iceberg-api")
        implementation("org.apache.iceberg:iceberg-core")
        implementation(libs.jakarta.ws.rs.api)
        // JAX-RS client runtime and JSON provider for PolarisClient.
        implementation(platform(libs.quarkus.bom))
        implementation("org.jboss.resteasy:resteasy-client")
        implementation("org.jboss.resteasy:resteasy-core")
        implementation(platform(libs.jackson.bom))
        implementation("com.fasterxml.jackson.jakarta.rs:jackson-jakarta-rs-json-provider")
        // S3FileIO, to commit data files from the test.
        runtimeOnly("org.apache.iceberg:iceberg-aws")
        runtimeOnly(platform(libs.awssdk.bom))
        runtimeOnly("software.amazon.awssdk:apache-client")
        runtimeOnly("software.amazon.awssdk:sts")
      }
      targets {
        all {
          testTask.configure {
            environment("AWS_REGION", "us-west-2")
            jvmArgs("--add-exports", "java.base/sun.nio.ch=ALL-UNNAMED")
            systemProperty("java.security.manager", "allow")
            maxParallelForks = 1

            val logsDir = project.layout.buildDirectory.get().asFile.resolve("logs")
            withPolarisServer(configurations.polarisServer) {
              environment.putAll(
                mapOf(
                  "AWS_REGION" to "us-west-2",
                  "POLARIS_BOOTSTRAP_CREDENTIALS" to "POLARIS,test-admin,test-secret",
                ),
              )
              systemProperties.putAll(
                mapOf(
                  "quarkus.log.file.path" to logsDir.resolve("polaris.log").absolutePath,
                  "polaris.features.\"SUPPORTED_CATALOG_STORAGE_TYPES\"" to "[\"S3\"]",
                  "polaris.features.\"ENABLE_SERVER_SIDE_SCAN_PLANNING\"" to "true",
                  // Must match the credentials of the RustFS container in the tests.
                  "polaris.storage.aws.access-key" to "test-ak-123",
                  "polaris.storage.aws.secret-key" to "test-sk-123",
                ),
              )
            }

            // Gradle runs doFirst actions in reverse order. Registered after withPolarisServer,
            // this cleanup runs before the server starts, so the server log survives the run.
            doFirst { logsDir.deleteRecursively() }
          }
        }
      }
    }
  }
}
