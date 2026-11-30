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
  id("polaris-server-test-runner")
  id("org.kordamp.gradle.jandex")
}

/**
 * OpenDAL ships its JNI library as one artifact per platform, and the Java binding loads the one
 * that matches the running JVM from the classpath. The artifact that matches the build host is
 * added, so a server assembled here runs on this platform. Building for another platform needs that
 * platform's classifier artifact.
 */
val opendalNativeClassifier: String = run {
  val os = System.getProperty("os.name", "").lowercase()
  val arch = System.getProperty("os.arch", "").lowercase()
  val osPart =
    when {
      os.contains("mac") || os.contains("darwin") -> "osx"
      os.contains("win") -> "windows"
      else -> "linux"
    }
  val archPart = if (arch == "aarch64" || arch == "arm64") "aarch_64" else "x86_64"
  if (osPart == "windows" && archPart != "x86_64") {
    throw GradleException("OpenDAL publishes no native library for windows-$archPart")
  }
  "$osPart-$archPart"
}

dependencies {
  implementation(project(":polaris-core"))
  implementation(libs.opendal)
  runtimeOnly("org.apache.opendal:opendal:${libs.versions.opendal.get()}:$opendalNativeClassifier")
  implementation(libs.slf4j.api)
  // @Identifier and @ConfigMapping come from the server's Quarkus stack.
  implementation(libs.smallrye.common.annotation)

  // HfFileIO implements Iceberg interfaces. The class runs in a Polaris server and in an engine,
  // which both bring Iceberg themselves, so the extension compiles against it without depending on
  // a particular Iceberg version.
  compileOnly(platform(libs.iceberg.bom))
  compileOnly("org.apache.iceberg:iceberg-api")
  compileOnly("org.apache.iceberg:iceberg-core")

  compileOnly(libs.jspecify)
  compileOnly(libs.jakarta.annotation.api)
  compileOnly(libs.jakarta.enterprise.cdi.api)
  compileOnly(libs.jakarta.inject.api)
  compileOnly(libs.smallrye.config.core)
  // @ConfigDocs annotations for the documentation of the named token map.
  compileOnly(project(":polaris-config-docs-annotations"))
  // Jackson annotations on polaris-core types such as PolarisStorageConfigurationInfo.
  compileOnly(platform(libs.jackson.bom))
  compileOnly("com.fasterxml.jackson.core:jackson-annotations")

  compileOnly(project(":polaris-immutables"))
  annotationProcessor(project(":polaris-immutables", configuration = "processor"))

  testImplementation(platform(libs.junit.bom))
  testImplementation("org.junit.jupiter:junit-jupiter")
  testImplementation(libs.assertj.core)
  testImplementation(platform(libs.jackson.bom))
  testImplementation("com.fasterxml.jackson.core:jackson-annotations")
  testImplementation(platform(libs.quarkus.bom))
  testImplementation("io.smallrye.config:smallrye-config-core")
  testImplementation(platform(libs.iceberg.bom))
  testImplementation("org.apache.iceberg:iceberg-api")
  testImplementation("org.apache.iceberg:iceberg-core")

  // Flow tests run the resource layer on TestServices (runtime-service test fixtures).
  testImplementation(testFixtures(project(":polaris-runtime-service")))
  testImplementation(project(":polaris-runtime-service"))
  testImplementation(project(":polaris-api-management-model"))
  testImplementation(project(":polaris-api-management-service"))
  testImplementation(project(":polaris-api-iceberg-service"))
  testImplementation(project(":polaris-api-catalog-service"))
  testImplementation(libs.jakarta.ws.rs.api)
}

val intTestJvmVersion = 21

dependencies {
  // The full Polaris server, with this extension assembled in, that the intTest suite runs against.
  polarisServer(project(path = ":polaris-server", configuration = "quarkusRunner"))
}

testing {
  suites {
    @Suppress("UnstableApiUsage")
    register<JvmTestSuite>("intTest") {
      dependencies {
        implementation(platform(libs.quarkus.bom))
        // Shared integration-test harness: PolarisIntegrationTestExtension, PolarisClient, and
        // ManagementApi.
        implementation(project(":polaris-tests"))
        implementation(project(":polaris-runtime-test-common"))
        // Catalog, HfStorageConfigInfo, and the other management API models.
        implementation(project(":polaris-api-management-model"))
        implementation(libs.jakarta.ws.rs.api)
        implementation("org.jboss.resteasy:resteasy-client")
        implementation("org.jboss.resteasy:resteasy-core")
        implementation(platform(libs.jackson.bom))
        implementation("com.fasterxml.jackson.jakarta.rs:jackson-jakarta-rs-json-provider")
      }
      targets {
        all {
          val buildDir = project.layout.buildDirectory
          testTask.configure {
            jvmArgs("--add-exports", "java.base/sun.nio.ch=ALL-UNNAMED")
            systemProperty("java.security.manager", "allow")
            maxParallelForks = 1

            val buildDirFile = buildDir.get().asFile
            val logsDir = buildDirFile.resolve("logs")

            withPolarisServer(configurations.polarisServer) {
              // Dummy token. It is not a secret and no call in this suite reaches the Hub.
              environment.putAll(
                mapOf(
                  "POLARIS_BOOTSTRAP_CREDENTIALS" to "POLARIS,test-admin,test-secret",
                  "POLARIS_STORAGE_HUGGING_FACE_TOKEN" to "hf_test-token",
                  // A named token, so a catalog with storageName "prod" resolves one.
                  "POLARIS_STORAGE_HUGGING_FACE_PROD_TOKEN" to "hf_test-prod-token",
                ),
              )
              systemProperties.putAll(
                mapOf(
                  "quarkus.log.file.path" to logsDir.resolve("polaris.log").absolutePath,
                  "polaris.features.\"SUPPORTED_CATALOG_STORAGE_TYPES\"" to "[\"HF\"]",
                  // Every test creates a catalog under the same bucket, and one of them is
                  // supposed to be refused for another reason.
                  "polaris.features.\"ALLOW_OVERLAPPING_CATALOG_URLS\"" to "true",
                  "polaris.readiness.ignore-severe-issues" to "true",
                ),
              )
            }

            // Gradle runs doFirst actions in reverse order. Registered after
            // withPolarisServer, this cleanup runs before the server starts, so the server log
            // survives the run.
            doFirst {
              logsDir.deleteRecursively()
              buildDirFile.resolve("quarkus.log").delete()
            }
          }
        }
      }
    }
  }
}

listOf("intTestCompileClasspath", "intTestRuntimeClasspath").forEach {
  configurations.named(it) {
    attributes.attribute(
      org.gradle.api.attributes.java.TargetJvmVersion.TARGET_JVM_VERSION_ATTRIBUTE,
      intTestJvmVersion,
    )
  }
}

// Live suite against real Hugging Face buckets. The name contains "manualtest", so the
// polaris-java convention plugin does not add it to `check`. Run it on demand only:
//   HF_TOKEN=hf_... HF_BUCKET=<namespace>/<bucket> \
//     ./gradlew --no-daemon :polaris-extensions-storage-hugging-face:hfManualTest
// Never run it with --info, --debug, or --scan. The token reaches the test JVM only through the
// environment of the Gradle process. Never add it to a system property or to a task input.
testing {
  suites {
    @Suppress("UnstableApiUsage")
    register<JvmTestSuite>("hfManualTest") {
      dependencies {
        implementation(platform(libs.junit.bom))
        implementation("org.junit.jupiter:junit-jupiter")
        implementation(libs.assertj.core)
        implementation(platform(libs.iceberg.bom))
        implementation("org.apache.iceberg:iceberg-api")
        implementation("org.apache.iceberg:iceberg-core")
        implementation(libs.slf4j.api)
      }
      targets {
        all {
          testTask.configure {
            // The result depends on the environment and on a remote system. Gradle does not track
            // either, so never skip the task as up to date and never restore its result from a
            // build cache.
            outputs.upToDateWhen { false }
            outputs.doNotCacheIf("The live suite depends on the environment and on the Hub") {
              true
            }
            maxParallelForks = 1
          }
        }
      }
    }
  }
}

listOf("hfManualTestCompileClasspath", "hfManualTestRuntimeClasspath").forEach {
  configurations.named(it) {
    attributes.attribute(
      org.gradle.api.attributes.java.TargetJvmVersion.TARGET_JVM_VERSION_ATTRIBUTE,
      intTestJvmVersion,
    )
  }
}
