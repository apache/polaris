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

import org.gradle.api.attributes.java.TargetJvmVersion
import org.gradle.api.plugins.jvm.JvmTestSuite

plugins {
  id("polaris-server")
  id("polaris-server-test-runner")
}

val intTestJvmVersion = 21

dependencies {
  // The Polaris server that the intTest suite runs against.
  polarisServer(project(path = ":polaris-server", configuration = "quarkusRunner"))
}

testing {
  suites {
    @Suppress("UnstableApiUsage")
    register<JvmTestSuite>("intTest") {
      dependencies {
        implementation(platform(libs.quarkus.bom))
        implementation(project(":polaris-tests"))
        implementation(project(":polaris-api-management-model"))
        implementation(libs.jakarta.ws.rs.api)
        implementation("org.jboss.resteasy:resteasy-client")
        implementation("org.jboss.resteasy:resteasy-core")
        implementation(platform(libs.jackson.bom))
        implementation("com.fasterxml.jackson.jakarta.rs:jackson-jakarta-rs-json-provider")

        implementation(platform(libs.iceberg.bom))
        implementation("org.apache.iceberg:iceberg-flink-2.3")

        implementation(libs.flink23.table.planner.loader)
        implementation(libs.flink23.table.runtime)
        implementation(libs.flink23.clients)
        implementation(libs.flink23.connector.files)
      }
      targets {
        all {
          testTask.configure {
            maxParallelForks = 1
            val logsDir = project.layout.buildDirectory.get().asFile.resolve("logs")
            doFirst { logsDir.deleteRecursively() }

            withPolarisServer(configurations.polarisServer) {
              environment.put(
                "AWS_REGION",
                providers.environmentVariable("AWS_REGION").orElse("us-west-2"),
              )
              environment.put("POLARIS_BOOTSTRAP_CREDENTIALS", "POLARIS,test-admin,test-secret")
              systemProperties.putAll(
                mapOf(
                  "quarkus.log.file.path" to logsDir.resolve("polaris.log").absolutePath,
                  "polaris.features.\"SUPPORTED_CATALOG_STORAGE_TYPES\"" to "[\"FILE\"]",
                  "polaris.features.\"ALLOW_INSECURE_STORAGE_TYPES\"" to "true",
                  "polaris.readiness.ignore-severe-issues" to "true",
                ),
              )
            }
          }
        }
      }
    }
  }
}

listOf("intTestCompileClasspath", "intTestRuntimeClasspath").forEach {
  configurations.named(it) {
    attributes.attribute(TargetJvmVersion.TARGET_JVM_VERSION_ATTRIBUTE, intTestJvmVersion)
    // Flink requires at.yawk.lz4:lz4-java; Spark, which comes in through :polaris-tests but is not
    // used here, requires org.lz4:lz4-java. Both provide the same capability.
    resolutionStrategy.capabilitiesResolution.withCapability("org.lz4:lz4-java") {
      selectHighestVersion()
    }
  }
}
