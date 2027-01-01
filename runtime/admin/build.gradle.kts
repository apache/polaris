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
}

apply(from = "../licensee.gradle.kts")

dependencies {
  compileOnly(libs.jspecify)
  implementation(project(":polaris-core"))
  implementation(project(":polaris-version"))
  implementation(project(":polaris-api-management-service"))
  implementation(project(":polaris-api-iceberg-service"))

  compileOnly("com.fasterxml.jackson.core:jackson-annotations")

  implementation(project(":polaris-relational-jdbc"))
  runtimeOnly("org.postgresql:postgresql")

  implementation(project(":polaris-persistence-nosql-api"))
  implementation(project(":polaris-persistence-nosql-maintenance-api"))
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
  runtimeOnly(project(":polaris-persistence-nosql-cassandra")) {
    capabilities {
      requireCapability("org.apache.polaris:polaris-persistence-nosql-cassandra-quarkus")
    }
    // The Admin Tool serves no health endpoints, so keep the Quarkus health extension out of it.
    // The Cassandra readiness check is an unused bean here and is removed at build time.
    exclude("io.quarkus", "quarkus-smallrye-health")
  }
  runtimeOnly(project(":polaris-persistence-nosql-dynamodb")) {
    capabilities {
      requireCapability("org.apache.polaris:polaris-persistence-nosql-dynamodb-quarkus")
    }
  }
  runtimeOnly(project(":polaris-persistence-nosql-maintenance-impl"))
  runtimeOnly(project(":polaris-persistence-nosql-metastore-maintenance"))

  implementation("io.quarkus:quarkus-jdbc-postgresql")
  implementation(enforcedPlatform(libs.quarkus.bom)) {
    // Quarkus 3.40 downgraded Jackson from 2.22 to 2.21, but we need jackson-annotations version
    // 2.22 for Jackson 3. Remove this for for the Quarkus 4 upgrade.
    exclude(group = "com.fasterxml.jackson.core", module = "jackson-annotations")
  }
  implementation("io.quarkus:quarkus-picocli")
  implementation("io.quarkus:quarkus-container-image-docker")
  implementation("io.quarkus:quarkus-cyclonedx")

  implementation(platform(libs.awssdk.bom))
  implementation("software.amazon.awssdk:apache5-client")

  implementation(project(":polaris-runtime-common"))

  compileOnly("com.fasterxml.jackson.core:jackson-annotations")
  compileOnly("com.fasterxml.jackson.core:jackson-databind")

  testImplementation(project(":polaris-runtime-test-common"))
  testFixturesApi(project(":polaris-core"))
  testFixturesImplementation(project(":polaris-runtime-test-common"))

  testFixturesApi(enforcedPlatform(libs.quarkus.bom)) {
    // Quarkus 3.40 downgraded Jackson from 2.22 to 2.21, but we need jackson-annotations version
    // 2.22 for Jackson 3. Remove this for for the Quarkus 4 upgrade.
    exclude(group = "com.fasterxml.jackson.core", module = "jackson-annotations")
  }
  testFixturesApi("io.quarkus:quarkus-junit")

  testFixturesApi(project(":polaris-container-spec-helper"))
  testFixturesApi(platform(libs.testcontainers.bom))
  testFixturesApi("org.testcontainers:testcontainers")
  testFixturesApi("org.testcontainers:testcontainers-postgresql")
  testFixturesImplementation(testFixtures(project(":polaris-persistence-nosql-mongodb")))
  testFixturesImplementation(testFixtures(project(":polaris-persistence-nosql-cassandra")))

  testRuntimeOnly("org.postgresql:postgresql")
}

quarkus {
  quarkusBuildProperties.put("quarkus.cyclonedx.runtime-only", "true")
  quarkusBuildProperties.put("quarkus.cyclonedx.schema-version", "1.6")
  quarkusBuildProperties.put("quarkus.cyclonedx.endpoint.enabled", "false")
  quarkusBuildProperties.put("quarkus.cyclonedx.embedded.enabled", "false")
  quarkusBuildProperties.put("quarkus.package.jar.type", "fast-jar")
  // Pull manifest attributes from the "main" `jar` task to get the
  // release-information into the jars generated by Quarkus.
  quarkusBuildProperties.putAll(
    provider {
      tasks
        .named("jar", Jar::class.java)
        .get()
        .manifest
        .attributes
        .map { e -> "quarkus.package.jar.manifest.attributes.\"${e.key}\"" to e.value.toString() }
        .toMap()
    },
  )
  buildForkOptions {
    maxHeapSize = "2G"
  }
}

// Configuration to expose distribution artifacts
val distributionElements =
  configurations.create("distributionElements") {
    isCanBeConsumed = true
    isCanBeResolved = false
  }

val licenseNoticeElements =
  configurations.create("licenseNoticeElements") {
    isCanBeConsumed = true
    isCanBeResolved = false
  }

// Register the quarkus app directory as an artifact
artifacts {
  add(distributionElements.name, layout.buildDirectory.dir("quarkus-app")) {
    builtBy("quarkusBuild")
    builtBy("checkDistributionLicenses")
  }
  add(licenseNoticeElements.name, layout.projectDirectory.dir("distribution"))
}

tasks.withType<Test>().configureEach {
  forkEvery = 0

  // enlarge the max heap size to avoid out of memory error
  maxHeapSize = "4g"
}
