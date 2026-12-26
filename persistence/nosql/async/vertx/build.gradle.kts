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
  id("org.kordamp.gradle.jandex")
  id("polaris-server")
}

description = "Polaris async execution - Vert.x"

dependencies {
  implementation(project(":polaris-async-api"))

  implementation(libs.slf4j.api)
  implementation(libs.guava)

  compileOnly(enforcedPlatform(libs.quarkus.bom)) {
    // Quarkus 3.40 downgraded Jackson from 2.22 to 2.21, but we need jackson-annotations version
    // 2.22 for Jackson 3. Remove this for for the Quarkus 4 upgrade.
    exclude(group = "com.fasterxml.jackson.core", module = "jackson-annotations")
  }
  compileOnly("io.vertx:vertx-core")
  compileOnly("org.eclipse.microprofile.context-propagation:microprofile-context-propagation-api")

  compileOnly(platform(libs.jackson3.bom))
  compileOnly("tools.jackson.core:jackson-databind")

  compileOnly(libs.jakarta.annotation.api)
  compileOnly(libs.jspecify)
  compileOnly(libs.jakarta.validation.api)
  compileOnly(libs.jakarta.inject.api)
  compileOnly(libs.jakarta.enterprise.cdi.api)

  testFixturesApi(libs.jspecify)
  testFixturesApi(libs.jakarta.annotation.api)
  testFixturesApi(libs.jakarta.validation.api)
  testFixturesApi(libs.jakarta.inject.api)
  testFixturesApi(libs.jakarta.enterprise.cdi.api)

  testFixturesApi(enforcedPlatform(libs.quarkus.bom)) {
    // Quarkus 3.40 downgraded Jackson from 2.22 to 2.21, but we need jackson-annotations version
    // 2.22 for Jackson 3. Remove this for for the Quarkus 4 upgrade.
    exclude(group = "com.fasterxml.jackson.core", module = "jackson-annotations")
  }
  testFixturesApi("io.vertx:vertx-core")
  testFixturesApi(
    "org.eclipse.microprofile.context-propagation:microprofile-context-propagation-api",
  )

  testImplementation(testFixtures(project(":polaris-async-api")))
  testRuntimeOnly("io.smallrye:smallrye-context-propagation")
  testRuntimeOnly("io.smallrye.config:smallrye-config")

  testCompileOnly(platform(libs.jackson.bom))
  testCompileOnly("com.fasterxml.jackson.core:jackson-databind")
}

tasks.withType<Javadoc> {
  isFailOnError = false
  options.memberLevel = JavadocMemberLevel.PACKAGE
}
