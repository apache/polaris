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

import licenses.LicenseNoticeMerge
import publishing.PublishingHelperPlugin
import publishing.digestTaskOutputs
import publishing.signTaskOutputs

plugins {
  id("distribution")
  id("signing")
  id("polaris-spotless")
  id("polaris-reproducible")
}

description = "Apache Polaris Binary Distribution"

apply<PublishingHelperPlugin>()

val adminProject = project(":polaris-admin")
val serverProject = project(":polaris-server")

// Configurations to resolve artifacts from other projects
val adminDistribution =
  configurations.create("adminDistribution") {
    isCanBeConsumed = false
    isCanBeResolved = true
  }

val serverDistribution =
  configurations.create("serverDistribution") {
    isCanBeConsumed = false
    isCanBeResolved = true
  }

val adminSbom = configurations.create("adminSbom") { isCanBeConsumed = false }
val serverSbom = configurations.create("serverSbom") { isCanBeConsumed = false }

val licenseNotice =
  configurations.create("licenseNotice") {
    isCanBeConsumed = false
    isCanBeResolved = true
  }

dependencies {
  adminSbom(project(":polaris-admin", "nativeSbomElements"))
  serverSbom(project(":polaris-server", "nativeSbomElements"))
  adminDistribution(project(":polaris-admin", "distributionElements"))
  serverDistribution(project(":polaris-server", "distributionElements"))
  licenseNotice(project(":polaris-admin", "licenseNoticeElements"))
  licenseNotice(project(":polaris-server", "licenseNoticeElements"))
}

val licenseNoticeMerge =
  tasks.register<LicenseNoticeMerge>("licenseNoticeMerge") { sourceLicenseNotice = licenseNotice }

tasks.named("assembleDist").configure { dependsOn(licenseNoticeMerge) }

distributions {
  main {
    distributionBaseName.set("polaris-bin")
    contents {
      // Copy admin distribution contents
      into("admin") { from(adminDistribution) { exclude("quarkus-app-dependencies.txt") } }

      // Copy server distribution contents
      into("server") { from(serverDistribution) { exclude("quarkus-app-dependencies.txt") } }

      // Copy scripts to bin directory
      into("bin") {
        from("bin/server")
        from("bin/admin")
      }

      // Copy configuration file templates
      into("admin/config") { from("admin/config") }
      into("server/config") { from("server/config") }

      from("README.md")
      from(licenseNoticeMerge)
    }
  }
}

val distTar = tasks.named<Tar>("distTar") { compression = Compression.GZIP }

val distZip = tasks.named<Zip>("distZip") {}

digestTaskOutputs(distTar)

digestTaskOutputs(distZip)

signTaskOutputs(distTar)

signTaskOutputs(distZip)

apply(from = "../distribution-license-checks.gradle.kts")

listOf("finalizeDistZipSbom", "finalizeDistTarSbom").forEach { name ->
  val sbomTask = tasks.named(name)
  digestTaskOutputs(sbomTask)
  signTaskOutputs(sbomTask)
}
