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

import org.apache.polaris.gradle.licenses.LicenseChecksExtension
import org.apache.polaris.gradle.licenses.LicenseChecksPlugin

// Keep the wrapper and Licensee on this applied script's classpath. Loading them through the
// project's plugins block combines Maven/Plexus dependencies with Quarkus and breaks model loading.
buildscript {
  repositories {
    mavenCentral()
    gradlePluginPortal()
  }
  dependencies { classpath("org.apache.polaris.build:polaris-license-check-plugin") }
}

apply<LicenseChecksPlugin>()

extensions.configure<LicenseChecksExtension>("licenseChecks") {
  policyFrom(layout.settingsDirectory.file("gradle/license-policy.json"))
}

// Quarkus-generated SBOM, consumed by the binary archive SBOM finalizers in the distribution
// project.
configurations.create("nativeSbomElements") {
  isCanBeConsumed = true
  isCanBeResolved = false
  outgoing.artifact(layout.buildDirectory.file("quarkus-run-cyclonedx.json")) {
    builtBy("quarkusBuild")
  }
}
