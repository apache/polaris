<!--
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Polaris license-check plugin

This included build contains the Licensee-based license checks and the generation of the
CycloneDX SBOMs that are published with Polaris releases. This document describes the SBOM
generation. The user-facing description of the published SBOMs is in
`site/content/in-dev/unreleased/getting-started/binary-distribution.md`.

## Terms

- **Producer**: the tool that generates the initial SBOM. For the server and admin tool, the
  `quarkus-cyclonedx` extension writes `build/quarkus-run-cyclonedx.json` during `quarkusBuild`.
  For the Spark client bundles, the CycloneDX Gradle plugin's `cyclonedxDirectBom` task describes
  the `runtimeClasspath`.
- **Producer SBOM**: that initial document. It is a build-local input and is not published.
- **Finalizing**: turning a producer SBOM into the published SBOM for one release artifact (a
  Spark bundle JAR, or the binary ZIP or TAR). The finalize tasks bind the document to the
  artifact's actual bytes, as described below.

## Why the producer SBOMs are rewritten

The producer SBOMs describe what the build resolved, not the file that is published:

- they do not contain the SHA-256 of the published artifact, so nothing ties them to it;
- the Spark producer lists the whole `runtimeClasspath`, not only the JARs that Shadow put into
  the bundle;
- the Quarkus SBOMs describe one application each, while the binary archives contain two
  applications plus scripts and license files;
- they contain values that change on every build (timestamp, serial number, build-system
  details), and the Polaris VCS reference depends on the checkout's Git remote;
- Quarkus can report a SHA-256 that differs from the JAR it puts into the application. For
  example, with Quarkus 3.40.1.2 the server SBOM reports a SHA-256 for
  `opentelemetry-exporter-otlp` 1.62.0 that matches neither the JAR in `quarkus-app/lib/main` nor
  the JAR on Maven Central; both of those are identical.

Generation stays with the producers; the finalize tasks only select, rebind and annotate what the
producers report.

## Tasks

`assemble` and `check` produce the Spark and binary distribution SBOMs, because both already
build the bundle JARs and archives; finalizing the SBOMs only adds hashing. Staging the Spark SBOMs
for a release (`stageSparkSboms`) is explicit.

- `:polaris-spark-S_C:finalizeDistributionSbom` writes
  `plugins/spark/vS/spark/build/reports/sbom/polaris-spark-S_C-V-bundle.jar.cdx.json`. The SBOM is
  attached to the project's Maven publications with classifier `bundle-sbom-cyclonedx` and
  extension `json`, so it is signed like the other publication artifacts.
- `stageSparkSboms` copies each Spark SBOM, its SHA-512 checksum and, with `-Prelease` or
  `-PsignArtifacts`, its signature to `build/spark-sboms/PROJECT`. Without a project prefix, it
  runs for all Spark variants. The release workflow copies these files to the Apache distribution
  directory.
- `:polaris-distribution:assembleDistributionSboms` runs `finalizeDistZipSbom` and
  `finalizeDistTarSbom`, which write `polaris-bin-V.zip.cdx.json` and `polaris-bin-V.tgz.cdx.json`
  next to the archives in `runtime/distribution/build/distributions`. Their checksums and
  signatures are created by the same helpers as for the archives (`digestTaskOutputs`,
  `signTaskOutputs`). The finalize tasks depend on `checkDistributionLicenses`, which `check`
  runs anyway.

## Spark bundle SBOMs

`FinalizeDistributionSbom` and `SbomCore.forDistribution` transform the producer SBOM:

1. The root component becomes the bundle JAR: Maven identity with classifier `bundle`, the
   SHA-256 of the built JAR, and the VCS reference `https://github.com/apache/polaris`.
2. The components are replaced by the JARs that Shadow actually included
   (`ShadowJar.includedDependencies`), including Polaris's own JARs. Each is matched to the
   producer component by its Maven coordinates; the build fails if there is no match or more than
   one. Because these JARs are merged into the bundle, their own SHA-256 is recorded in the
   property `distribution:input:sha256` rather than as a component hash.
3. Dependency relationships are kept only between included JARs. A relationship whose targets were
   all removed is dropped, so that it does not claim that a JAR has no dependencies.
4. Timestamp, serial number and build-system details are removed. The composition is set to
   `unknown`.
5. If `vexUrl` is set, a BOM-level `exploitability-statement` external reference to that URL is
   added. The referenced document is neither fetched nor hash-pinned.

JARs that are themselves bundles, such as the Iceberg Spark runtime, are not scanned. Shadow
minimization is rejected, because the included JARs would then not be included in full.

## Binary distribution SBOMs

`FinalizeBinaryArchiveSbom`, `QuarkusInputs` and `ArchiveSbom` combine the admin and server
producer SBOMs with the built archive:

1. Every file in the archive is hashed.
2. For each application, every component with a file location (`evidence.occurrences`) gets the
   SHA-256 of that file in the application's `quarkus-app` directory. If Quarkus reported a
   different SHA-256, the reported values are kept in the property `distribution:producer:hashes`.
   The build fails if a location is missing or outside `quarkus-app`, or if two locations of the
   same component contain different bytes.
3. The build fails if any of these files differs from the file at the same path in the archive.
   This is the check that matters for the published SBOM; a differing producer hash alone does not
   fail the build, because it does not describe a file that Polaris ships.
4. Each application becomes a component (`polaris-admin`, `polaris-server`). Component references
   get the prefix `urn:polaris:archive:APP:` and locations the archive path, so a JAR in both
   applications is listed once per application. Relationships stay within each application.
5. Components that Quarkus reports as bundled inside another JAR are kept without a hash, with the
   reference of that JAR in the property `distribution:contained-in`.
   Quarkus's `quarkus-app-dependencies.txt` component is dropped.
6. All other archive files are added as file components with their SHA-256. The root component is
   the archive with its SHA-256. The composition is set to `unknown`.
7. If `vexUrl` is set, a BOM-level `exploitability-statement` external reference to that URL is
   added. The referenced document is neither fetched nor hash-pinned.

## Component layout

All finalized SBOMs list their components in the document's top-level `components`; the root
component in `metadata.component` has none. Scanners such as Trivy do not read nested components.
A component that belongs to another component than the root, such as a JAR of `polaris-server`,
has the reference of that component in the property `distribution:contained-in`.

## VEX link

The binary distribution SBOMs link to the OpenVEX document of the separately maintained Polaris
assessments of CVEs in dependencies, at
`https://polaris.apache.org/community/dependency-cves/polaris.openvex.json`, using a BOM-level
`exploitability-statement` external reference. Generation writes only the URL; it does not fetch or
embed assessments, or pin the mutable document's hash. The OpenVEX document is linked rather than
the CycloneDX one, because scanners that apply CycloneDX VEX to an SBOM, such as Trivy, require it to
refer to the SBOM by BOM-Link, and the assessments refer to the assessed artifacts by package URL.
The Spark bundle SBOMs do not link to the assessments, because they do not cover the Spark bundles.

## License checks

The SBOMs are informational. License policy is enforced by the Licensee checks and the
`LICENSE`/`NOTICE` attribution checks of this plugin, which run before publishing. SBOM
finalization does not evaluate the license data in the SBOMs.

## Implementation notes

- This included build keeps the CycloneDX and Licensee dependencies on the classpath of the
  applied scripts (`runtime/licensee.gradle.kts`, `plugins/spark/licensee.gradle.kts`,
  `runtime/distribution-license-checks.gradle.kts`), not on the build-logic classpath.
- `polaris-spark-license-checks.gradle.kts` in build-logic passes the Shadow inputs to
  `configureDistributionSbom()` through the `sbomShadow` extra property. Only Gradle providers and
  plain maps cross this boundary, because the two sides use different classloaders. The SHA-512
  task (`digestDistributionSbom`) is registered in build-logic, because `GenerateDigest` is only
  visible there.
- `SbomCore`, `FinalizeDistributionSbom`, `SbomSubject`, `PackageKind`, parts of
  `DistributionSbom`, and the tests `SbomCoreTest` and `DistributionSbomTaskTest` are adapted from
  [Project Nessie](https://projectnessie.org/). They are listed in the Project Nessie section of
  the `LICENSE` file.
- Shadow input metadata uses absolute paths, which limits build-cache reuse across checkouts.
  Configuration-cache reuse is supported.
- The Quarkus producer settings (`quarkus.cyclonedx.*`) are in `runtime/admin/build.gradle.kts`
  and `runtime/server/build.gradle.kts`; the producer SBOM is exposed to the distribution project
  through the `nativeSbomElements` configuration.
