---
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
title: "Apache Polaris 1.9.1"
linkTitle: "1.9.1"
release_version: "1.9.1"
release_date: "2026-11-29"
weight: -10901
hide_summary: true
type: downloads
menus:
  main:
    parent: releases
    weight: -10901
    identifier: releases-1.9.1
---

Released on November 29th, 2026.

### Downloads

| Artifact                                                                                                                                                                              | PGP Sig                                                                                                                            | SHA-512                                                                                                                                  |
|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------|------------------------------------------------------------------------------------------------------------------------------------------|
| [source tar.gz](https://archive.apache.org/dist/polaris/1.9.1/apache-polaris-1.9.1.tar.gz)                                                                                                   | [.asc](https://archive.apache.org/dist/polaris/1.9.1/apache-polaris-1.9.1.tar.gz.asc)                                                     | [.sha512](https://archive.apache.org/dist/polaris/1.9.1/apache-polaris-1.9.1.tar.gz.sha512)                                                     |
| [binary tgz](https://archive.apache.org/dist/polaris/1.9.1/polaris-bin-1.9.1.tgz)                                                                                                            | [.asc](https://archive.apache.org/dist/polaris/1.9.1/polaris-bin-1.9.1.tgz.asc)                                                           | [.sha512](https://archive.apache.org/dist/polaris/1.9.1/polaris-bin-1.9.1.tgz.sha512)                                                           |
| [binary zip](https://archive.apache.org/dist/polaris/1.9.1/polaris-bin-1.9.1.zip)                                                                                                            | [.asc](https://archive.apache.org/dist/polaris/1.9.1/polaris-bin-1.9.1.zip.asc)                                                           | [.sha512](https://archive.apache.org/dist/polaris/1.9.1/polaris-bin-1.9.1.zip.sha512)                                                           |
| [Spark 3.5 with Scala 2.12 Client Jar](https://repo1.maven.org/maven2/org/apache/polaris/polaris-spark-3.5_2.12/1.9.1/polaris-spark-3.5_2.12-1.9.1-bundle.jar)                        | [.asc](https://repo1.maven.org/maven2/org/apache/polaris/polaris-spark-3.5_2.12/1.9.1/polaris-spark-3.5_2.12-1.9.1-bundle.jar.asc) | [.sha512](https://repo1.maven.org/maven2/org/apache/polaris/polaris-spark-3.5_2.12/1.9.1/polaris-spark-3.5_2.12-1.9.1-bundle.jar.sha512) |
| [Spark 3.5 with Scala 2.13 Client Jar](https://repo1.maven.org/maven2/org/apache/polaris/polaris-spark-3.5_2.13/1.9.1/polaris-spark-3.5_2.13-1.9.1-bundle.jar)                        | [.asc](https://repo1.maven.org/maven2/org/apache/polaris/polaris-spark-3.5_2.13/1.9.1/polaris-spark-3.5_2.13-1.9.1-bundle.jar.asc) | [.sha512](https://repo1.maven.org/maven2/org/apache/polaris/polaris-spark-3.5_2.13/1.9.1/polaris-spark-3.5_2.13-1.9.1-bundle.jar.sha512) |
| [Spark 4.0 with Scala 2.13 Client Jar](https://repo1.maven.org/maven2/org/apache/polaris/polaris-spark-4.0_2.13/1.9.1/polaris-spark-4.0_2.13-1.9.1-bundle.jar)                        | [.asc](https://repo1.maven.org/maven2/org/apache/polaris/polaris-spark-4.0_2.13/1.9.1/polaris-spark-4.0_2.13-1.9.1-bundle.jar.asc) | [.sha512](https://repo1.maven.org/maven2/org/apache/polaris/polaris-spark-4.0_2.13/1.9.1/polaris-spark-4.0_2.13-1.9.1-bundle.jar.sha512) |

### Release Notes

This is a maintenance release on the 1.9.0 release.
- Updated the UBI9 OpenJDK 21 runtime Docker base image to 1.24-5 (OpenJDK 21.0.13.1.2, [#6188](https://github.com/apache/polaris/pull/6188))
