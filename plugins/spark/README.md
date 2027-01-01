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

# Polaris Spark Plugin

This directory contains the Polaris Spark plugins. The plugins are built for specific versions of Spark:
- [Spark 3.5](./v3.5/getting-started/README.md)
- [Spark 4.0](./v4.0/getting-started/README.md)

The Polaris Spark plugin provides a SparkCatalog class, which communicates with the Polaris
REST endpoints, and provides implementations for Apache Spark's
- [TableCatalog](https://github.com/apache/spark/blob/v3.5.9/sql/catalyst/src/main/java/org/apache/spark/sql/connector/catalog/TableCatalog.java)
- [ViewCatalog](https://github.com/apache/spark/blob/v3.5.9/sql/catalyst/src/main/java/org/apache/spark/sql/connector/catalog/ViewCatalog.java)
- [SupportsNamespaces](https://github.com/apache/spark/blob/v3.5.9/sql/catalyst/src/main/java/org/apache/spark/sql/connector/catalog/SupportsNamespaces.java)

The plugin provides support for Spark 3.5 (Scala version 2.12 and 2.13) and Spark 4.0 (Scala version 2.13).

The Polaris Spark client supports catalog management for Iceberg and generic table formats,
including Delta, Hudi, and Paimon. Iceberg requests use the Iceberg REST endpoints. Generic
formats are registered through the Generic Table REST endpoints so they participate in the same
catalog listing.

The Spark Client requires at least delta 3.2.1 to work with Delta tables for Spark 3.5, and delta 4.2.0 for Spark 4.0.

## Paimon configuration

To use Paimon, add a Paimon Spark runtime compatible with the selected Spark and Scala versions to
Spark's classpath and configure a separate physical Paimon warehouse:

```shell
--conf spark.sql.catalog.<catalog-name>.paimon-warehouse=<paimon-warehouse-path>
```

The physical table is owned by the Paimon catalog at that warehouse. Polaris additionally stores a
Generic Table registration for unified discovery and `SHOW TABLES`. The Paimon catalog
implementation defaults to `org.apache.paimon.spark.SparkCatalog`; it can be overridden when
needed:

```shell
--conf spark.sql.catalog.<catalog-name>.paimon-catalog-impl=<table-catalog-class>
```

# Start Spark with local Polaris service using the Polaris Spark plugin
The following command starts a Polaris server for local testing, it runs on localhost:8181 with default
realm `POLARIS` and root credentials `root:s3cr3t`:
```shell
./gradlew run
```

Once the local server is running, you can start Spark with the Polaris Spark plugin using either the `--packages`
option with the Polaris Spark package, or the `--jars` option with the Polaris Spark JAR and the matching Iceberg Spark
runtime JAR.

The following sections explain how to build and run Spark both ways. The examples use Spark 3.5 with Scala 2.12, the
catalog name `polaris` and the Polaris version from the `version.txt` file in the root directory of the Polaris project.
Run this in that directory, and keep using the same shell:

```shell
export POLARIS_DIR=$(pwd)
export POLARIS_VERSION=$(cat version.txt)
```

For Spark 4.0 with Scala 2.13, use:
- `polaris-spark-4.0_2.13` instead of `polaris-spark-3.5_2.12`
- `iceberg-spark-runtime-4.0_2.13` instead of `iceberg-spark-runtime-3.5_2.12`
- `io.delta:delta-spark_4.0_2.13:4.2.0` instead of `io.delta:delta-spark_2.12:3.3.1`
- `plugins/spark/v4.0/spark/build/2.13/libs` instead of `plugins/spark/v3.5/spark/build/2.12/libs`

# Build and run with the Polaris Spark package
The Polaris Spark client source code is located in plugins/spark/v<spark_version>/spark. To use the Polaris Spark
package with Spark, you first need to publish it to your local Maven repository:

```shell
./gradlew publishToMavenLocal
```

Then run the following command in the directory of your Spark distribution. Spark also downloads the matching
`iceberg-spark-runtime`, because it is a dependency of the package.

```shell
bin/spark-shell \
--packages org.apache.polaris:polaris-spark-3.5_2.12:${POLARIS_VERSION},org.apache.iceberg:iceberg-aws-bundle:1.12.0,io.delta:delta-spark_2.12:3.3.1 \
--conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,io.delta.sql.DeltaSparkSessionExtension \
--conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
--conf spark.sql.catalog.polaris.warehouse=polaris \
--conf spark.sql.catalog.polaris.header.X-Iceberg-Access-Delegation=vended-credentials \
--conf spark.sql.catalog.polaris=org.apache.polaris.spark.SparkCatalog \
--conf spark.sql.catalog.polaris.uri=http://localhost:8181/api/catalog \
--conf spark.sql.catalog.polaris.credential="root:s3cr3t" \
--conf spark.sql.catalog.polaris.scope='PRINCIPAL_ROLE:ALL' \
--conf spark.sql.catalog.polaris.token-refresh-enabled=true \
--conf spark.sql.sources.useV1SourceList=''
```

# Build and run with the Polaris Spark JAR
Run `./gradlew assemble` to build the entire Polaris project without running tests. After the build completes, the
Polaris Spark JAR is `plugins/spark/v3.5/spark/build/2.12/libs/polaris-spark-3.5_2.12-<polaris_version>.jar`.

The Polaris Spark JAR does not contain Iceberg. In the directory of your Spark distribution, download the
`iceberg-spark-runtime` JAR for the `iceberg` version in `gradle/libs.versions.toml`, which is the version that the
plugin is built against:

```shell
curl -O https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.12.0/iceberg-spark-runtime-3.5_2.12-1.12.0.jar
```

To start Spark, specify both JARs with the `--jars` option, instead of the Polaris package in the `--packages` option:

```shell
bin/spark-shell \
--jars ${POLARIS_DIR}/plugins/spark/v3.5/spark/build/2.12/libs/polaris-spark-3.5_2.12-${POLARIS_VERSION}.jar,iceberg-spark-runtime-3.5_2.12-1.12.0.jar \
--packages org.apache.iceberg:iceberg-aws-bundle:1.12.0,io.delta:delta-spark_2.12:3.3.1 \
--conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,io.delta.sql.DeltaSparkSessionExtension \
--conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
--conf spark.sql.catalog.polaris.warehouse=polaris \
--conf spark.sql.catalog.polaris.header.X-Iceberg-Access-Delegation=vended-credentials \
--conf spark.sql.catalog.polaris=org.apache.polaris.spark.SparkCatalog \
--conf spark.sql.catalog.polaris.uri=http://localhost:8181/api/catalog \
--conf spark.sql.catalog.polaris.credential="root:s3cr3t" \
--conf spark.sql.catalog.polaris.scope='PRINCIPAL_ROLE:ALL' \
--conf spark.sql.catalog.polaris.token-refresh-enabled=true \
--conf spark.sql.sources.useV1SourceList=''
```

Load both JARs the same way: both with `--jars`, or both from Spark's `jars` directory. Otherwise, the plugin may not
find the Iceberg classes.

# Polaris Spark bundle JAR
The build also produces a bundle JAR, `polaris-spark-<spark_version>_<scala_version>-<polaris_version>-bundle.jar`, in
the same directory. It contains the Polaris Spark plugin and the matching `iceberg-spark-runtime`. If you use the bundle
JAR with `--jars`, do not add `iceberg-spark-runtime`.

# Current Limitations
The following describes the current limitations of the Polaris Spark client:

## General Limitations
1. Generic formats other than Delta, Hudi, and Paimon are only registered in Polaris; their
   format-specific lifecycle is not managed by the plugin.
2. Generic tables (non-Iceberg tables) do not currently support credential vending.

## Delta Table Limitations
1. Create table as select (CTAS) is not supported for Delta tables. As a result, the `saveAsTable` method of `Dataframe`
   is also not supported, since it relies on the CTAS support.
2. Create a Delta table without explicit location is not supported.
3. Rename a Delta table is not supported.
4. ALTER TABLE ... SET LOCATION is not supported for DELTA table.

## Paimon Table Limitations

1. Staged Paimon operations are not supported. This includes create-table-as-select (CTAS),
   replace-table-as-select (RTAS), and APIs such as `DataFrameWriter.saveAsTable` that use Spark's
   staged table path.
2. Renaming Paimon tables through the Polaris Spark catalog is not supported.
