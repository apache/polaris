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
Title: Polaris Spark Client
type: docs
weight: 650
---

Polaris provides a Spark client to manage non-Iceberg tables through [Generic Tables]({{% ref "generic-table.md" %}}).

{{< alert note >}}
The Spark client can manage Iceberg tables and non-Iceberg tables.

Users who only use Iceberg tables do not need to use this client and can use the Iceberg-provided Spark client.
{{< /alert >}}

This page documents how to connect Spark with Polaris Service using the Polaris Spark client.

## Quick Start with Local Polaris Service
If you want to quickly try out the functionality with a local Polaris service, simply check out the Polaris repo
and follow the instructions in the Spark plugin getting-started
[README](https://github.com/apache/polaris/blob/main/plugins/spark/v3.5/getting-started/README.md).

Check out the Polaris repo:
```shell
git clone https://github.com/apache/polaris.git ~/polaris
```

## Compatibility

The Polaris Spark client is built for one Spark version, one Scala version and one Iceberg version.
At runtime, use the `iceberg-spark-runtime` of the same Iceberg version. With other Iceberg versions,
even basic statements such as `SHOW TABLES` can fail.

| Polaris              | Spark | Scala      | Iceberg |
|----------------------|-------|------------|---------|
| 1.9.0, 1.9.1, 1.10.0 | 3.5   | 2.12, 2.13 | 1.12.0  |
| 1.9.0, 1.9.1, 1.10.0 | 4.0   | 2.13       | 1.12.0  |
| 1.6.0, 1.7.0, 1.8.0  | 3.5   | 2.12, 2.13 | 1.11.0  |
| 1.6.0, 1.7.0, 1.8.0  | 4.0   | 2.13       | 1.11.0  |

For other releases, see the `iceberg-spark-runtime` dependency in the POM of the
`org.apache.polaris:polaris-spark-<spark-version>_<scala-version>` artifact on
[Maven Central](https://repo1.maven.org/maven2/org/apache/polaris/).

To use Delta, Hudi or Paimon tables, also add the library for that table format. The Polaris Spark
client is tested with these versions:

| Table format | Spark 3.5                                                         | Spark 4.0                                         |
|--------------|-------------------------------------------------------------------|---------------------------------------------------|
| Delta        | `io.delta:delta-spark_<scala-version>:3.3.1`                      | `io.delta:delta-spark_4.0_2.13:4.2.0`             |
| Hudi         | `org.apache.hudi:hudi-spark3.5-bundle_<scala-version>:1.1.1`      | `org.apache.hudi:hudi-spark4.0-bundle_2.13:1.1.1` |
| Paimon       | `org.apache.paimon:paimon-spark-3.5_2.12:1.4.1` (Scala 2.12 only) | Not tested                                        |

Creating Delta tables currently fails with Delta 4.3.0 and later, see
[issue #6482](https://github.com/apache/polaris/issues/6482).

## Start Spark against a Deployed Polaris Service
Before starting, ensure that the deployed Polaris service supports Generic Tables, and that Spark 3.5 (version 3.5.3 or later)
or Spark 4.0 (version 4.0.2 or later) is installed.
Spark 3.5.6 is recommended, and you can follow the instructions below to get a Spark 3.5.6 distribution.
```shell
cd ~
wget https://www.apache.org/dyn/closer.lua/spark/spark-3.5.6/spark-3.5.6-bin-hadoop3.tgz?action=download
mkdir spark-3.5
tar xzvf spark-3.5.6-bin-hadoop3.tgz -C spark-3.5 --strip-components=1
cd spark-3.5
```

### Connecting with Spark using the Polaris Spark Client
Spark can either download the Polaris Spark client and its dependencies from Maven Central, using `--packages`, or use
local JAR files, using `--jars`.

#### Using `--packages`
The following CLI command starts Spark 3.5 with Scala 2.12 and connects to the deployed Polaris service using
a released Polaris Spark client. The matching `iceberg-spark-runtime` is a dependency of the Polaris Spark client, so
Spark downloads it automatically.

```shell
bin/spark-shell \
--packages org.apache.polaris:polaris-spark-3.5_2.12:1.10.0,org.apache.iceberg:iceberg-aws-bundle:1.12.0,io.delta:delta-spark_2.12:3.3.1 \
--conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,io.delta.sql.DeltaSparkSessionExtension \
--conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
--conf spark.sql.catalog.<spark-catalog-name>.warehouse=<polaris-catalog-name> \
--conf spark.sql.catalog.<spark-catalog-name>.header.X-Iceberg-Access-Delegation=vended-credentials \
--conf spark.sql.catalog.<spark-catalog-name>=org.apache.polaris.spark.SparkCatalog \
--conf spark.sql.catalog.<spark-catalog-name>.uri=<polaris-service-uri> \
--conf spark.sql.catalog.<spark-catalog-name>.credential='<client-id>:<client-secret>' \
--conf spark.redaction.regex='(?i)secret|password|token|access[.]?key|credential' \
--conf spark.sql.catalog.<spark-catalog-name>.scope='PRINCIPAL_ROLE:ALL' \
--conf spark.sql.catalog.<spark-catalog-name>.token-refresh-enabled=true
```

The `spark.redaction.regex` line redacts the `credential` secret from the Spark UI and logs, since
Spark's default redaction pattern does not cover `credential`. Newer Spark releases redact this key
by default; the line keeps it redacted on earlier versions.

For Spark 4.0, replace the `--packages` option with:

```shell
--packages org.apache.polaris:polaris-spark-4.0_2.13:1.10.0,org.apache.iceberg:iceberg-aws-bundle:1.12.0,io.delta:delta-spark_4.0_2.13:4.2.0 \
```

The `spark-catalog-name` is the catalog name you will use with Spark, and `polaris-catalog-name` is the catalog name used
by Polaris service, for simplicity, you can use the same name.

Replace the `polaris-service-uri` with the uri of the deployed Polaris service. For example, with a locally deployed
Polaris service, the uri would be `http://localhost:8181/api/catalog`.

For `client-id` and `client-secret` values, you can refer to [Using Polaris]({{% ref "getting-started/using-polaris" %}})
for more details.

#### Using `--jars`
With `--jars`, pass both the Polaris Spark client JAR and the `iceberg-spark-runtime` JAR of the matching Iceberg version.
For Spark 3.5 with Scala 2.12, download them from Maven Central:

```shell
curl -O https://repo1.maven.org/maven2/org/apache/polaris/polaris-spark-3.5_2.12/1.10.0/polaris-spark-3.5_2.12-1.10.0.jar
curl -O https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.12.0/iceberg-spark-runtime-3.5_2.12-1.12.0.jar
```

Then replace the `--packages` option of the command above with these options:

```shell
--jars polaris-spark-3.5_2.12-1.10.0.jar,iceberg-spark-runtime-3.5_2.12-1.12.0.jar \
--packages org.apache.iceberg:iceberg-aws-bundle:1.12.0,io.delta:delta-spark_2.12:3.3.1 \
```

For Spark 4.0:

```shell
curl -O https://repo1.maven.org/maven2/org/apache/polaris/polaris-spark-4.0_2.13/1.10.0/polaris-spark-4.0_2.13-1.10.0.jar
curl -O https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.0_2.13/1.12.0/iceberg-spark-runtime-4.0_2.13-1.12.0.jar
```

```shell
--jars polaris-spark-4.0_2.13-1.10.0.jar,iceberg-spark-runtime-4.0_2.13-1.12.0.jar \
--packages org.apache.iceberg:iceberg-aws-bundle:1.12.0,io.delta:delta-spark_4.0_2.13:4.2.0 \
```

{{< alert note >}}
- Load the Polaris Spark client and `iceberg-spark-runtime` the same way: both with `--jars`, both with `--packages`, or
  both from Spark's `jars` directory. Otherwise, the Polaris Spark client may not find the Iceberg classes.
- Polaris 1.9.1 and earlier: the Polaris Spark client also needs the `polaris-core` JAR of the same version. Add it to
  `--jars`, or use `--packages` or the bundle JAR described below.
{{< /alert >}}

Polaris also publishes a bundle JAR, `polaris-spark-<spark-version>_<scala-version>-<polaris-version>-bundle.jar`, which
contains the Polaris Spark client and the matching `iceberg-spark-runtime`. If you use the bundle JAR, do not add
`iceberg-spark-runtime`.

#### Using PySpark
You can also start the connection by programmatically initializing a SparkSession, following is an example with PySpark:
```python
from pyspark.sql import SparkSession

spark = SparkSession.builder
  .config("spark.jars.packages", "org.apache.polaris:polaris-spark-3.5_2.12:1.10.0,org.apache.iceberg:iceberg-aws-bundle:1.12.0,io.delta:delta-spark_2.12:3.3.1")
  .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
  .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,io.delta.sql.DeltaSparkSessionExtension")
  .config("spark.sql.catalog.<spark-catalog-name>", "org.apache.polaris.spark.SparkCatalog")
  .config("spark.sql.catalog.<spark-catalog-name>.uri", <polaris-service-uri>)
  .config("spark.sql.catalog.<spark-catalog-name>.token-refresh-enabled", "true")
  .config("spark.sql.catalog.<spark-catalog-name>.credential", "<client-id>:<client_secret>")
  .config("spark.redaction.regex", "(?i)secret|password|token|access[.]?key|credential")
  .config("spark.sql.catalog.<spark-catalog-name>.warehouse", <polaris_catalog_name>)
  .config("spark.sql.catalog.polaris.scope", 'PRINCIPAL_ROLE:ALL')
  .config("spark.sql.catalog.polaris.header.X-Iceberg-Access-Delegation", 'vended-credentials')
  .getOrCreate()
```
Similar as the CLI command, make sure the corresponding fields are replaced correctly.

### Create tables with Spark
After Spark is started, you can use it to create and access Iceberg and Delta tables.

The example below assumes FILE storage is enabled and the Polaris catalog's default base location
and allowed location are both `file:///tmp/var/delta_tables`, with namespaces using their default
locations. Adjust the table location to match your catalog and namespace configuration.

```python
spark.sql("USE polaris")
spark.sql("CREATE NAMESPACE IF NOT EXISTS DELTA_NS")
spark.sql("CREATE NAMESPACE IF NOT EXISTS DELTA_NS.PUBLIC")
spark.sql("USE NAMESPACE DELTA_NS.PUBLIC")
spark.sql("""CREATE TABLE IF NOT EXISTS PEOPLE (
    id int, name string)
USING delta LOCATION 'file:///tmp/var/delta_tables/DELTA_NS/PUBLIC/people';
""")
```

## Connecting with Spark using local Polaris Spark client jar
If you would like to use a version of the Spark client that is currently not yet released, you can
build a Spark client jar locally from source. Please check out the Polaris repo and refer to the Spark plugin
[README](https://github.com/apache/polaris/blob/main/plugins/spark/README.md) for detailed instructions.

## Current Limitations
The following describes the current limitations of the Polaris Spark client:

### General Limitations
1. The Polaris Spark client only supports Iceberg, Delta, Hudi and Paimon tables. It does not support other table formats like CSV, JSON, etc.
2. Generic tables (non-Iceberg tables) APIs do not currently support credential vending.

### Delta Table Limitations
1. Create table as select (CTAS) is not supported for Delta tables. As a result, the `saveAsTable` method of `Dataframe`
   is also not supported, since it relies on the CTAS support.
2. Creating a Delta table without an explicit location is not supported.
3. Renaming a Delta table is not supported.
4. ALTER TABLE ... SET LOCATION is not supported for DELTA table.
5. Delta table locations follow the [Generic Table location restrictions]({{% ref "generic-table.md" %}}):
   they must be within the catalog's allowed locations and, by default, the parent namespace location.
   The catalog property `polaris.config.allow.unstructured.table.location=true` removes only the namespace-location constraint.
