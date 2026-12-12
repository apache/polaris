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
title: Deploying Polaris locally
linkTitle: Local Deployment
type: docs
weight: 200
---

Polaris can be deployed via a docker image or as a standalone process. Before starting, be sure that you've satisfied the relevant prerequisites detailed in the previous page.

## Building the Docker image
The Docker setup below runs a Polaris image that you build from the Polaris repository, so it requires a
clone of the repository (see the [prerequisites]({{% ref "../install-dependencies#git" %}})). Build the image:

```shell
cd ~/polaris
./gradlew \
  :polaris-server:assemble \
  :polaris-server:quarkusAppPartsBuild --rerun \
  :polaris-admin:assemble \
  :polaris-admin:quarkusAppPartsBuild --rerun \
  -Dquarkus.container-image.build=true
```

The standalone process described [below](#running-polaris-as-a-standalone-process) does not need a build or a clone of the repository.

## Running Polaris with Docker

To start using Polaris in Docker and launch Polaris, which is packaged with a Postgres instance, Apache Spark, and Trino.

```shell
export ASSETS_PATH=$(pwd)/getting-started/assets/
export QUARKUS_DATASOURCE_JDBC_URL=jdbc:postgresql://postgres:5432/POLARIS
export QUARKUS_DATASOURCE_USERNAME=postgres
export QUARKUS_DATASOURCE_PASSWORD=postgres
export CLIENT_ID=root
export CLIENT_SECRET=s3cr3t
docker compose -p polaris -f getting-started/assets/postgres/docker-compose-postgres.yml \
  -f getting-started/jdbc/docker-compose-bootstrap-db.yml \
  -f getting-started/jdbc/docker-compose.yml up -d
```

You should see output for some time as Polaris, Spark, and Trino build and start up. Eventually, you won’t see any more logs and see some logs relating to Spark, resembling the following:

```
spark-sql-1          | Spark Web UI available at http://8bc4de8ed854:4040
spark-sql-1          | Spark master: local[*], Application Id: local-1743745174604
spark-sql-1          | 25/04/04 05:39:38 WARN SparkSQLCLIDriver: WARNING: Directory for Hive history file: /home/spark does not exist.   History will not be available during this session.
spark-sql-1          | 25/04/04 05:39:39 WARN RESTSessionCatalog: Iceberg REST client is missing the OAuth2 server URI configuration and defaults to http://polaris:8181/api/catalogv1/oauth/tokens. This automatic fallback will be removed in a future Iceberg release.It is recommended to configure the OAuth2 endpoint using the 'oauth2-server-uri' property to be prepared. This warning will disappear if the OAuth2 endpoint is explicitly configured. See https://github.com/apache/iceberg/issues/10537
```

The Docker image pre-configures a sample catalog called `quickstart_catalog` that uses a local file system.

## Running Polaris as a Standalone Process

You can also run Polaris as a standalone process, using the pre-built binary distribution. Follow the
[Binary Distribution]({{% ref "../binary-distribution" %}}) guide to download and extract the distribution,
then run the following command from the extracted directory to start the Polaris server:

```shell
bin/server
```

You should see output for some time as Polaris starts up. Eventually, you won’t see any more logs and should see messages that resemble the following:

```
INFO  [io.quarkus] [,] [,,,] (main) Apache Polaris Server <version> on JVM (powered by Quarkus <version>) started in 1.911s. Listening on: http://0.0.0.0:8181. Management interface listening on http://0.0.0.0:8182.
INFO  [io.quarkus] [,] [,,,] (main) Profile prod activated.
INFO  [io.quarkus] [,] [,,,] (main) Installed features: [...]
```

At this point, Polaris is running.

By default, the standalone Polaris server stores entities only in-memory. This means that any entities that you define will be destroyed when Polaris is shut down.
For more information on how to configure Polaris for production usage, see the [docs]({{% relref "../../configuration/configuring-polaris-for-production" %}}).

When Polaris starts with the in-memory metastore, it bootstraps the `POLARIS` realm and prints the generated root principal credentials to the standard output, in a line that resembles the following:

```
realm: POLARIS root principal credentials: <CLIENT_ID>:<CLIENT_SECRET>
```

Use these values for the `CLIENT_ID` and `CLIENT_SECRET` in the rest of this tutorial. To choose the root credentials yourself, for example `root` and `s3cr3t`, set the `POLARIS_BOOTSTRAP_CREDENTIALS` environment variable when starting the server:

```shell
POLARIS_BOOTSTRAP_CREDENTIALS=POLARIS,root,s3cr3t bin/server
```

The tutorials that follow create catalogs on the local file system, for example
`file:///var/tmp/quickstart_catalog/`. The binary distribution rejects such catalogs by default, because
it only allows the `S3`, `GCS` and `AZURE` storage types. To use them, add the following properties to
`server/config/application.properties` in the extracted distribution (see
[Configuring Polaris]({{% ref "../../configuration/configuring-polaris" %}})), then restart the server:

```properties
polaris.features."ALLOW_INSECURE_STORAGE_TYPES"=true
polaris.features."SUPPORTED_CATALOG_STORAGE_TYPES"=["FILE","S3","GCS","AZURE"]
polaris.readiness.ignore-severe-issues=true
polaris.features."DROP_WITH_PURGE_ENABLED"=true
```

{{< alert warning >}}
These settings are meant for local testing only. They allow insecure storage types and let Polaris
start even if severe security risks are detected.
{{< /alert >}}

{{< alert note >}}
If you are working from a clone of the Polaris repository, you can instead start Polaris with
`./gradlew run`. That command already enables the settings above and sets the root principal
credentials to `root` and `s3cr3t` for the `CLIENT_ID` and `CLIENT_SECRET`, respectively.
{{< /alert >}}

### Installing Apache Spark and Trino Locally for Testing

#### Apache Spark

If you want to connect to Polaris with [Apache Spark](https://spark.apache.org/), you'll need to start by cloning Spark. As in the [prerequisites]({{% ref "../install-dependencies#git" %}}), make sure [git](https://git-scm.com/) is installed first.

Then, clone Spark and check out a versioned branch. This guide uses [Spark 3.5](https://spark.apache.org/releases/spark-release-3-5-0.html).

```shell
git clone --branch branch-3.5 https://github.com/apache/spark.git ~/spark
```

#### Trino
If you want to connect to Polaris with [Trino](https://trino.io/), it is recommended to set up a test instance of Trino using Docker. As in the [prerequisites]({{% ref "../install-dependencies#docker" %}}), make sure [Docker](https://www.docker.com/) is installed first

```shell
docker run --name trino -d -p 8080:8080 trinodb/trino
```

## Next Steps
Congrats, you now have a running instance of Polaris! For further information regarding how to use Polaris,
check out the [Creating a Catalog]({{% ref "../creating-a-catalog" %}}) and
[Using Polaris]({{% ref "../using-polaris" %}}) pages.
