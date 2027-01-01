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
linkTitle: "Storage: S3-compatible"
title: "Getting Started with Apache Polaris and S3-compatible Storage"
description: "Uses S3-compatible object storage, with and without STS, and Apache Spark as the query engine."
weight: 200
tags:
   - s3
   - object storage
cascade:
    type: guides
menus:
    main:
        parent: Guides
        weight: 200
---

## Overview

This example uses [RustFS](https://rustfs.com/) as an S3-compatible storage provider with Polaris,
because the Polaris quickstart and regression tests already use it.
Other S3-compatible stores work the same way, depending on whether they implement the STS API.

It shows the two ways Polaris works with S3-compatible storage:

* [With STS](#credential-vending-with-sts): Polaris obtains temporary credentials from the STS API
  of the storage and vends them to clients.
* [Without STS](#static-credentials-without-sts): for storage that does not implement the STS API,
  clients use their own static S3 credentials.

The `docker-compose.yml` file creates one catalog for each case:
`quickstart_catalog` and `quickstart_catalog_no_sts`.

Spark is used as a query engine. This example assumes a local Spark installation.
See the [Spark Notebooks Example](../spark) for a more advanced Spark setup.

Notes about specific S3-compatible storage implementations are in the
[S3 documentation](/releases/latest/getting-started/creating-a-catalog/s3/).

## Starting the Example

1. Build the Polaris server image if it's not already present locally:

    ```shell
    ./gradlew \
       :polaris-server:assemble \
       :polaris-server:quarkusAppPartsBuild --rerun \
       -Dquarkus.container-image.build=true
    ```

2. Start the docker compose group by running the following command from the root of the repository:

    ```shell
    docker compose -f site/content/guides/s3-compatible/docker-compose.yml up
    ```

## Credential Vending With STS

### Connecting From Spark

```shell
bin/spark-sql \
    --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.12.0,org.apache.iceberg:iceberg-aws-bundle:1.12.0 \
    --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
    --conf spark.sql.catalog.polaris=org.apache.iceberg.spark.SparkCatalog \
    --conf spark.sql.catalog.polaris.type=rest \
    --conf spark.sql.catalog.polaris.uri=http://localhost:8181/api/catalog \
    --conf spark.sql.catalog.polaris.token-refresh-enabled=false \
    --conf spark.sql.catalog.polaris.warehouse=quickstart_catalog \
    --conf spark.sql.catalog.polaris.scope=PRINCIPAL_ROLE:ALL \
    --conf spark.sql.catalog.polaris.header.X-Iceberg-Access-Delegation=vended-credentials \
    --conf spark.sql.catalog.polaris.credential=root:s3cr3t
```

Note: `s3cr3t` is defined as the password for the `root` user in the `docker-compose.yml` file.

### Running Queries

Run inside the Spark SQL shell:

```sql
USE polaris;

CREATE NAMESPACE ns;

CREATE TABLE ns.t1 AS SELECT 'abc';

SELECT * FROM ns.t1;
-- abc
```

### How It Works

The Spark configuration contains the `X-Iceberg-Access-Delegation` header and no S3 credentials.
Polaris obtains temporary credentials restricted to the table location from the STS API of
RustFS and vends them to Spark.

The catalog storage configuration has no `roleArn`. RustFS then issues the temporary credentials for
the user that Polaris connects with, restricted by the session policy that Polaris sends. Some other
S3-compatible stores work the same way. AWS is different: `AssumeRole` on AWS STS requires a role
ARN, so a catalog on AWS S3 has to set `roleArn`.

## Static Credentials Without STS

### Connecting From Spark

```shell
bin/spark-sql \
    --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.12.0,org.apache.iceberg:iceberg-aws-bundle:1.12.0 \
    --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
    --conf spark.sql.catalog.polaris=org.apache.iceberg.spark.SparkCatalog \
    --conf spark.sql.catalog.polaris.type=rest \
    --conf spark.sql.catalog.polaris.uri=http://localhost:8181/api/catalog \
    --conf spark.sql.catalog.polaris.token-refresh-enabled=false \
    --conf spark.sql.catalog.polaris.warehouse=quickstart_catalog_no_sts \
    --conf spark.sql.catalog.polaris.scope=PRINCIPAL_ROLE:ALL \
    --conf spark.sql.catalog.polaris.credential=root:s3cr3t \
    --conf spark.sql.catalog.polaris.s3.access-key-id=rustfsadmin \
    --conf spark.sql.catalog.polaris.s3.secret-access-key=rustfsadmin
```

### Running Queries

Run inside the Spark SQL shell:

```sql
USE polaris;

CREATE NAMESPACE ns;

CREATE TABLE ns.t1 AS SELECT 'abc';

SELECT * FROM ns.t1;
-- abc
```

### How It Works

The catalog `quickstart_catalog_no_sts` has `stsUnavailable` set to `true` in its storage
configuration. Polaris then does not call the STS API and cannot vend credentials.

Notice that the Spark configuration does not contain the `X-Iceberg-Access-Delegation` header.
Instead, Spark uses its own static S3 credentials (`s3.access-key-id` and `s3.secret-access-key`).
A client that still requests credential vending for such a catalog gets an error.

In this example, Spark uses the same RustFS credentials as Polaris for simplicity.
In a real deployment, clients should have their own credentials.

## RustFS Endpoints

Note that the catalog configurations defined in the `docker-compose.yml` contain
different endpoints for the Polaris Server and the client (Spark). Specifically,
the client endpoint is `http://localhost:9000`, but `endpointInternal` is `http://rustfs:9000`.

This is necessary because clients running on `localhost` do not normally see service
names (such as `rustfs`) that are internal to the docker compose environment.
