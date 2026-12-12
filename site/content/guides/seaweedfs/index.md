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
linkTitle: "Storage: SeaweedFS"
title: "Getting Started with Apache Polaris and SeaweedFS"
description: "Uses SeaweedFS for S3-compatible object storage and Apache Spark as the query engine."
weight: 200
tags:
   - seaweedfs
   - object storage
cascade:
    type: guides
menus:
    main:
        parent: Guides
        weight: 200
---

## Overview

This example uses [SeaweedFS](https://seaweedfs.com/) as a storage provider with Polaris.

Spark is used as a query engine. This example assumes a local Spark installation.
See the [Spark Notebooks Example](../spark) for a more advanced Spark setup.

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
    docker compose -f site/content/guides/seaweedfs/docker-compose.yml up
    ```

## Connecting From Spark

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

## Running Queries

Run inside the Spark SQL shell:

```sql
USE polaris;

CREATE NAMESPACE ns;

CREATE TABLE ns.t1 AS SELECT 'abc';

SELECT * FROM ns.t1;
-- abc
```

## SeaweedFS Endpoints

Note that the catalog configuration defined in the `docker-compose.yml` contains
different endpoints for the Polaris Server and the client (Spark). Specifically,
the client endpoint is `http://localhost:8333`, but `endpointInternal` is `http://seaweedfs:8333`.

This is necessary because clients running on `localhost` do not normally see service
names (such as `seaweedfs`) that are internal to the docker compose environment.

## Credential Vending

The Spark configuration contains the `X-Iceberg-Access-Delegation` header and no S3 credentials.
Polaris obtains temporary credentials restricted to the table location from the STS API of
SeaweedFS, which is served on the S3 port, and vends them to Spark.

SeaweedFS 4.56 needs a key to sign the session tokens it issues. The `docker-compose.yml`
mounts `iam.json` as the SeaweedFS IAM configuration (`-s3.iam.config`), which sets an example
key in `sts.signingKey`. Without it, SeaweedFS 4.56 answers STS requests with HTTP 503 and
Polaris cannot vend credentials. This is
[seaweedfs/seaweedfs#13367](https://github.com/seaweedfs/seaweedfs/issues/13367), fixed by
[seaweedfs/seaweedfs#13368](https://github.com/seaweedfs/seaweedfs/pull/13368). On a SeaweedFS
release with that fix, the signing key is not needed.

The catalog storage configuration has no `roleArn`. In this case SeaweedFS issues the
temporary credentials for the user that Polaris connects with, further restricted by
the session policy that Polaris sends.
