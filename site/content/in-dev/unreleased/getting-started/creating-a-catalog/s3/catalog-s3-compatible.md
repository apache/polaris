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
title: Creating a catalog on S3-compatible storage
linkTitle: S3-compatible
type: docs
weight: 200
---

Polaris works with object stores that implement the S3 API. From Polaris' point of view, these
stores are interchangeable. The relevant difference is whether a store implements the STS API.

## Common settings

- `endpoint` (`--endpoint`): the S3 API endpoint of your storage. If it is not set, Polaris will
  attempt to contact AWS storage services (which is certain to fail in this case).
- `endpointInternal` (`--endpoint-internal`): optional, the S3 endpoint used by the Polaris server
  itself, if it needs to be different from the endpoint used by clients / engines.
- `stsEndpoint` (`--sts-endpoint`): optional, the STS endpoint, if it differs from the S3 endpoint.
- `pathStyleAccess` (`--path-style-access`): most S3-compatible stores require path-style access.
- `region` (`--region`): usually not relevant for S3-compatible stores, but the AWS SDK (used
  internally by Polaris) usually requires it. One can also set the `AWS_REGION` environment variable
  in the Polaris server process instead.

Note: the name `quickstart_catalog` from the examples below is referenced in other Getting Started
examples, but of course, it can be any valid catalog name.

## Stores with STS

If the store implements the STS API, Polaris obtains temporary credentials restricted to the
table location and vends them to clients. Clients request credential vending with the
`X-Iceberg-Access-Delegation=vended-credentials` header and do not need their own storage
credentials.

```shell
CLIENT_ID=root
CLIENT_SECRET=s3cr3t
DEFAULT_BASE_LOCATION=s3://example-bucket/my_data

polaris \
  --client-id ${CLIENT_ID} \
  --client-secret ${CLIENT_SECRET} \
  catalogs \
  create \
  --storage-type s3 \
  --endpoint http://127.0.0.1:9000 \
  --path-style-access \
  --default-base-location ${DEFAULT_BASE_LOCATION} \
  --region us-west-2 \
  quickstart_catalog
```

A usable example for `docker-compose` is available in the
[S3-compatible storage guide](/guides/s3-compatible/#credential-vending-with-sts).

## Stores without STS

If the store does not implement the STS API, the `--no-sts` CLI option (`stsUnavailable` in the
storage configuration) instructs Polaris to avoid calling STS endpoints. This means that both
Polaris and its clients (engines) will have to use distinct (local) credentials for accessing
storage. Engines should _not_ request credential vending in this case (should not use the
`X-Iceberg-Access-Delegation=vended-credentials` header).

```shell
CLIENT_ID=root
CLIENT_SECRET=s3cr3t
DEFAULT_BASE_LOCATION=s3://example-bucket/my_data

polaris \
  --client-id ${CLIENT_ID} \
  --client-secret ${CLIENT_SECRET} \
  catalogs \
  create \
  --storage-type s3 \
  --endpoint http://127.0.0.1:9000 \
  --no-sts \
  --path-style-access \
  --default-base-location ${DEFAULT_BASE_LOCATION} \
  --region us-west-2 \
  quickstart_catalog
```

A usable example for `docker-compose` is available in the
[S3-compatible storage guide](/guides/s3-compatible/#static-credentials-without-sts).

## Notes on specific stores

The following notes cover stores that Polaris has been used with. Other S3-compatible stores work
the same way, depending on whether they implement the STS API. Refer to the documentation of the
respective store for its setup.

### RustFS

[RustFS](https://rustfs.com/) implements the STS API. The
[S3-compatible storage guide](/guides/s3-compatible/) uses RustFS for both modes.

### Ceph RGW

[Ceph](https://ceph.io/) RADOS Gateway (RGW) can be run with basic access key authentication only,
without STS. In that case, create the catalog with `--no-sts`, and let clients use static S3
credentials, for example created with `radosgw-admin user create`.
The default RGW S3 port is `7480`.

If the catalog does not set a region, Iceberg clients still need one for the AWS SDK, for example
`spark.sql.catalog.<name>.client.region` in Spark. The value is not used by Ceph.

### SeaweedFS

[SeaweedFS](https://seaweedfs.com/) implements the STS API on its S3 port, so `--sts-endpoint` does
not have to be set. Use `--path-style-access`. Credential vending works without a `roleArn`:
SeaweedFS issues the temporary credentials for the identity that Polaris connects with, restricted by
the session policy that Polaris sends. An identity without admin rights needs permission for
`sts:AssumeRole`.

SeaweedFS needs a key to sign STS session tokens:

- With an IAM configuration file (`-s3.iam.config`), set `sts.signingKey` in that file.
- Without such a file, SeaweedFS 4.57 and later creates a key automatically. On SeaweedFS 4.56, use
  an IAM configuration file as above, or set `jwt.filer_signing.key` in `security.toml`.

Without a signing key, STS requests fail with HTTP 503 and Polaris cannot vend credentials.

### Apache Ozone

See [Creating a catalog on Apache Ozone]({{% ref "catalog-ozone" %}}) and the
[Apache Ozone guide](/guides/ozone/).
