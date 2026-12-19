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
title: Configuring Hugging Face Storage Buckets
linkTitle: Configuring Hugging Face Buckets
type: docs
weight: 350
---

This page explains how to use [Hugging Face storage buckets](https://huggingface.co/docs/hub/storage-buckets) as the
storage for a Polaris catalog. A Hugging Face bucket is addressed as
`hf://buckets/<namespace>/<bucket>/<path>`, where the namespace is a user or an organization.

{{< alert warning >}}
Hugging Face offers no short-lived and no prefix-scoped credential for a bucket. A credential Polaris vends to a client
is the server-held access token itself, unchanged, so it carries the token's whole reach rather than the table locations
Polaris authorized. Read [Vended credentials](#vended-credentials) before you enable this storage type.
{{< /alert >}}

## Requirements

- The Polaris server must include the `polaris-extensions-storage-hugging-face` extension. The packaged distribution
  does; a server assembled without it refuses to serve a catalog of storage type `HF`.
- The extension loads the [OpenDAL](https://opendal.apache.org/) Java binding, which ships its JNI library as one
  artifact per platform (Linux x86-64, Linux aarch64, macOS x86-64, macOS aarch64, Windows x86-64). Build the server on
  the platform it runs on, or add the matching classifier artifact. The binding needs a JVM; a GraalVM native image
  build of the server cannot load it.
- Clients need the same extension and OpenDAL on their classpath. Spark, Flink, Trino and Java clients use it as their
  `FileIO`. PyIceberg and DuckDB read `hf://` natively and only need the vended token.

## Server configuration

Set the access token of the Hugging Face account or organization that owns the buckets:

```properties
polaris.storage.hugging-face.token=hf_...
```

The token must be able to read and write the buckets, including their Xet-backed files. Create it with the narrowest
scope the buckets need, and prefer one fine-grained token per namespace or bucket over a broad account token.

To use a token per catalog, set a named token and let the catalog select it with `storageName`:

```properties
polaris.storage.hugging-face.prod.token=hf_...
```

A named token applies only when the realm feature `RESOLVE_CREDENTIALS_BY_STORAGE_NAME` is `true`; otherwise every
catalog uses the default token and the catalog's `storageName` is ignored. A catalog whose storage name has no token is
refused at credential vending time, so check the server log after adding a catalog.

The property `polaris.storage.hugging-face.endpoint` overrides the Hub, for a staging deployment. Polaris also vends it
to clients as `hf.endpoint`, so they read and write through the same Hub.

Enable the storage type for the realm, either in the realm override or in the server defaults:

```properties
polaris.features."SUPPORTED_CATALOG_STORAGE_TYPES"=["HF"]
```

`HF` is not a default member of that list: a realm that enables it accepts catalogs whose credentials are wider than
Polaris' allowed locations, so enable it per realm and only where it is needed.

## Creating a catalog

Create a catalog whose storage type is `HF` and whose locations are buckets. The namespace and the bucket name are both
required: `hf://buckets/<namespace>` alone names a namespace, not a bucket, and is refused.

```json
{
  "catalog": {
    "type": "INTERNAL",
    "name": "hf_catalog",
    "properties": {
      "default-base-location": "hf://buckets/my-org/my-bucket/warehouse/"
    },
    "storageConfigInfo": {
      "storageType": "HF",
      "allowedLocations": ["hf://buckets/my-org/my-bucket/warehouse/"]
    }
  }
}
```

Add `"storageName": "prod"` to `storageConfigInfo` to select the named token `polaris.storage.hugging-face.prod.token`.

The storage config carries no secret and no endpoint: a Hugging Face bucket is fully addressed by the namespace and the
bucket name, so the token, the Hub endpoint and the client settings stay on the server.

One catalog can span several namespaces, because each location carries its own namespace. The token, however, is the
same for the whole catalog unless the realm resolves credentials by storage name, so a catalog that spans two
namespaces needs a token that reaches both.

## Vended credentials

Polaris vends `hf.token` to the client, plus `hf.endpoint` when the server sets one, and `io-impl` so that an Iceberg
client builds the extension's `FileIO` rather than the `ResolvingFileIO` fallback, which cannot read `hf://` locations.
It vends no expiry and no refresh endpoint, because there is nothing to refresh.

The limits follow from what Hugging Face offers:

- A vended credential is the server token, so a client can use it on every bucket and namespace that token reaches.
  Polaris' allowed-location checks are the only boundary that stops a client from reading a bucket outside the table it
  asked about, and they run on the server, not on the client.
- It cannot be scoped to a prefix, so `STORAGE_CREDENTIAL_DURATION_SECONDS` does not apply. Revoke the token at the Hub
  to end it.
- A token reaches the whole Hub API for its account, not only bucket data. If that is too wide, register the bucket as
  an S3 catalog that points at `https://<namespace>.s3.hf.co` with path-style access and a Hugging Face S3 access key
  pair instead: Polaris then vends S3 credentials, and the client never sees a Hub token.

## Client configuration

An Iceberg REST client reads `io-impl`, `hf.token` and `hf.endpoint` from the load-table response, so it needs only the
extension and OpenDAL on its classpath:

```
org.apache.polaris:polaris-extensions-storage-hugging-face:<version>
org.apache.opendal:opendal:<version>
org.apache.opendal:opendal:<version>:linux-x86_64   # the classifier of the client platform
```

PyIceberg and DuckDB read `hf://buckets/...` with their own Hugging Face support, and only need the vended token.

## Limitations

- Hugging Face buckets have no atomic rename and no conditional write, so a rewrite of the same file is a full upload.
- `deleteFile` on an object that does not exist is a no-op: the Hub, like the OpenDAL service, does not report the
  absence, so the `FileIO` cannot raise `NotFoundException` the way `S3FileIO` does.
- Reading and writing go through the Hub API and Xet. Large scans depend on the network rather than on a local object
  store, so plan the same way you would for a remote bucket.
