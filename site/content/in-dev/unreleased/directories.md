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
title: Directories
type: docs
weight: 450
---

## Overview

{{< alert important >}}
Directories are in beta. Please use it with caution and report any issue if encountered.

Directories are disabled by default. To enable them, set the `ENABLE_DIRECTORIES` feature flag to `true`, for
example with `polaris.features."ENABLE_DIRECTORIES"=true`. Directories are only supported on internal catalogs.
{{< /alert >}}

Directories make objects (including unstructured data like images, videos, documents, and other objects) discoverable alongside
structured Iceberg tables within a Polaris catalog. 
A directory points to a base location/prefix on an object store and automatically tracks the objects it contains by maintaining 
an Iceberg table with object-level metadata such as URI, size, content type, checksum, ...

This means query engines and tools that already know how to read Iceberg tables can discover and
access unstructured data with little or no extra work (accessing the object itself).

The directory table is a snapshot of the objects as of the last scan, not a live view of the object store. Objects
added, changed, or removed after the last scan appear in the directory table only after the next scan, so the
directory table can lag behind the object store.

## Concepts

A directory has two main parts:

1. **Directory configuration** — stored by the Polaris server. It describes _where_ the data lives,
   how to authenticate, and which objects to include. The configuration "lives" in a namespace.
2. **Directory table** — an Iceberg table serving as the inventory of all objects contained in the directory, one row per object discovered during a scan.
   The directory table is named after the configuration, with the `__inventory` suffix (for example `product-images__inventory`), because a directory and a table cannot share a name in a namespace.

{{< alert warning >}}
The directory table is created and dropped with its directory. Dropping it through the Iceberg REST API breaks the
directory: use the directories API to drop a directory.
{{< /alert >}}

Polaris does not scan directories itself. [External services](#external-services-scanning-services) (e.g. directory
table scanning service) read the directory configuration through the REST API, walk the object store, and write the
results into the directory table.

## Configuration

A directory is described by the following fields:

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `name` | `string` | Yes | The name of the directory. It is used in REST endpoint paths and is used, followed by the `__inventory` suffix, as the name of the corresponding Iceberg table. |
| `base-location` | `string` | Yes | The external object store location to use as a root for scanning objects; this is not the location of the Iceberg inventory table, which is assigned by Polaris (for example `s3://my-bucket/images/`, `gs://my-bucket/docs/`, or `file:///data/local/`). |
| `scanner-config` | `object` | No | Configuration for the scanning services, such as the filter that controls which objects are added to the directory table during a scan. See [Scanner configuration](#scanner-configuration). |
| `properties` | `object` | No | Properties of the directory, as string keys and values. |

### Base location

The `base-location` is validated like a table location when the directory is created:
it must be within the catalog's allowed locations. As for tables, it must also be within the namespace location
unless the catalog sets `polaris.config.allow.unstructured.table.location` to `true`, and it must not overlap the
location of another table, view, namespace or directory in the namespace unless the catalog sets
`polaris.config.allow.overlapping.table.location` to `true`.

The `base-location` is handled as a folder: `s3://my-bucket/images` covers the objects under
`s3://my-bucket/images/`, not the objects under `s3://my-bucket/images-old/`.

The [directory table](#directory-table) is created at the default table location of the namespace. When the catalog
allows overlapping or unstructured table locations, this location can be under the `base-location`. In this case,
the [scanning services](#external-services-scanning-services) skip the data and metadata files of the directory
table, so they are not added to the directory table.

### Scanner configuration

The `scanner-config` object holds the configuration used by the
[external scanning services](#external-services-scanning-services) to populate the directory table. Polaris stores
it and returns it when the directory is loaded, but does not act on it.

It contains a [`filter`](#filter) that controls which objects are added to the directory table during a scan.

#### Filter

The `filter` object controls which objects are included in the directory table during a scan.

If no filter is set, all objects found under the directory `base-location` are included.

`include` and `exclude` are lists of regular expressions (`java.util.regex` syntax), and a pattern must match the
object's full URI. An object is included if it matches at least one `include` pattern (or `include` is omitted or
empty) and does not match any `exclude` pattern. Invalid patterns are rejected when the directory is created or
updated.

**Example** — include only JPEG and PNG images, but exclude thumbnails:

```json
{
  "scanner-config": {
    "filter": {
      "include": [".*\\.jpg$", ".*\\.png$"],
      "exclude": [".*thumbs/.*"]
    }
  }
}
```

### Example: creating a directory

```json
POST /polaris/v1/{prefix}/namespaces/{namespace}/directories

{
  "name": "product-images",
  "base-location": "s3://warehouse/product-images/",
  "scanner-config": {
    "filter": {
      "include": [".*\\.jpg$", ".*\\.png$"]
    }
  }
}
```

## REST endpoints

Directories are managed through the following REST endpoints. All paths are relative to the catalog
base URL.

### List directories

**GET** `/polaris/v1/{prefix}/namespaces/{namespace}/directories`

Returns the list of directory identifiers in the given namespace.

### Create a directory

**POST** `/polaris/v1/{prefix}/namespaces/{namespace}/directories`

Creates a new directory and its corresponding Iceberg table. The request body must contain the
directory configuration (see [Configuration](#configuration)).

The [directory table](#directory-table) is always created, empty, with the directory, and its identifier is
returned in the `inventory-table` field. Creating a directory doesn't scan the `base-location`: the directory
table is populated by the [external scanning services](#external-services-scanning-services).

### Get directory details

**GET** `/polaris/v1/{prefix}/namespaces/{namespace}/directories/{directory}`

Returns the full configuration of the specified directory, including its scanner configuration, and the
identifier of its [directory table](#directory-table) in the `inventory-table` field. The `inventory-table` field
is absent if the directory table does not exist.

### Update a directory

**POST** `/polaris/v1/{prefix}/namespaces/{namespace}/directories/{directory}`

Updates the `scanner-config` and `properties` of the directory. Only the fields present in the request
are changed, and a provided field replaces the existing value. To clear a field, send it as an empty object
(`{}`): an empty `scanner-config` removes the scanner configuration (so all the objects are included), and an empty
`properties` removes all the properties. The `name` and `base-location` cannot be changed.
The directory table and its history are preserved, and the new scanner configuration applies from the next scan.

### Drop a directory

**DELETE** `/polaris/v1/{prefix}/namespaces/{namespace}/directories/{directory}`

Removes the directory and its associated Iceberg table from the namespace. The directory table is dropped
without purging its data and metadata files. The objects under the directory `base-location` are never deleted.

### Privileges

The directory endpoints require the same privileges as the corresponding table operations, granted on the catalog
or on a namespace:

| Endpoint | Privilege |
|----------|-----------|
| List directories | `TABLE_LIST` |
| Create a directory | `TABLE_CREATE` |
| Get directory details | `TABLE_READ_PROPERTIES` |
| Update a directory | `TABLE_WRITE_PROPERTIES` |
| Drop a directory | `TABLE_DROP` |

A [scanning service](#external-services-scanning-services) needs `NAMESPACE_LIST` to find the namespaces,
`TABLE_LIST` and `TABLE_READ_PROPERTIES` to read the directory configurations, and `TABLE_WRITE_DATA` on the
directory tables to write the scan results.

## Directory table

When a directory is created, Polaris creates an Iceberg table in the same namespace using the directory
`name` followed by `__inventory` as the table name. The table identifier is also returned in the `inventory-table`
field when the directory is loaded. The table uses the following schema:

| Field Id | Field Name | Type | Required | Description |
|----------|------------|------|----------|-------------|
| 1 | `file_uri` | `string` | Yes | The fully qualified URI of the object (for example `s3://my-bucket/images/photo.jpg`). |
| 2 | `content_type` | `string` | No | The MIME content type (RFC 2045) of the object (for example `image/jpeg`, `application/pdf`). |
| 3 | `size` | `long` | No | The size of the object in bytes. |
| 4 | `checksum_algorithm` | `string` | No | The name of the checksum algorithm (for example `MD5`, `SHA-256`, `CRC32`). It is set per object because objects under the same location can have checksums computed with different algorithms (for example S3 objects uploaded with different checksum settings), so a scanning service can record the checksum reported by the object store without reading the object. |
| 5 | `checksum` | `string` | No | The object checksum value computed with the algorithm specified in `checksum_algorithm`. |
| 6 | `last_modified` | `timestamptz` | Yes | The last modification timestamp of the object as reported by the object store. |
| 7 | `metadata` | `map<string, string>` | No | Additional labels and tags from the object store (for example S3 user-defined metadata, storage class, or content encoding). |

This schema is part of the Directories API specification. Its fields are not renamed or removed, and new fields
are only added as optional fields, so existing clients can keep reading the directory table.

Clients (query engines, analytics tools, etc.) interact with the directory table as a regular Iceberg
table. For instance, you can query it with Spark SQL:

```sql
SELECT file_uri, size, last_modified
FROM my_catalog.my_namespace.`product-images__inventory`
WHERE content_type = 'image/jpeg'
  AND size > 1048576
ORDER BY last_modified DESC;
```

### Credential vending

The directory table lists the objects, it does not give access to them. Reading the directory table returns the
object URIs and metadata, but a user or engine needs its own access to the object store to read the objects
themselves.

More precisely:

- When an engine loads the directory table with [credential vending]({{% ref "vended-credentials" %}}), Polaris
  vends credentials scoped to the directory table location (its data and metadata files), as for any Iceberg
  table. These credentials are not scoped to the directory `base-location`.
- The [privileges](#privileges) for the directory endpoints or on the directory table (for example
  `TABLE_READ_DATA`) don't grant access to the objects under the `base-location`.

Vending credentials for the objects under the directory `base-location` is not supported yet. It is planned for a
future release.

## External services (scanning services)

The Polaris server **neither** scans directories **nor** schedules scans. Scanning and scheduling are handled by
external services.

### How external services could work

The diagram below shows one scan cycle of an external scanning service:

```mermaid
sequenceDiagram
    autonumber
    participant Scanner as External Scan Service
    participant Polaris as Polaris Server
    participant Store as Object Store
    participant Table as Directory (Iceberg) Table

    Note over Scanner: Triggered by the service scheduler
    Scanner->>Polaris: GET /polaris/v1/{prefix}/namespaces/{ns}/directories
    Polaris-->>Scanner: list of directory names
    Scanner->>Polaris: GET /polaris/v1/{prefix}/namespaces/{ns}/directories/{name}
    Polaris-->>Scanner: directory config (base-location, scanner-config, inventory-table)

    Scanner->>Store: list objects under base-location
    Store-->>Scanner: object metadata (uri, size, checksum, ...)
    Note over Scanner: apply include / exclude filters

    Scanner->>Table: append new / update changed / remove deleted rows
    Table-->>Scanner: new snapshot committed

    Note over Scanner: wait for the next trigger
```

1. **Discovery** — A service calls the
   [List directories](#list-directories) endpoint to discover which directories exist and then calls
   [Get directory details](#get-directory-details) to retrieve each directory's configuration and the identifier
   of its directory table.

2. **Scan** — The service walks the object store location specified by the directory `base-location`,
   applying the configured [filter](#filter) rules and skipping the directory table files (see
   [Base location](#base-location)). It collects metadata for each matching object
   (size, content type, checksum, last modified timestamp, and any object-store-specific metadata).

3. **Table update** — The service writes the scan results into the directory's Iceberg
   table, appending new objects, updating changed objects, and removing the objects that the scan didn't match,
   because they no longer exist on the object store or the filter now excludes them. This produces a new Iceberg
   table snapshot.

4. **Scheduling** — Polaris does not define when a directory is re-scanned. The service decides
   when to repeat the scan, for example on a fixed interval or when the object store reports changes.

### Deployment model

External services run as separate processes from the Polaris server. They can be deployed as:

- A standalone service alongside the Polaris server
- A scheduled job (for example a Kubernetes CronJob)
- A serverless function triggered on a schedule

A single service instance can manage multiple directories. Multiple instances can also
operate on different directories for horizontal scalability.

### Failure handling

If a scan fails (for example due to a transient network error or permission issue), the directory 
table remains unchanged. 
The service should retry on its next scan cycle.
