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
linkTitle: "1. Catalog fundamentals"
title: "Polaris 101, Chapter 1: Catalog fundamentals"
description: "Why a lakehouse needs a catalog, what the Iceberg REST protocol standardizes, and which problems Polaris solves."
weight: 1
tags:
  - learning-path
  - beginner
---

**Part 1: Foundations** · Concept · About 10 minutes

Before you start any containers, it helps to know what problem a catalog solves. This chapter
has no commands to run. Instead, it follows one table, `sales.orders`, from a set of files in
object storage to something Spark and Trino can both query, and shows where Apache Polaris fits
along the way. Starting the local environment is covered in Chapter 3.

## From files to tables

Picture the `orders` table in a lakehouse. Its data is a set of Apache Parquet&trade; files in
an object store such as Amazon S3, Azure Data Lake Storage or Google Cloud Storage. Looking at
the bucket alone, you can't answer some basic questions. Which files are part of the table
today, and which ones did last night's compaction job replace? What are the columns, and how is
the data partitioned? And if Spark is writing to the table while Trino reads it, how does Trino
avoid seeing a half-finished write?

[Apache Iceberg&trade;](https://iceberg.apache.org/) answers these questions by keeping
metadata next to the data. Each table has a **metadata file** that records its schema, its
partitioning and its **snapshots**. A snapshot is the state of the table after a write: through
manifest files, it lists exactly which data files make up the table at that moment.

Iceberg never changes a metadata file in place. Every write produces a new one, which is why
you can still read older snapshots of a table until they're expired.

## Why a lakehouse needs a catalog

That design leaves one question open. After a few writes, the table's `metadata` folder looks
something like this:

```text
s3://bucket/sales/orders/metadata/
  00000-....metadata.json
  00001-....metadata.json
  00002-....metadata.json    <- which one is current?
```

Answering that question is the job of the **catalog**. The
[Iceberg table specification](https://iceberg.apache.org/spec/#overview) gives it two duties:

1. **It maps each table name to its current metadata file:** `sales.orders` points to
   `00002-....metadata.json`.
2. **It moves that pointer atomically.** If two jobs commit to `orders` at the same moment,
   only one commit succeeds. The other job finds that the table has changed and retries on top
   of the new version, so neither write silently overwrites the other.

A catalog also groups tables into **namespaces**, which other systems call schemas or databases.
In this example, `sales` is the namespace.

```text
  Query engines (Spark, Trino, Flink, ...)
         │   "load table sales.orders"
         ▼
  Catalog
    namespace sales
      table orders ──► current metadata file: .../metadata/00002-....metadata.json
         │
         ▼
  Object storage:  metadata file ──► manifests ──► data files (Parquet)
```

Now imagine the same lakehouse without a shared catalog. Spark registers `orders` in one
place, and Trino in another. The two entries drift apart as soon as one engine writes, and when
someone asks who is allowed to read the table, there's no single place to look.

## What the Iceberg REST protocol standardizes

Iceberg has long supported several kinds of catalog, such as the Hive Metastore, a JDBC
database or AWS Glue. Each one needs its own implementation in every engine and language that
wants to use it. The
[Iceberg REST catalog specification](https://iceberg.apache.org/rest-catalog-spec/) replaces
them with a single HTTP API: an engine that speaks Iceberg REST can use any catalog that
implements it.

In practice, an engine that talks to a REST catalog does a handful of things:

- When it connects, it asks the catalog for its configuration.
- It creates, lists, loads and drops namespaces, tables and views.
- It commits a change by sending the updates it wants, together with the conditions it expects
  to be true, for example "the current snapshot is still X". The catalog checks the conditions
  and moves the pointer only if they still hold. That's how the catalog, and not the engine,
  decides whether a commit succeeds.
- It authenticates its requests, typically with an OAuth2 bearer token.
- When it loads a table, it can ask the catalog for short-lived storage credentials, so it
  doesn't need long-lived keys to your storage.

## What Polaris solves

Polaris is an Iceberg REST catalog. Spark, Trino, Flink and other engines connect to it with the
Iceberg REST support they already have, so for Iceberg tables there's nothing Polaris-specific
to install. Polaris then takes care of what gets hard once several teams and engines share one
lakehouse:

- **Every engine sees the same tables,** and the same current version of each one. Writing a
  table with Spark and reading it back with Trino is covered in Chapter 6.
- **Access is defined once.** Privileges on catalogs, namespaces and tables live in Polaris and
  apply to every engine that connects to it (covered in Chapter 5).
- **Engines don't hold storage keys.** Polaris vends short-lived credentials, scoped to the table
  being loaded (covered in Chapter 2).
- **One deployment, many catalogs.** A single Polaris deployment can host several catalogs on
  S3, Azure or Google Cloud Storage. It can optionally also federate catalogs that live in other
  systems.
- **Teams and environments stay apart.** Realms keep the data and principals of different
  tenants separate within the same deployment (covered in Chapter 2).
- **Everything is manageable over an API.** Catalogs, principals and roles are managed through
  a REST API, which the Polaris CLI and Console build on
  (covered in Chapter 4).

## Recap

- A lakehouse table is a set of data files plus Iceberg metadata files, and every write adds a
  new metadata file.
- The catalog knows which metadata file is current, and moves that pointer atomically.
- The Iceberg REST protocol lets any engine that speaks it use any catalog that implements it.
- Polaris is one such catalog. On top of the protocol, it adds shared access control,
  credential vending, multiple catalogs and realms.

## Learn more

- [Apache Polaris overview](/releases/latest/)
- [Polaris entities: catalogs, namespaces and tables](/releases/latest/entities/)
- [Apache Iceberg table specification](https://iceberg.apache.org/spec/)
- [Apache Iceberg REST catalog specification](https://iceberg.apache.org/rest-catalog-spec/)

## Next

Chapter 2, **Understanding Polaris**, looks inside Polaris: realms, catalogs, the metastore,
and how credential vending works. It isn't published yet. Until it is, go back to the
[Polaris 101 overview](/guides/polaris-101/) and try the Quickstart exercise.
