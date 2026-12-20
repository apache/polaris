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
title: NoSQL Metastore Internals
type: docs
weight: 500
---

> **In short:** the Polaris NoSQL metastore stores a whole data-lakehouse catalog in a database
> that only needs to offer one thing: an atomic compare-and-swap on a single row. Everything
> else (atomic multi-table commits, history, change feeds, caching, garbage collection) is
> built on top of two very simple tables. If you know how Git works, you already know most of
> it. This page explains it with pictures rather than words.

Apache Polaris can persist its metadata in [MongoDB]({{% relref "nosql-mongodb" %}}),
[Apache Cassandra]({{% relref "nosql-cassandra" %}}) or [Amazon DynamoDB]({{% relref "nosql-dynamodb" %}})
using its _NoSQL metastore_. The code behind it is not trivial, and its design choices are not
always obvious at first glance. This page is a guided tour of the internals for newcomers,
developers and operators alike.

The NoSQL metastore is first and foremost the work of [Robert Stupp](https://github.com/snazy), who
designed it and wrote by far the largest part of its code.

[_NoSQL metastore_]: https://polaris.apache.org/releases/1.9.1/metastores/

## The big picture

![Architecture of the NoSQL metastore](/img/nosql-metastore-internals/fig01-big-picture.svg)

Polaris talks to the database through a very narrow _Backend SPI_. Above it, everything is
database-agnostic. And the database itself only holds two tables:

* **`refs`**: a handful of _named pointers_, the rows that are meant to change.
* **`objs`**: lots of _objects_ ("objs"), almost all of them written once and never updated.

That's it. No multi-row transactions, no secondary indexes, no joins. This is what makes the
metastore portable to almost any database: the only requirement is that a single row can be
updated _conditionally_ ("set the pointer to X, but only if it is still Y").

## What the rows look like

![The refs and objs tables](/img/nosql-metastore-internals/fig02-rows.svg)

A few things worth noticing:

* Every row starts with a **realm** (Polaris' word for a tenant). Realms share tables but never
  share data.
* An obj is identified by a 64-bit **ID**. The ID format is explained
  [below](#ids-that-never-collide). Its content is serialized with Jackson, using the compact 
  binary [Smile](https://github.com/FasterXML/smile-format-specification) format.
* A ref is identified by a **name**, and simply points to an obj. It also keeps a short list of
  its last 20 previous values, which helps for disaster recovery. That list is not the history:
  the full history is the commit log, which follows the parents of each commit, as far back as
  history is retained.
* Most ref names are self-explanatory (`catalogs`, `principals`). Names like
  `cat/7/heads/main` follow a Git-like pattern: "catalog 7, branch `main`". This ref holds the
  content of the catalog whose ID is 7. We'll use it as an example throughout this page. More on
  ref names [later](#how-polaris-concepts-map-to-refs).

## Thinking in Git

If you are familiar with Git, the mapping is straightforward:

| Git                     | NoSQL metastore                                    |
|-------------------------|----------------------------------------------------|
| branch (`main`)         | ref (e.g. `cat/7/heads/main`)                      |
| commit                  | commit obj (has a sequence number and parents)     |
| tree                    | index (name → obj), embedded in or next to commits |
| blob                    | entity obj (namespace, table, view, principal…)    |
| `git log`               | the commit log, also usable as a change feed       |
| `git gc`                | the maintenance service                            |

One difference, though: Git identifies objects by a hash of their content, so identical content is
stored only once. Objs are not content-addressed: each one gets a unique ID when it is written
(more on that [below](#ids-that-never-collide)), so two identical objs are two different rows.

And just like in Git, catalog content is **never modified in place**. A change creates new objs,
then moves a pointer:

{{< animated-figure src="/img/nosql-metastore-internals/fig03-copy-on-write.svg" alt="Copy-on-write commits" >}}

This simple idea has big consequences:

* **Atomicity for free.** A commit can touch hundreds of entities: it becomes visible in one
  single step, the pointer swap. Before that, nobody can see the new objs.
* **Consistent reads for free.** A reader holding commit C1 keeps seeing C1, no matter what
  happens concurrently.
* **Caching for free.** Catalog content objs never change, so a cached copy can never be stale.

## Concurrent commits (optimistic concurrency control)

What if two Polaris servers commit to the same catalog at the same time? Both prepare their
change, but only one compare-and-swap can win. The other one simply tries again on top of the
winner:

{{< animated-figure src="/img/nosql-metastore-internals/fig04-concurrent-commits.svg" alt="Concurrent commits" >}}

Some details about the retry loop:

* The current value of the ref is **always read from the database** when committing, never from
  the cache.
* The backoff is randomized and grows exponentially (10–20 ms, then 20–40 ms, … up to 250 ms).
* Objs already written by a failed attempt are reused by the next attempt when possible. Losing
  commit objs are deleted once the commit is done.
* A commit gives up only after 15 seconds of unsuccessful attempts.
* Retrying does not hide real conflicts: if both servers create the same table, for example, the
  retry notices it and fails with the usual error.
* Within a single server, commits to the same ref are queued locally first, so in practice only
  commits from _different_ servers race against each other.

> [!NOTE]
> An Iceberg multi-table transaction only touches tables of a single catalog. All of them live
> behind the same ref, so the whole transaction is **one** commit, and **one** compare-and-swap.

## IDs that never collide

Every new obj needs a unique ID, and Polaris servers don't coordinate to get one. The trick is
the well-known [Snowflake ID](https://en.wikipedia.org/wiki/Snowflake_ID) scheme:

![Snowflake ID layout](/img/nosql-metastore-internals/fig05-snowflake-ids.svg)

The only shared resource is the _node ID_. Each running server leases one, using, you guessed
it, a compare-and-swap:

{{< animated-figure src="/img/nosql-metastore-internals/fig05b-node-leases.svg" alt="Node ID leases" >}}

The golden rule: a server only generates IDs while it holds a valid lease. Even a server that is
cut off from the database stops generating IDs before anybody else can take over its node ID.

## Finding things: indexes

A commit must lead to every entity of the catalog, which can mean hundreds of thousands of
names. This is the job of the **index**: a sorted map from a key (e.g. a table name) to an obj
reference. But a single row cannot hold an index of that size: most databases limit row sizes
(DynamoDB, for instance, caps items at 400 KB). So the index lives in two places:

{{< animated-figure src="/img/nosql-metastore-internals/fig06-index.svg" alt="How indexes grow" >}}

* The **embedded index** lives inside the commit obj (up to 32 KB by default). Recent changes
  always land there first.
* When it gets too big, it **spills** into _index stripes_: separate objs of up to 128 KB by
  default, each covering a contiguous range of keys. A stripe that grows too big is split into
  stripes of up to 128 KB; a stripe that becomes empty is dropped.
* A lookup checks the embedded index, then (if needed) loads exactly **one** stripe, found with a
  binary search on the stripes' first and last keys.
* Untouched stripes are shared by many commits, so a commit only writes what it changed.

The serialized format is compact, too: keys are stored sorted and prefix-compressed, so the
common beginnings of names are not repeated.

> [!NOTE]
> **Index format version 2.** New and changed indexes are written in a second index format by
> default, see [NoSQL index formats]({{% relref "nosql-index-format" %}}). It splits each index
> into small blocks with a directory, so finding one entry in a large catalog no longer requires
> scanning a whole stripe. Polaris versions older than 1.10 cannot read version 2 indexes. Set
> `polaris.persistence.preferred-index-write-version` to `1` as long as a Polaris node, or the
> version you may roll back to, is older than 1.10. Indexes written in version 2 keep using
> version 2, even after setting the option to `1`.

## Big objects

What about a single obj that is larger than the row limit? It is split into several rows, which
are put back together when reading:

![Multipart objects](/img/nosql-metastore-internals/fig07-multipart.svg)

Regular writes (entities, commits, index stripes) can use this path. Objs that need a
compare-and-swap, like node leases, must fit in a single row.

## Caching

Each Polaris server keeps a large in-memory cache (by default, 60% of the heap). Catalog content
objs never change, so caching them is easy and safe. Refs are another story: they change all the
time. So each request reads the refs it needs straight from the database, once, and then sticks
to what it read:

{{< animated-figure src="/img/nosql-metastore-internals/fig08-cache.svg" alt="Caching" >}}

* A request never works on a stale ref: a change committed by any server is visible to the very
  next request, on every server.
* Within a request, each ref is read only once, so the request sees one consistent snapshot.
  The price is one database read per ref the request uses, typically a handful.
* A few cached values can still change: the few objs updated in place, and refs that are still read
  through the cache, for example by maintenance. When a server changes one of them, it can tell its
  peers to evict their copy. These "evict" messages (never values) are sent over HTTP to the Quarkus
  _management_ port of each peer. They need both peer discovery
  (`polaris.persistence.distributed-cache-invalidations.service-names`, for example a Kubernetes
  headless service) and a shared token
  (`polaris.persistence.distributed-cache-invalidations.valid-tokens`).

## How Polaris concepts map to refs

So far, everything was generic. Here is how Polaris uses it. Each realm has a fixed set of refs,
plus two refs per catalog. A special `::system::` realm holds cluster-wide information:

![Named pointers in a realm](/img/nosql-metastore-internals/fig09-realm-map.svg)

The most important ref is `cat/<id>/heads/main`. It points to the _catalog state_: everything
that lives in a catalog (namespaces, tables, views, policies, generic tables) is reachable from
it. Let's zoom in:

![Anatomy of a catalog commit](/img/nosql-metastore-internals/fig10-catalog-commit.svg)

A Polaris entity therefore has two kinds of IDs:

* its **entity ID**, the one visible in the Polaris APIs, which never changes;
* the **obj ID** of its current version, which changes with every update.

Renaming a table writes a new version of it under its new name; its entity ID does not change.
And because every commit records its changes, the commit log of a catalog doubles as a precise,
ordered feed of everything that happened in it.

## Principals, roles, grants and policies

The other refs of a realm follow the same recipe. Principals, principal roles and catalog roles
each have their own ref, pointing to a commit obj with a "by name" and a "by ID" index:

![Principals and roles](/img/nosql-metastore-internals/fig11-principals-roles.svg)

Notice what is _not_ there: role memberships. In Polaris, "alice has the principal role
`data_eng`" is a grant, just like "`analyst` can read table `ns1.orders`". So all of them are
stored in one place, the `grants` ref, as one access-control list (ACL) per entity. Each grant is
recorded twice, once in each direction:

{{< animated-figure src="/img/nosql-metastore-internals/fig12-grants.svg" alt="Grants" >}}

Writing each grant twice makes both common questions cheap. Authorizing a request needs "what
can this principal do?": follow the `r/` entries from the principal's ACL. Listing the grants
on a table needs "who can access this table?": read the `d/` entries in the table's ACL. A grant
or revoke is one commit on the `grants` ref, so both entries always change together.

Policies use the same two-way trick. The policy itself is catalog content, stored next to tables
and views. Its _attachments_ to catalogs, namespaces or tables live in the realm-wide
`policy-mappings` ref, with two index keys per attachment:

![Policies](/img/nosql-metastore-internals/fig13-policies.svg)

Because keys are sorted, "all policies attached to this table" and "all tables this policy is
attached to" are both simple prefix scans.

## The life of a realm

Realms have a lifecycle of their own, tracked in the `::system::` realm. This makes it possible to
disable a tenant before actually deleting its data, and to delete that data safely, even on
databases that cannot delete millions of rows in one go:

![Realm lifecycle: CREATED, then INITIALIZING or LOADING, then ACTIVE; ACTIVE and INACTIVE switch back and forth; INACTIVE, then PURGING, then PURGED](/img/nosql-metastore-internals/fig14-realm-lifecycle.svg)

* A new realm starts as `CREATED`. It becomes `ACTIVE` after being either initialized from scratch
  (`INITIALIZING`, the bootstrap) or loaded with data exported from another Polaris (`LOADING`).
* Only an `ACTIVE` realm serves requests. Deactivating it (`INACTIVE`) is **reversible**: it can
  be reactivated at any time, with all its data.
* Purging an `INACTIVE` realm is **irreversible**: once it is `PURGING`, its data is being
  deleted, and the realm can never be reactivated. The maintenance service deletes the data and
  marks the realm `PURGED`, after which the realm itself can be deleted.

## Garbage collection: the maintenance service

Copy-on-write has a cost: old commits, old entity versions and dropped tables accumulate in the
`objs` table. Like `git gc`, the maintenance service removes what is no longer reachable, using a
classic _mark and sweep_:

{{< animated-figure src="/img/nosql-metastore-internals/fig15-maintenance.svg" alt="Maintenance: mark and sweep" >}}

* **Mark** walks from every ref of every realm and records every reachable obj in a
  [Bloom filter](https://en.wikipedia.org/wiki/Bloom_filter). If the filter turns out to be less
  accurate than expected, the run deletes nothing, and the next run uses a bigger filter.
* **Sweep** scans the whole database and deletes old rows that are not in the filter. Rows
  created recently (by default, within the last 3 hours) are always kept, which protects commits
  that are still in flight.
* How much history to keep is configurable per kind of ref with a small
  [CEL](https://cel.dev/) expression, e.g. `ageDays < 30 || commits <= 10`. By default, only the
  latest commit is kept.
* Realms in the `PURGING` state are deleted during the same scan.

Maintenance is run with the [admin tool]({{% ref "../admin-tool" %}}), ideally once a day:

```shell
java -jar polaris-bin-<version>/admin/quarkus-run.jar nosql maintenance-run
```

## Summary

Here is the whole design in five sentences:

1. Two tables: mutable **refs**, (almost always) immutable **objs**.
2. A change writes new objs, then moves **one** ref with a compare-and-swap.
3. Concurrent changes retry on top of each other, so they don't fail unless they really conflict.
4. Indexes start small inside the commit, and spill into stripes when they grow.
5. Objs are cached, refs are read once per request, and a mark-and-sweep cleans up the rest.

To set up Polaris with MongoDB, Cassandra or DynamoDB, see the
[metastores documentation]({{% relref "_index.md" %}}). To dig into the code, start with the
[persistence module README](https://github.com/apache/polaris/tree/main/persistence/nosql/persistence)
and the `Persistence` interface.
