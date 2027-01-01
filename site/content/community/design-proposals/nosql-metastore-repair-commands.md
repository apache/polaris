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
linkTitle: NoSQL Metastore Repair Commands
title: Admin commands to check and repair the NoSQL metastore
weight: 20
---

**Status: Discussion draft.** Publication records the proposal; it does not establish community agreement or describe delivered functionality.

This proposes four new `polaris-admin nosql` subcommands to find and repair inconsistencies in the NoSQL metastore: `check`, `drop-dangling`, `restore` and `recreate-namespace`.
`check` reports inconsistencies without changing anything.
`drop-dangling` removes index entries whose object is missing, when nothing else depends on them.
`restore` brings back earlier state at one of three scopes: a single entry, a single reference, or all metastore references of a realm.
`recreate-namespace` rebuilds a dangling namespace for which no earlier state is left, so that its children become reachable again.

The decision requested is agreement on the scope and safety model of these commands: what each one may change, and under which preconditions.
Option names, defaults and output formats are given as proposals and can be settled in the implementation pull requests.

## 1. The problem: dangling index entries

In the NoSQL metastore, every kind of entity lives behind a named reference (a *ref*).
A ref points to a head commit object.
The head holds a name index (entity name to object reference) and an ID index (stable ID to name), and each name-index entry points to a separately stored entity object.

Polaris writes objects before it moves a ref, so a correct commit never leaves an entry pointing to a missing object.
Dangling entries come from defects and from events outside the normal write path:

- commit defects fixed in Apache Polaris 1.9.0: after an ambiguous reference update, for example a timeout, the commit cleanup could delete objects of a head that had in fact been published ([#5589](https://github.com/apache/polaris/issues/5589), fixed by [#5600](https://github.com/apache/polaris/pull/5600)); after a partial write failure, a retry could publish a head referencing objects that were never written ([#5741](https://github.com/apache/polaris/pull/5741)).
  Upgrading does not repair entries left by earlier versions;
- asynchronous replication across regions, where a commit becomes visible before the objects it references;
- a backup restored from inconsistent points in time, for example a references table newer than the objects table;
- an object purged by mistake, for example by a defect in maintenance or a time-to-live accidentally set on the objects table;
- a manual delete in the database.

On `main`, such a dangling entry reads as "not found".
The Iceberg config endpoint answers 404 for the affected catalog, and `createCatalog` with the same name creates a new catalog object and overwrites the entry, hiding the inconsistency.

[#6493](https://github.com/apache/polaris/pull/6493) (in review) makes the server detect and refuse.
A lookup that lands on a missing entity object fails with an `IllegalStateException` whose message starts with "Inconsistent metastore in realm …".
Clients get HTTP 500, as they already do for a missing ref head or a missing index stripe.
`createCatalog` and the location-overlap check fail the same way before writing anything, and listings skip such entries and log them as errors.

That change deliberately repairs nothing: whether to drop an entry, restore earlier state or investigate further is an operator decision.
Today the only repair path is editing the database by hand.
The NoSQL persistence already keeps what a repair needs, a bounded list of previous heads per ref (`Reference.previousPointers()`, documented for disaster recovery) and a commit log with timestamps, but no tool uses it.

The material a repair needs does not last.
An earlier version of a dangling entity is only referenced by older commits, so the next maintenance run can purge it, and with it the chance of recovering the entity.
Operators should suspend maintenance as soon as they find an inconsistency: stop scheduling [`nosql maintenance-run`](https://polaris.apache.org/in-dev/unreleased/admin-tool/#running-nosql-maintenance), or, with the Helm chart, set `maintenance.jobs.nosql-maintenance.enabled` to `false`.
To make this the default behavior, `maintenance-run` refuses to purge a realm while the last `check` of that realm reported dangling entries that are not repaired yet (section 3).
The commands below report how much history is still available.

## 2. What the commands operate on

The commands work on the refs that hold a realm's metastore state:

- **Realm refs:** `root`, `catalogs`, `principals`, `principal-roles`, `grants`, `immediate-tasks`, `policy-mappings`.
- **Per-catalog refs:** `cat/<catalogId>/roles` and `cat/<catalogId>/heads/main`, for every catalog in the `catalogs` index.

System refs that are not metastore state are out of scope: `realms`, `maintenance-runs` and `privileges-mapping`.

Two secondary indexes need special handling: the locations index of `cat/<catalogId>/heads/main` (location to a set of stable IDs) and the client-ID index of `principals`.
Their keys are derived from the entity object, so when that object is gone the commands find the affected entries by scanning for the entity's stable ID.
The stable ID of a dangling entry is itself recovered from the ID index, which maps stable IDs to names.

Each commit has a sequence number, a parent chain and a `createdAtMicros` timestamp, and `Commits.commitLog()` walks a ref's history from the newest commit by following parent links.
Each ref also keeps the values its pointer has held before (`Reference.previousPointers()`, up to a configured number) in the same database row as the ref itself.
They remain available when commit objects are lost, for example after replication lag or data corruption, so they can reach earlier heads that the commit log can no longer get to.
Previous pointers and parent links usually describe the same chain, but not necessarily: each has its own bound, and a pointer update made outside the committer, such as a `restore` of a ref whose head object is missing (section 5.3), records a previous pointer that is not the new head's parent.
The commands therefore treat them as two separate sources of earlier heads.

All commands select realms with `-r`/`--realm`, like `bootstrap` and `purge`.

Commands that write run as a dry run unless they are given a confirmation code.
The dry run prints the planned changes and the code to pass with `--confirmation-code` to apply them.
The code is derived deterministically from the realm, the command, its target and the current heads of the refs it changes.
It cannot be guessed without running the dry run, and it no longer matches if one of those refs changes after the dry run, in which case the operator reviews a new dry run.
These commands are meant to be run by an operator, not unattended.

All commands print human-readable text by default and JSON with `--output json`, so that results can be processed by scripts or attached to support tickets.
The JSON output carries a schema version.

## 3. `nosql check`

`check` reports every inconsistency in the metastore refs of one or more realms.
It writes nothing, so it can run while servers are up, and it exits with a non-zero status when it finds a problem.

For every ref in scope, it verifies that:

1. the ref's head object exists and can be read;
2. every index stripe of the name and ID indexes exists and can be deserialized;
3. every name-index entry points to an entity object that exists and can be deserialized;
4. the name and ID indexes agree in both directions;
5. locations-index and client-ID-index entries refer to stable IDs that exist.

A problem in one ref or one stripe does not stop the check: `check` reports it, skips what it cannot read, and continues with the rest.

On a running system, a ref can change while `check` walks it.
A newer commit can replace an entry, and a maintenance run can then purge the object that the head `check` started from still references.
Before reporting a missing object, `check` therefore re-reads the current head of the ref, bypassing the cache, and reports the problem only if the current head still references that object.
`check` applies this rule whatever the server does for its own request snapshots, because walking a whole ref takes much longer than serving a request.

With `--history`, it also checks each earlier head that is still retained, from the previous pointers and the commit log, and reports which ones are fully intact, with their commit IDs.
For each dangling entry, it reports the newest earlier commit in which that entry still resolves, if any.
This tells the operator which `restore` targets are usable.

`check` reads the entity object behind every name-index entry, so its cost grows with the number of entities: one point read per entry, fetched in batches.
It is meant to run on the realms where an inconsistency is suspected, for example after an "Inconsistent metastore" error or a disaster recovery, rather than as a continuous scan of every realm of a large deployment.
Like maintenance, it should be rate-limited so that it does not compete with the servers.

Proposed options: `-r`/`--realm` (repeatable, all realms when omitted), `--ref` to limit the check to one ref, `--history`, and `--output`.

`check` records, for each realm it processes, when it ran and the dangling entries it found.
By default, `maintenance-run` refuses to purge a realm whose last recorded `check` found dangling entries that are not repaired yet, and reports them; the repair commands, or a later `check` that finds nothing, clear the record.
An explicit option overrides this once the operator has decided not to repair those entries.

This default costs nothing per entry.
Maintenance identifies what to retain by reading index stripes and container objects; it never reads the entity objects behind the entries.
Verifying every entry in every run would add one point read per entity, which at the scale of thousands of realms with tens of thousands of tables each would dominate the cost of a run.
An operator who wants that verification anyway can ask for it with `maintenance-run --verify`, which runs the checks of `check` before purging.

Illustrative output (format not final):

```
$ polaris-admin nosql check --realm default --history
default  catalogs             'sales'    ObjRef{type=cat, id=123}   entity object missing     resolves in commit 7f3a9c (3 heads back)
default  cat/42/heads/main    'ns.tbl'   ObjRef{type=itbl, id=987}  entity object unreadable  no earlier version retained
2 problems found in 9 references
```

## 4. `nosql drop-dangling`

`drop-dangling` removes dangling entries from a ref, so that only the broken entity is lost.
It writes a new commit through the normal committer and never rewrites existing objects.
The committer's compare-and-swap keeps the change atomic for that ref, and every attempt, retries included, starts from the then-current head.
An entry is removed only if, in that head, it still points to the same missing object; an entry that a server re-pointed in the meantime is left alone.
This is what makes it safe to run while servers are up.

For each dangling entry, it removes:

- the name-index entry and the matching ID-index entry;
- locations-index entries that hold the entity's stable ID, on `cat/<catalogId>/heads/main`;
- the client-ID-index entry, on `principals`.

It refuses to remove an entry when other state still depends on it, and lists what depends on it instead:

- a dangling namespace that still has children, because removing it would orphan the whole subtree; `restore --entry` or `recreate-namespace` repairs it instead;
- a dangling catalog whose per-catalog refs still hold content: tables, views, namespaces, policies, or catalog roles other than the one created with the catalog.
  Removing the entry would make that content unreachable, re-creating a catalog with the same name would give an empty catalog, and maintenance would eventually purge the original content.

Removing a dangling table or view also loses its metadata location, which was stored in the missing object.
When `check` reports an earlier version of the entry, the dry run of `drop-dangling` points to `restore --entry` instead.

It leaves cross-ref cleanup to existing mechanisms.
Maintenance already removes grants and policy mappings that refer to entities that no longer exist.

Proposed options: `-r`/`--realm` (required), `--ref`, `--entry <name>` for one entry or `--all` for every dangling entry found, `--confirmation-code` and `--output`.

## 5. `nosql restore`

`restore` brings back earlier state.
It has three scopes, from the narrowest to the widest:

- `--ref <name> --entry <entry>` restores one dangling entry from the newest earlier commit in which it still resolves, and leaves the rest of the ref unchanged.
- `--ref <name> --latest-consistent` restores one ref to its newest earlier head that passes `check`, discarding every later commit on that ref.
  `--ref <name> --commit <id>` restores one ref to a specific earlier head, identified by the commit ID that `check --history` reports.
- `--as-of <timestamp>` restores every metastore ref of a realm to its state at time T.

The narrowest scope that repairs the problem loses the least.
For a dangling catalog entry, for example, `--entry` brings back the catalog and keeps every other catalog change, while restoring the whole `catalogs` ref only fits when the dangling entry came with its most recent commits.

### 5.1 Restoring one entry

`--entry` walks the retained history of the ref, from its previous pointers and its commit log, newest first, and stops at the first commit in which the entry maps to an object that exists, can be read, and has the same stable ID as the dangling entry.
It then commits a change that points the entry back to that object, and updates the secondary indexes for that version of the entity.
Every other entry of the ref stays as it is.

The entity comes back as it was in that commit, so changes made to it later are lost.
For a table, this means an earlier metadata location: Iceberg commits made after that version are no longer visible, and their files are left as orphans.
The dry run shows the entity version and the last update time of the version it would restore.

When no earlier version is retained, `--entry` refuses.
For a namespace, `recreate-namespace` (section 6) is then the remaining repair.

### 5.2 Restoring one ref

`--latest-consistent` and `--commit` cover two cases: the current head itself is broken, or the most recent commits on the ref introduced dangling entries and the operator accepts losing them.
The dry run lists every commit that would be discarded.

`--latest-consistent` is the usual choice.
It tests the candidates newest first, previous pointers and then the commit log of the oldest intact one, and picks the first head that passes `check`.
Previous pointers come first because they are stored with the ref itself: they can reach an earlier head across a gap of lost commit objects, which the commit log, following parent links from the head, cannot cross.

`--commit <id>` is for when the operator needs a specific earlier state, for example one from before a change that is consistent but unwanted.
It accepts any earlier head that `check --history` lists, from either source.
A commit ID keeps designating the same commit when new commits land, unlike a position counted from the head.

### 5.3 A new commit, not a pointer rewind

In all three scopes, `restore` writes a new head and does not move the ref back to an earlier commit.
For `--latest-consistent`, `--commit` and `--as-of`, the content of the new head is copied from the chosen earlier commit: the same index stripes, a new object ID, the next sequence number, and the current head as parent.

- Sequence numbers stay monotonic, so consumers of the commit log never see a reused value.
- The rewound-away history stays in the log, so a restore can be undone by another restore.
- A ref that had no commit at or before T gets a commit with an empty container, because a ref's pointer can never become empty again.

When the current head object is missing, `restore` cannot use the committer, which reads the head first.
In that case it writes the new commit itself and updates the pointer with the same compare-and-swap.

### 5.4 Choosing the target state of `--as-of`

With `--as-of`, `restore` selects, for each realm ref, the newest commit whose `createdAtMicros` is at or before T.
It then selects the per-catalog refs of every catalog in the restored `catalogs` index the same way.
Catalogs created after T are absent from the restored index; their refs are left unchanged and become unreachable.

### 5.5 Consistency guarantee of `--as-of`

The NoSQL metastore commits each ref on its own.
An operation that touches several refs performs nested commits; `createCatalog`, for example, commits the catalog roles, then the grants, then the catalog.
A cut at time T can therefore contain the same partial states that a server crash at T would leave, and `restore` guarantees no more than that: the restored state is as consistent as a crash at T.

The cross-ref references examined so far are all tolerated in such partial states: grants and policy mappings that refer to missing entities are ignored and removed by maintenance, and per-catalog refs without a catalog are unreachable.

Commit timestamps come from the clock of the node that wrote them, so clock skew can place an effect before its cause in the cut.
The dry run reports commits that fall within a skew window around T, so the operator can pick a quieter point in time.

### 5.6 Running while servers are up

`restore` writes ordinary commits from immutable earlier state, so it can run while servers are up.
Servers read ref heads without the reference cache, objects are immutable and identified by their ID, and the NoSQL metastore has no entity cache, so servers see a restored ref as soon as its commit lands.

With `--as-of`, the restore commits one ref after another.
A write that a server commits to a ref before that ref is restored is discarded with the rest of the history after T; a write committed after it is kept on top of the restored state, and can refer to state that the restore removed.
Such references are tolerated as described in section 5.5, but which writes survive is not predictable.
Operators should therefore stop writes to the realm for the duration of an `--as-of` restore, for example by blocking client access.

### 5.7 Preconditions

`restore` refuses to run unless all of the following hold:

- **The target is retained.** The earlier commit, and every object it references, must still exist.
  With `--as-of`, every ref in scope must have a retained commit at or before T.
- **The target state passes `check`.** Nothing is written if the restored state would itself contain dangling entries.
- **Credentials are handled explicitly.** If the restore would change a principal's stored credentials (its client ID or the salted hashes of its secrets) or bring back a deleted principal, the operator must choose how to handle them.
  `--allow-credential-rollback` restores them as they were.
  `--reset-credentials` invalidates the credentials of every principal, and gives the root principal new credentials so that the administrator keeps access; the administrator then resets the credentials of each other principal that needs access again, through the management API.
  The root principal is the one that `bootstrap` creates (polaris-core's `PolarisEntityConstants.getRootPrincipalName()`).
  The metastore has no notion of it, so it is the `restore` command that looks up that principal and writes its new credentials.
  The new root credentials are given the same way as for `bootstrap`: with `--credential` or `--credentials-file`, or generated and printed with `--print-credentials`.
  The dry run lists the affected principals.

Without a confirmation code, it prints for each ref the chosen commit, the number of commits rewound, and the entities that would reappear, disappear or change version.

### 5.8 What a restore does not undo

- Object storage is not rewound.
  A table dropped with purge after the restored point comes back pointing to deleted files, and files written after that point are left as orphans.
- Unless `--reset-credentials` is used, credentials rotated after the restored point revert to their earlier values, which can re-enable a credential that was rotated because it leaked.
- Task entities are restored, but they are not run again: Polaris runs a task only in the process that created it, and no component currently re-reads persisted tasks.
- The undo window closes at the next maintenance run, which purges the rewound-away history.

## 6. `nosql recreate-namespace`

`recreate-namespace` rebuilds a dangling namespace when no earlier version of it is retained, typically a namespace whose children `drop-dangling` would orphan.

It writes a new namespace object from what the indexes still hold: the stable ID from the ID index, and the name and parent from the entry's key.
It then points the existing entry to that object, so the namespace keeps its stable ID.
Its children, which refer to their parent by that ID, become reachable again, and the grants and policy mappings attached to the namespace apply again.

The namespace's properties, including its location, only existed in the missing object and cannot be recovered.
The namespace is created without properties, and its own locations-index entries are removed.
The output lists what was rebuilt, and the operator then sets the properties again through the regular namespace API.

`recreate-namespace` refuses an entry that `restore --entry` can still repair, because restoring the earlier version loses less.
It does not depend on retained history.
Like `drop-dangling`, it writes a new commit, and it can run while servers are up.

Proposed options: `-r`/`--realm` (required), `--ref`, `--entry <name>`, `--confirmation-code` and `--output`.

## 7. Prerequisite: history retention

`restore` can only go back as far as maintenance retains history.
Every history rule under `polaris.persistence.nosql.maintenance.catalog` defaults to `false`, which keeps only the most recent commit.
On a default setup, `restore` therefore only works until the next maintenance run after the damage.
[#5135](https://github.com/apache/polaris/pull/5135) replaces these rules with plain commit counts, keeping the current default of one commit.
A proposal for different defaults should follow that change; the documentation of `restore` will point to these settings and explain the storage cost.

[#6513](https://github.com/apache/polaris/pull/6513) makes maintenance also retain every commit that was the head of its ref during the maintenance grace time, with the objects it references.
A request working on a snapshot younger than the grace time then never finds a missing object, which is what lets the server treat any missing object as an inconsistency.

Retention of the `catalogs` history needs a fix of its own.
`CatalogRetainedIdentifier` keeps only the newest `CatalogObj` for each catalog name across the retained commits, but every catalog update writes a new object.
Older retained `catalogs` heads can therefore refer to catalog objects that maintenance has purged, whether they are retained by a retention rule or by #6513.
[#6514](https://github.com/apache/polaris/pull/6514) retains the object of every entry of every retained commit, as the other refs already do.
The additional storage is bounded by the catalog updates within the retained history, and catalogs are few compared to the table objects that the retention of `cat/<catalogId>/heads/main` already keeps for every entry.

## 8. Alternatives and tradeoffs

**Repair automatically in the server.** This is the behavior that [#6493](https://github.com/apache/polaris/pull/6493) removes: `createCatalog` replaces the dangling entry.
It hides the inconsistency, can discard data that a restore could have recovered, and takes a decision that belongs to the operator.

**Drop dangling entries lazily when they are read.** This has the same drawbacks, and it would make reads write.

**Rewind the ref pointer to the earlier commit.** This is simpler than writing a new commit, but it reuses sequence numbers, loses the rewound-away history immediately, and cannot express an empty state.

**Offer only whole-ref or whole-realm restores.** A dangling entry that is old, with many valid commits after it, would then cost every one of those commits.
`--entry` repairs it alone, at the price of reverting that one entity to an earlier version.

**Synthesize missing objects for every entity type.** Only a namespace can be rebuilt usefully from the indexes.
A synthesized table without a metadata location, or a catalog without its storage configuration, would look valid while being unusable.

**Offer only the single-ref scopes.** Rewinding refs one at a time leaves the operator to work out which refs belong together and when.
`--as-of` applies one rule to all refs and bounds the result by the crash-at-T guarantee.

**Rely on database backups or point-in-time recovery.** These work at the level of the whole database, so they rewind every realm and every kind of state, and they depend on the backend.
They also do not help when the inconsistency comes from the backup itself.
`restore` works on one realm, from the metastore's own history; both approaches can coexist.

**Leave principals out of time travel.** This avoids reverting credentials, but it breaks the guarantee that all metastore refs describe the same point in time.
This proposal keeps principals in scope and makes the operator choose, when credentials would change, between restoring them and resetting them.

## 9. Compatibility, delivery and next steps

The commands add no public API or SPI, and they change no storage format: `drop-dangling`, `restore` and `recreate-namespace` write ordinary commits in the existing formats.

Proposed delivery, in this order:

1. [#6513](https://github.com/apache/polaris/pull/6513) and [#6514](https://github.com/apache/polaris/pull/6514): the maintenance fixes described in section 7 (in review).
2. [#6493](https://github.com/apache/polaris/pull/6493): detect and refuse dangling entries in the server (in review), which relies on step 1.
3. `nosql check`, `nosql drop-dangling`, and the refusal of `maintenance-run` to purge a realm whose last `check` reported dangling entries.
4. `nosql restore` with `--entry`, `--latest-consistent` and `--commit`, and `nosql recreate-namespace`.
   These cover the repairs most incidents need: they use whatever history is still retained, if any.
5. `nosql restore --as-of`.
6. A separate proposal for retention defaults, after [#5135](https://github.com/apache/polaris/pull/5135).

Open points for discussion:

- whether the commands enumerate refs through a persistence API that lists all refs of a realm, or derive them from the fixed list of realm refs and the `catalogs` index;
- confirming, for every operation that commits to several refs, that the partial states it can leave are tolerated as described in section 5.5;
- reading commit timestamps without the persistence cache, since `createdAtMicros` is documented as inconsistent through a caching persistence, and confirming that commit objects are written only once;
- where `check` records its results, for example next to the maintenance run log, and how the repair commands clear them;
- whether `--realm` should be required for the commands that write.

The community is asked to agree on the scope and safety model of the commands described above, so that implementation pull requests can follow in the proposed order.
