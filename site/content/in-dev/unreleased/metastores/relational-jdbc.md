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
title: Relational JDBC
type: docs
weight: 100
---

The Relational JDBC metastore relies on a Quarkus-managed datasource. For more information, refer to
the [Quarkus datasource documentation] and [Quarkus configuration reference].

{{< alert important >}}
The JDBC metastore currently supports only PostgreSQL and CockroachDB databases.
{{< /alert >}}

## Configuration

Check below two configuration examples:

1. Regular JDBC connection with username and password.
2. AWS Aurora PostgreSQL metastore using IAM AWS authentication.

The examples show the basic configuration, but many other options are available. For more details, 
please refer to the [Quarkus configuration reference].

### 1. Relational JDBC metastore with username and password

Using environment variables:

```properties
POLARIS_PERSISTENCE_TYPE=relational-jdbc

QUARKUS_DATASOURCE_USERNAME=<your-username>
QUARKUS_DATASOURCE_PASSWORD=<your-password>
QUARKUS_DATASOURCE_JDBC_URL=<jdbc-url-of-postgres>
```

Using properties file:

```properties
polaris.persistence.type=relational-jdbc
quarkus.datasource.username=<your-username>
quarkus.datasource.password=<your-password>
quarkus.datasource.jdbc.url=<jdbc-url-of-postgres>
```

### 2. AWS Aurora PostgreSQL metastore using IAM AWS authentication

```properties
polaris.persistence.type=relational-jdbc
quarkus.datasource.jdbc.url=jdbc:postgresql://polaris-cluster.cluster-xyz.us-east-1.rds.amazonaws.com:6160/polaris
quarkus.datasource.jdbc.additional-jdbc-properties.wrapperPlugins=iam
quarkus.datasource.username=dbusername
quarkus.datasource.db-kind=postgresql
quarkus.datasource.jdbc.additional-jdbc-properties.ssl=true
quarkus.datasource.jdbc.additional-jdbc-properties.sslmode=require
quarkus.datasource.credentials-provider=aws

quarkus.rds.credentials-provider.aws.use-quarkus-client=true
quarkus.rds.credentials-provider.aws.username=dbusername
quarkus.rds.credentials-provider.aws.hostname=polaris-cluster.cluster-xyz.us-east-1.rds.amazonaws.com
quarkus.rds.credentials-provider.aws.port=6160
```

For more details about how to configure the AWS Aurora PostgreSQL metastore using IAM AWS
authentication, please refer to the [Quarkus Amazon RDS Client docs].

[Quarkus Amazon RDS Client docs]: https://docs.quarkiverse.io/quarkus-amazon-services/dev/amazon-rds.html#_configuration_reference

### Additional configuration

The following `polaris.persistence.relational.jdbc.*` properties tune retry behavior and database
type detection:

```properties
# Maximum number of attempts for retryable operations (default: 1, i.e. no retries).
# Values below 1 still run the operation once.
polaris.persistence.relational.jdbc.max-retries=3

# Maximum total time to spend on retries in milliseconds (default: 5000)
polaris.persistence.relational.jdbc.max-duration-in-ms=10000

# Initial delay between retries in milliseconds, doubled on each attempt (default: 100)
polaris.persistence.relational.jdbc.initial-delay-in-ms=200

# Explicitly set the database type instead of inferring it from JDBC metadata.
# Supported values: postgresql, cockroachdb
polaris.persistence.relational.jdbc.database-type=postgresql
```

For the full list of available properties with their types and defaults, please refer to the
[Configuring Polaris]({{% ref "../configuration" %}}) section.

## SQL Schema

### Schema Name

By default, Polaris stores its tables in a schema named `POLARIS_SCHEMA`. The schema is selected
entirely through the datasource configuration — the persistence code itself is agnostic of the
schema name. Polaris ships the following default in `application.properties`:

```properties
quarkus.datasource.jdbc.additional-jdbc-properties.currentSchema=POLARIS_SCHEMA
```

This sets the PostgreSQL (and CockroachDB) driver's `currentSchema` connection property on every
connection. To use a different schema — for example, to run multiple Polaris deployments in the
same database or to comply with a schema-naming policy — override this property:

```properties
quarkus.datasource.jdbc.additional-jdbc-properties.currentSchema=<your-schema-name>
```

Alternatively, set `currentSchema` directly in the JDBC URL; the URL takes precedence over the
property. The name is passed to the driver unquoted, so the database applies its usual identifier
case folding (for example, PostgreSQL folds it to lowercase).

{{< alert important >}}
**Upgrading an existing, pre-1.8.0 deployment to Polaris 1.8.0 or higher:** if your JDBC URL already
sets `currentSchema`, check it before upgrading. Earlier versions qualified every query with
`POLARIS_SCHEMA`, so the setting had no effect on where Polaris read and wrote. It is now what
selects the schema, and a value in the URL takes precedence over the shipped default — so an upgrade
can point Polaris away from its existing tables, and a subsequent bootstrap would create a second,
empty set of tables in the other schema. Either remove the setting from the URL, or point it at the
schema that already holds your Polaris tables. Deployments that never set `currentSchema` are
unaffected.
{{< /alert >}}

### Schema Structure

Starting with Polaris 1.9.0, each Polaris binary ships a single `schema.sql` script for each
supported database type.

For this release ({{< releaseVersion >}}), the corresponding SQL files are:

* PostgreSQL: [schema.sql]({{< github-polaris "persistence/relational-jdbc/src/main/resources/postgres/schema.sql" >}})
* CockroachDB: [schema.sql]({{< github-polaris "persistence/relational-jdbc/src/main/resources/cockroachdb/schema.sql" >}})

The `schema.sql` file is versioned, and contains the SQL statements to create the Polaris schema and
tables, as well as the initial data for the `version` table that tracks the schema version.

{{< alert note >}}
Prior to Polaris 1.9.0, each schema version used to have its own SQL file, e.g. `schema-v1.sql`,
`schema-v2.sql`, etc.
{{< /alert >}}

Polaris checks the `version` table on the first request to each realm, and fails fast with an
actionable error message if the recorded version does not match what the binary expects.

## Setting Up a Fresh Deployment

Setting up a fresh deployment is a two-step procedure:

1. **A database administrator creates the schema.** Polaris does not issue `CREATE SCHEMA`, since
   that is a privileged operation best performed by a DBA. For example:
   ```sql
   CREATE SCHEMA polaris_schema;
   ```
   The database user that Polaris runs with needs `USAGE` (and, for bootstrap, `CREATE`) privileges
   on that schema only.

2. **The [Admin Tool]({{% ref "../admin-tool" %}}) bootstraps the realm.** The bootstrap command
   creates the necessary SQL tables (using the `schema.sql` shipped with the binary) and the initial
   realm. The datasource must be configured with the same schema as the one created in step 1.

Using Docker:

```bash
docker run --rm -it \
  --env="polaris.persistence.type=relational-jdbc" \
  --env="quarkus.datasource.username=<your-username>" \
  --env="quarkus.datasource.password=<your-password>" \
  --env="quarkus.datasource.jdbc.url=<jdbc-url-of-postgres>" \
  --env="quarkus.datasource.jdbc.additional-jdbc-properties.currentSchema=POLARIS_SCHEMA" \
  apache/polaris-admin-tool:latest bootstrap -r <realm-name> -c <realm-name>,<client-id>,<client-secret>
```

Using the standalone JAR:

```bash
java \
  -Dpolaris.persistence.type=relational-jdbc \
  -Dquarkus.datasource.username=<your-username> \
  -Dquarkus.datasource.password=<your-password> \
  -Dquarkus.datasource.jdbc.url=<jdbc-url-of-postgres> \
  "-Dquarkus.datasource.jdbc.additional-jdbc-properties.currentSchema=POLARIS_SCHEMA" \
  -jar polaris-admin-tool.jar bootstrap -r <realm-name> -c <realm-name>,<client-id>,<client-secret>
```

Replace `POLARIS_SCHEMA` with the schema name created in step 1 if you chose a different name. See
the [Schema name](#schema-name) section for details. Alternatively, set `currentSchema` directly in
the JDBC URL; the URL takes precedence over the property.

For more details on the bootstrap command and other administrative operations, see the
[Admin Tool]({{% ref "../admin-tool" %}}) documentation.

## Upgrading Polaris

Upgrading Polaris on an existing installation requires two steps, in this order:

1. **Apply schema migrations** for each schema version between your current version and the target
   version (see below). Schema migrations must be applied **before** starting the new Polaris 
   binary. The first request to any realm whose recorded schema version does not match what the 
   binary expects will fail fast with an actionable error message.

2. **Bootstrap new realms** if needed. Re-bootstrapping an existing installation is not required
   unless you want to add new realms. The bootstrap command is idempotent — already-bootstrapped
   realms are simply ignored — so it can be safely run again if needed.

{{< alert important >}}
**Re-bootstrapping is not sufficient to upgrade the SQL schema.** Always apply schema migrations
first.
{{< /alert >}}

## Schema Upgrades

Starting with Polaris 1.9.0, schemas are versioned in git, and you can use regular diff tools
to compare schema files and see the differences between two release tags. Polaris release git tags
are of the form: `apache-polaris-<version>`, e.g. `apache-polaris-1.9.0`.

For example, to get the diff between the PostgreSQL schema SQL file between Polaris 1.9.0 and
1.10.0, you can run the following command:

```bash
git diff apache-polaris-1.9.0 apache-polaris-1.10.0 -- persistence/relational-jdbc/src/main/resources/postgres/schema.sql
```

Refer to the [Schema Version Reference](#schema-version-reference) table for links to the full
schema SQL file for each database type.

{{< alert important >}}
Git diffs of `schema.sql` are only possible starting from Polaris 1.9.0.
{{< /alert >}}

Older Polaris versions had each their own versioned schema file. Refer to the [Schema Version
Reference](#schema-version-reference) table for links to the specific SQL file for each database
type at the desired version.

### Migrating to schema v7

Schema v7 adds the `realm_purge` table, which records realms whose time-series data is still
pending deletion. Replace `polaris_schema` with your schema name throughout.

The schema version check is a strict equality: a node refuses to serve a realm whose recorded
version differs from the one the binary expects, in either direction. The table itself is a pure
addition that no earlier version reads or writes, so creating it and recording the new version can
be separated, which keeps the window where no node can serve down to the restart.

**Step 1 — create the table.** Safe to run while the previous version is still serving:

```sql
CREATE TABLE IF NOT EXISTS polaris_schema.realm_purge (
    realm_id TEXT NOT NULL,
    requested_at BIGINT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    claimed_by TEXT,
    claimed_at BIGINT,
    PRIMARY KEY (realm_id)
);
```

**Step 2 — optionally queue the realms purged before the upgrade.** A realm purged by an earlier
version left its events and metrics reports behind without recording anything in `realm_purge`, so
the drain will never reach that data. This queues every realm that still has time-series rows but no
entities, which is what a purged realm looks like:

```sql
INSERT INTO polaris_schema.realm_purge (realm_id, requested_at, status)
SELECT realm_id, (EXTRACT(EPOCH FROM now()) * 1000)::BIGINT, 'pending'
  FROM (SELECT DISTINCT realm_id FROM polaris_schema.events
        UNION
        SELECT DISTINCT realm_id FROM polaris_schema.scan_metrics_report
        UNION
        SELECT DISTINCT realm_id FROM polaris_schema.commit_metrics_report) purged
 WHERE NOT EXISTS (SELECT 1
                     FROM polaris_schema.entities e
                    WHERE e.realm_id = purged.realm_id)
ON CONFLICT (realm_id) DO NOTHING;
```

Run it immediately before step 3, after the last purge performed by the previous version: a realm
purged between this statement and the version change is not queued, because the previous version
does not record anything in `realm_purge`. It conflicts on `realm_id` and does nothing for a realm
already queued, so it is safe to run again. Run it when no realm is being bootstrapped, since a
realm is indistinguishable from a purged one until its first entity is written. Skipping this step
leaves that data in place; nothing else reclaims it, because the realm ids it is keyed by no longer
exist.

**Step 3 — record the new version, then start the new binary:**

```sql
UPDATE polaris_schema.version SET version_value = 7 WHERE version_key = 'version';
```

See [Draining Queued Realm Purges]({{% ref "../admin-tool" %}}#draining-queued-realm-purges) for
the command that consumes the new table.

## Schema Version Reference

The table below maps each released Polaris version to the JDBC schema version it ships with:

| Schema version | Polaris version                                 | Notable schema changes                                                                                                                             | Full schema SQL             |
|----------------|-------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------|-----------------------------|
| v1             | 1.0.0&#8209;incubating                          | Initial schema                                                                                                                                     | [PG][v1-pg]                 |
| v2             | 1.1.0&#8209;incubating                          | Added `entities.location_without_scheme` column and `idx_locations` index                                                                          | [PG][v2-pg]                 |
| v3             | 1.2.0&#8209;incubating – 1.3.0&#8209;incubating | Added `events` table                                                                                                                               | [PG][v3-pg]                 |
| v4             | 1.4.0 – 1.6.0                                   | Added `scan_metrics_report` and `commit_metrics_report` tables; added `idempotency_records` table; added indexes on `entities` and `grant_records` | [PG][v4-pg] · [CRD][v4-crd] |
| v5             | 1.7.0                                           | `events.catalog_id` made nullable; `idempotency_records` removed                                                                                   | [PG][v5-pg] · [CRD][v5-crd] |
| v6             | 1.8.0                                           | Changed `idx_locations` index definition; added missing indexes on CockroachDB                                                                     | [PG][v6-pg] · [CRD][v6-crd] |
| v7             | 1.10.0                                          | Added `realm_purge` table                                                                                                                          | [PG][v7-pg] · [CRD][v7-crd] |

[Quarkus configuration reference]: https://quarkus.io/guides/config-reference
[Quarkus datasource documentation]: https://quarkus.io/guides/datasource

[v1-pg]: https://github.com/apache/polaris/blob/apache-polaris-1.0.0-incubating/persistence/relational-jdbc/src/main/resources/postgres/schema-v1.sql
[v2-pg]: https://github.com/apache/polaris/blob/apache-polaris-1.1.0-incubating/persistence/relational-jdbc/src/main/resources/postgres/schema-v2.sql
[v3-pg]: https://github.com/apache/polaris/blob/apache-polaris-1.2.0-incubating/persistence/relational-jdbc/src/main/resources/postgres/schema-v3.sql
[v4-pg]: https://github.com/apache/polaris/blob/apache-polaris-1.4.0/persistence/relational-jdbc/src/main/resources/postgres/schema-v4.sql
[v4-crd]: https://github.com/apache/polaris/blob/apache-polaris-1.4.0/persistence/relational-jdbc/src/main/resources/cockroachdb/schema-v4.sql
[v5-pg]: https://github.com/apache/polaris/blob/apache-polaris-1.7.0/persistence/relational-jdbc/src/main/resources/postgres/schema-v5.sql
[v5-crd]: https://github.com/apache/polaris/blob/apache-polaris-1.7.0/persistence/relational-jdbc/src/main/resources/cockroachdb/schema-v5.sql
[v6-pg]: https://github.com/apache/polaris/blob/apache-polaris-1.8.0/persistence/relational-jdbc/src/main/resources/postgres/schema-v6.sql
[v6-crd]: https://github.com/apache/polaris/blob/apache-polaris-1.8.0/persistence/relational-jdbc/src/main/resources/cockroachdb/schema-v6.sql
[v7-pg]: https://github.com/apache/polaris/blob/apache-polaris-1.10.0/persistence/relational-jdbc/src/main/resources/postgres/schema.sql
[v7-crd]: https://github.com/apache/polaris/blob/apache-polaris-1.10.0/persistence/relational-jdbc/src/main/resources/cockroachdb/schema.sql
