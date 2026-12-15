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
title: Admin Tool
type: docs
weight: 300
---

Polaris includes a tool for administrators to manage the [metastore]({{% ref "metastores" %}}).

The tool is available as a Docker image: `apache/polaris-admin-tool`. It can also be downloaded as part of the [binary distribution]({{% ref "getting-started/binary-distribution" %}}).

{{< alert note >}} 
The tool must be built with the necessary database drivers to access the metastore database. 
The default build includes drivers for the PostgreSQL and NoSQL (MongoDB) backends.
{{< /alert >}}

## Usage

Please make sure the admin tool and Polaris server are at the same version before using it.
To run the standalone JAR, use the following command:

If you downloaded the [binary distribution]({{% ref "getting-started/binary-distribution" %}}), you
can run the admin tool as follows:

```shell
java -jar polaris-bin-<version>/admin/quarkus-run.jar --help
```

Make sure to replace `<version>` with the actual version of Polaris you are using.

To run the Docker image instead, use the following command:

```shell
docker run apache/polaris-admin-tool:latest --help
```

The basic usage of the Polaris Admin Tool is outlined below:

```
Usage: polaris-admin-tool.jar [-hV] [COMMAND]
Polaris administration & maintenance tool
  -h, --help      Show this help message and exit.
  -V, --version   Print version information and exit.
Commands:
  help         Display help information about the specified command.
  bootstrap    Bootstraps realms and root principal credentials.
  purge        Purge realms and all associated entities.
  relational-jdbc  Sub-commands specific to relational-JDBC persistence.
  nosql            Sub-commands specific to NoSQL persistence.
```

## Configuration

The Polaris Admin Tool must be executed with the same configuration as the Polaris server. The
configuration can be done via environment variables or system properties.

If you start the tool with the `bin/admin` script of the
[binary distribution]({{% ref "getting-started/binary-distribution" %}}), you can also set the
configuration in the `admin/config/application.properties` file. The script runs the tool from the
`admin` directory; if you run `quarkus-run.jar` directly from another directory, the file is not
read.

At a minimum, it is necessary to configure the Polaris Admin Tool to connect to the same database
used by the Polaris server.

See the [Metastores]({{% ref "metastores" %}}) section for more information on configuring the
database connection. See [Configuration Reference]({{% ref "configuration/configuration-reference"
%}}) for the full list of configuration options.

Note: Polaris does not create the database schema. The schema (by default `polaris_schema`, selected
through the JDBC driver's `currentSchema` connection property) must already exist before bootstrapping;
creating it is a database-administrator task. See the [Metastores]({{% ref "metastores" %}}) section for
details.

## Bootstrapping Realms and Principal Credentials

The `bootstrap` command is used to bootstrap realms and create the necessary principal credentials
for the Polaris server. This command is idempotent and can be run multiple times without causing any
issues. If a realm is already bootstrapped, running the `bootstrap` command again will not have any
effect on that realm.

If you have downloaded the [binary distribution]({{% ref "getting-started/binary-distribution" %}}),
you can run the `bootstrap` command as follows:

```shell
java -jar polaris-bin-<version>/admin/quarkus-run.jar bootstrap --help
```

You can also use the Docker image to run the `bootstrap` command:

```shell
docker run apache/polaris-admin-tool:latest bootstrap --help
```

The basic usage of the `bootstrap` command is outlined below:

```
Usage: polaris-admin-tool.jar bootstrap [-hV] ([-r=<realm> [-r=<realm>]...
                                        [-c=<realm,clientId,clientSecret>]...
                                        [-p]] | [[-f=<file>]])
Bootstraps realms and root principal credentials.
  -h, --help                Show this help message and exit.
  -V, --version             Print version information and exit.
Standard Input Options:
  -c, --credential=<realm,clientId,clientSecret>
                            Root principal credentials to bootstrap. Must be of
                              the form 'realm,clientId,clientSecret'.
  -p, --print-credentials   Print root credentials to stdout
  -r, --realm=<realm>       The name of a realm to bootstrap.
File Input Options:
  -f, --credentials-file=<file>
                            A file containing root principal credentials to
                              bootstrap.
```

Every realm passed with `--realm` must have a matching `--credential`, unless
`--print-credentials` is given. Without one of the two, that realm's root principal would be
created with a randomly generated secret that is never shown, leaving the realm unusable; the
command lists the realms that are missing credentials and exits without bootstrapping
anything. This does not apply to `--credentials-file`, where the realms to bootstrap are taken
from the file's own entries. Such a file must name at least one realm; one that names none is
rejected rather than reported as a bootstrap that succeeded.

For example, to bootstrap the `realm1` realm and create its root principal credential with the
client ID `admin` and client secret `admin`, you can run the following commands:

Example for the PostgreSQL backend:

```bash
docker run --rm -it \
  --env="polaris.persistence.type=relational-jdbc" \
  --env="quarkus.datasource.username=<your-username>" \
  --env="quarkus.datasource.password=<your-password>" \
  --env="quarkus.datasource.jdbc.url=<jdbc-url-of-postgres>" \
  apache/polaris-admin-tool:latest bootstrap -r realm1 -c realm1,admin,admin
```

Example for the NoSQL (MongoDB) backend:

```bash
docker run --rm -it \
  --env="polaris.persistence.type=nosql" \
  --env="polaris.persistence.nosql.backend=MongoDb" \
  --env="quarkus.mongodb.database=polaris" \
  --env="quarkus.mongodb.connection-string=<mongodb-connection-string>" \
  apache/polaris-admin-tool:latest bootstrap -r realm1 -c realm1,admin,admin
```

As you can see, the Polaris Admin Tool must be executed with appropriate configuration to connect to the same database used by the Polaris server. The configuration can be done via environment variables (as above) or system properties.

To know which configuration options you should use, read the [Metastores]({{% ref "metastores" %}}) section and the documentation of the specific metastore backend you are using.

## Retiring a Realm

Retiring a realm is destructive and irreversible, and always an explicit operator action: Polaris
never retires a realm by itself. The steps below are for the relational-JDBC backend.

What is removed is the realm's Polaris metadata, its events and its metrics reports. The table data
and metadata files in object storage are not touched.

1. Remove the realm from `polaris.realm-context.realms` on every node and roll the deployment. This
   blocks new requests for the realm: the realm context resolver rejects every request naming it
   with `Unknown realm`. It also matters with auto-bootstrap: a node restarting while the realm is
   still listed bootstraps it again.

2. Wait for the roll to finish, for in-flight requests to drain, and for buffered events to be
   written, since events are not necessarily persisted by the request that produced them.

3. Run [`purge -r <realm>`](#purging-realms-and-principal-credentials) with the admin tool. The
   admin tool does not go through the realm resolver, so it does not need the realm in its own
   configuration.

4. Let [`relational-jdbc purge-drain`](#draining-queued-realm-purges) delete the events and metrics
   reports. `purge` returns as soon as the metastore records are deleted and the realm is queued.

5. Keep the realm out of the configuration, unless the name is deliberately reused later with a new
   bootstrap.

## Purging Realms and Principal Credentials

The `purge` command is used to remove realms and principal credentials from the Polaris server.

{{< alert warning >}}
Running the `purge` command will remove all data associated with the specified realms!
This includes all entities (catalogs, namespaces, tables, views, roles), all principal
credentials, grants, and any other data associated with the realms.
{{< /alert >}}

If you have downloaded the [binary distribution]({{% ref "getting-started/binary-distribution" %}}), you can run the `purge` command as follows:

```shell
java -jar polaris-bin-<version>/admin/quarkus-run.jar purge --help
```

You can also use the Docker image to run the `purge` command:

```shell
docker run apache/polaris-admin-tool:latest purge --help
```

The basic usage of the `purge` command is outlined below:

```
Usage: polaris-admin-tool.jar purge [-hV] -r=<realm> [-r=<realm>]...
Purge realms and all associated entities.
  -h, --help            Show this help message and exit.
  -r, --realm=<realm>   The name of a realm to purge.
  -V, --version         Print version information and exit.
```

For example, to purge the `realm1` realm, you can run the following commands:

Example for the PostgreSQL backend:

```bash
docker run --rm -it \
  --env="polaris.persistence.type=relational-jdbc" \
  --env="quarkus.datasource.username=<your-username>" \
  --env="quarkus.datasource.password=<your-password>" \
  --env="quarkus.datasource.jdbc.url=<jdbc-url-of-postgres>" \
  apache/polaris-admin-tool:latest purge -r realm1
```

Example for the NoSQL (MongoDB) backend:

```bash
docker run --rm -it \
  --env="polaris.persistence.type=nosql" \
  --env="polaris.persistence.nosql.backend=MongoDb" \
  --env="quarkus.mongodb.database=polaris" \
  --env="quarkus.mongodb.connection-string=<mongodb-connection-string>" \
  apache/polaris-admin-tool:latest purge -r realm1
```

Again, the Polaris Admin Tool must be executed with appropriate configuration to connect to the same database used by the Polaris server. The configuration can be done via environment variables (as above) or system properties.

{{< alert note >}}
On the relational-JDBC backend, `purge` does not delete the realm's time-series data inline; it
queues the realm for the [`relational-jdbc purge-drain`](#draining-queued-realm-purges) command.
{{< /alert >}}

## Draining Queued Realm Purges

On the relational-JDBC backend, purging a realm does not delete its time-series data (events and
metrics reports) inline. Instead, the realm is queued for asynchronous, batched deletion, and the
`relational-jdbc purge-drain` command processes that queue.

{{< alert note >}}
The `relational-jdbc purge-drain` command applies to the relational-JDBC backend only. Against any other persistence
type it exits with a usage error rather than doing nothing, so a job that runs it across deployments
with mixed backends will fail on the others. On the NoSQL backend this data is reclaimed by
[NoSQL maintenance](#running-nosql-maintenance) instead.
{{< /alert >}}

The command is safe to run repeatedly and concurrently across nodes: each queued realm is claimed for
the duration of a lease, which the drain extends while it works, and a realm left unfinished (e.g.
because a node stopped) is resumed by another run once that lease expires. A drain whose claim is
taken over stops and leaves the realm to its new owner. It is intended to be scheduled to run
periodically, for example once per day.

A realm bootstrapped again under the same name before its drain has run keeps its own data: a drain
only deletes records written before the purge was requested. Purging that name a second time carries
the drain forward to the later purge, so nothing written in between is left behind.

If you have downloaded the [binary distribution]({{% ref "getting-started/binary-distribution" %}}), you can run the `relational-jdbc purge-drain` command as follows:

```shell
java -jar polaris-bin-<version>/admin/quarkus-run.jar relational-jdbc purge-drain --help
```

You can also use the Docker image to run the `relational-jdbc purge-drain` command:

```shell
docker run apache/polaris-admin-tool:latest relational-jdbc purge-drain --help
```

The basic usage of the `relational-jdbc purge-drain` command is outlined below:

```
Usage: polaris-admin-tool.jar relational-jdbc purge-drain [-hV]
       [--batch-size=<batchSize>] [--claim-lease-ms=<claimLeaseMs>]
       [-r=<realm>]...
Drain queued realm purges (relational-JDBC backend).
Deletes purged realms' time-series data (events and metrics reports) in bounded
batches. Safe to run repeatedly and concurrently; intended to be scheduled (e.g.
as a periodic job).
      --batch-size=<batchSize>
                  Maximum rows deleted per statement (default: 1000).
      --claim-lease-ms=<claimLeaseMs>
                  Milliseconds a drain claim is honored before another run may
                    resume an interrupted realm (default: 600000).
  -h, --help      Show this help message and exit.
  -r, --realm=<realm>
                  The name of a realm to drain; all queued realms are drained
                    by default.
  -V, --version   Print version information and exit.
```

The command reports a line per realm as it works, naming the rows deleted, the realms it skipped
because another drain holds them, and any realm it left queued for a later run.

It exits with a non-zero status if draining any realm failed, so a scheduled job sees the failure;
the failed realms stay queued and are retried by a later run. A realm skipped because another drain
holds it, or re-queued by a concurrent purge before this run completed it, is not a failure and the
command still reports success.

For example, to drain queued realm purges on the PostgreSQL backend:

```bash
docker run --rm -it \
  --env="polaris.persistence.type=relational-jdbc" \
  --env="quarkus.datasource.username=<your-username>" \
  --env="quarkus.datasource.password=<your-password>" \
  --env="quarkus.datasource.jdbc.url=<jdbc-url-of-postgres>" \
  apache/polaris-admin-tool:latest relational-jdbc purge-drain
```

## NoSQL Specific Operations

The `nosql` admin tool command is used to perform NoSQL metastore specific operations.
```
Usage: polaris-admin-tool.jar nosql [-hV] [COMMAND]
Sub-commands specific to NoSQL persistence.
  -h, --help      Show this help message and exit.
  -V, --version   Print version information and exit.
Commands:
  maintenance-info  Polaris NoSQL persistence maintenance information.
  maintenance-log   Show Polaris persistence maintenance log.
  maintenance-run   Run Polaris persistence maintenance.
```

### Running NoSQL maintenance

NoSQL maintenance is run using the `nosql maintenance-run` command.
Maintenance covers the deletion of stale database entries.

{{< alert note >}}
It is recommended to run the `nosql maintenance-run` command regularly, for example, once per day.
{{< /alert >}}

The output shows a bunch of configuration options, most of which are automatically determined by the tool.

```
Maintenance configuration:
            created-at grace time: PT3H
                delete batch size: 10
                    retained runs: 50
            expected object count: 100000
         expected reference count: 100
              last-run multiplier: 1.100000
                  initialized FPP: 0.000010
                     expected FPP: 0.000050
  reference scan rate limit / sec: (unlimited)
  object    scan rate limit / sec: (unlimited)
```

The remaining output is a detailed report of the maintenance run.

The implementation of NoSQL maintenance is self-tuning and does usually not require additional configuration.

If you encounter that the maintenance run operation puts too much load on the database,
you can adjust scan rates to reduce the load.
The option for the reference and object scan rates are
`polaris.persistence.nosql.maintenance.object-scan-rate-limit-per-second` and
`polaris.persistence.nosql.maintenance.reference-scan-rate-limit-per-second`, both default to 'unlimited.'
These limits also pace database reads during retained-object identification, including reads made
by cleanup operations. Identification shares the limits across all realms, including the system realm,
and counts requested references and object parts, including missing entries. Writes are not throttled.
Large fetch batches remain intact and may cause temporary bursts; subsequent reads are delayed
to maintain the configured average rate.
It is safe to let the maintenance run for a long time, there is no runtime limit.
Alternatively, you can run maintenance at high or the default unlimited scan rate during off-peak hours.

{{< alert note >}}
The `nosql maintenance-run` command may emit a warning that not all purgable database entries have been deleted.
In this case, the tool has already determined the parameters that will be effective in the next maintenance run.
This warning is informative and can usually be ignored.

The number of expected objects and references is calculated from the actual number of objects and references
scanned during the last run, multiplied by the `count-from-last-run-multiplier` value.

Encountering this warning often, especially in multiple consecutive maintenance runs, is a sign that
more data is added to the database than expected. In such a case, update the
`polaris.persistence.nosql.maintenance.count-from-last-run-multiplier` configuration option to a higher value.
It defaults to `1.1`.
{{< /alert >}}

All NoSQL maintenance configuration options are under the `polaris.persistence.nosql.maintenance` namespace.
See the `Configuration Reference` pages for more information.

The `nosql maintenance-run` command refuses to start a new run if the latest recorded maintenance run
has not finished yet.
If the previous run is known to be abandoned, rerun the command using the run ID reported by the
failure message via `--supersede-run=<run-id>`.

Avoid superseding a maintenance run unless you are certain that the previous run is no longer active,
because doing so may cause overlapping maintenance work and unnecessary database load.

### Inspecting NoSQL maintenance run logs

The `nosql maintenance-log` command shows the logs of the recent NoSQL maintenance run.

This command is useful for auditing and debugging purposes.

### Inspecting NoSQL maintenance information

The `nosql maintenance-info` command shows the effective maintenance parameters.
This information is also shown in the output of the `nosql maintenance-run` command.
