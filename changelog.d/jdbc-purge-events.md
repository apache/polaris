### New Features

- Admin tool: added the `relational-jdbc purge-events` command, which deletes events older than a given
  age from the relational JDBC `events` table in batches. Run it periodically to enforce a retention
  period. The command needs an index on `events (realm_id, timestamp_ms)`, which Polaris does not create.
  If the index is missing, the command prints the statement that creates it and stops, unless `--force`
  is given. Deployments that do not purge events do not need the index, and the schema version does not
  change.
