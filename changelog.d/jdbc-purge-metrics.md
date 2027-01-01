### New Features

- Admin tool: added the `relational-jdbc purge-metrics` command, which deletes scan and commit metrics
  reports older than a given age from the relational JDBC metrics report tables in batches. Run it
  periodically to enforce a retention period.
