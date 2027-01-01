### Fixes

- The Table Metrics Reports query API now follows `polaris.iceberg-metrics.reporting.type`. The
  default `no-op` (and `log`) types return HTTP 200 with an empty result even though the server
  ships the JDBC metrics extension. Previously the JDBC query bean replaced the empty-result
  fallback and failed with 500 when no JDBC datasource was active. `persisting` still uses JDBC
  query and fails Polaris startup if that datasource is missing.
