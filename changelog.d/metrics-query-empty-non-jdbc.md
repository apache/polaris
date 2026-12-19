### Fixes

- The Table Metrics Reports query API now returns HTTP 200 with an empty result on in-memory and
  NoSQL metastores. The server always ships the JDBC metrics extension, which previously replaced
  the empty-result fallback and failed the request with 500 when no JDBC datasource was active.
