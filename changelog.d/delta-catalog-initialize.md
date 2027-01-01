### Fixes

- Spark client: initialize the Delta catalog with the Polaris catalog name and options so that
  `CREATE TABLE ... USING delta` no longer fails with a NullPointerException on Delta 4.3+.
  `deltaRestApi.enabled` now defaults to `false`; setting it to `true` is not supported with
  Polaris, which does not serve the Delta REST API.
