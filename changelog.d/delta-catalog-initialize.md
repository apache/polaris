### Fixes

- Spark client: initialize the Delta catalog with the Polaris catalog name and options so that
  `CREATE TABLE ... USING delta` no longer fails with a NullPointerException on Delta 4.3+.
