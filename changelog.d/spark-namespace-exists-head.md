### Fixes

- The Spark client now checks namespace existence with Iceberg's HEAD endpoint (`NAMESPACE_LIST`)
  instead of loading namespace metadata (`NAMESPACE_READ_PROPERTIES`) when the server advertises
  `namespace-exists`. `USE`, `CREATE NAMESPACE IF NOT EXISTS` and `DROP NAMESPACE IF EXISTS` now
  succeed for principals that have `NAMESPACE_LIST` but not `NAMESPACE_READ_PROPERTIES`.
