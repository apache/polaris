### Fixes

- Committing a staged create (CREATE TABLE AS SELECT) against a federated REST catalog now uses
  the requested schema, partition spec, sort order and format version. Previously the commit left
  an empty schema current on the remote table, so an unpartitioned CTAS stored `struct<>` and a
  partitioned CTAS failed with `Cannot find source column for partition field`. Requested
  `format-version` 1 or 3 was also replaced by Iceberg's default v2.
