### Fixes

- Committing a staged create (CREATE TABLE AS SELECT) against a federated REST catalog now uses
  the requested schema, partition spec and sort order. Previously the commit left an empty schema
  current on the remote table, so an unpartitioned CTAS stored `struct<>` and a partitioned CTAS
  failed with `Cannot find source column for partition field`.
