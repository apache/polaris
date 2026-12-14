### Fixes

- Creating a table in a federated catalog now checks the table location against the catalog's
  allowed locations before the table is created in the remote catalog. Before, the check ran only
  after the create, so a request rejected with 403 still left the table behind in the remote
  catalog, for example in the Hive Metastore. Like the existing check, this only applies when
  `ALLOW_FEDERATED_CATALOGS_CREDENTIAL_VENDING` is enabled, which is the default. For an Iceberg
  REST remote, a create request without a location is still only checked after the create, since
  its default location could only be read with a stage-create request.
