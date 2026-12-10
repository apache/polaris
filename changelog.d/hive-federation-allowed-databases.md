### New Features

- Catalog federation: a `HIVE` federated catalog can be restricted to a subset of the databases of
  its Hive Metastore with the `allowed-databases` connection property, so that several catalogs
  can share one metastore. Other databases, and their tables and views, appear absent to every
  caller, and writes to them are rejected.
