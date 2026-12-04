### Fixes

- Asynchronous cleanup tasks now run all of their retry attempts. Only the first attempt was
  executed, so a transient failure left table, view, manifest and metadata files undeleted after a
  drop with purge, without reporting an error.
