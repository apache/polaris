### Fixes

- Requests naming a catalog or a namespace that does not exist no longer fail with an internal
  error. Listing the applicable policies of a missing catalog, and registering a table with
  `overwrite` into a missing namespace, returned HTTP 500.
