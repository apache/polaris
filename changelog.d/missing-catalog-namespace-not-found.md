### Fixes

- Requests naming a catalog or a namespace that does not exist now report `404 Not Found` instead
  of failing with an internal error. Listing the applicable policies of a missing catalog, and
  registering a table with `overwrite` into a missing namespace, returned HTTP 500.
