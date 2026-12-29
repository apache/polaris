### Fixes

- NoSQL persistence: dropping a table, view or namespace that is updated concurrently no longer
  fails with HTTP 503. The drop applies to the updated version, and a purge deletes the files that
  this version references. Dropping a table that is renamed concurrently returns 404.
