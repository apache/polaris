### Fixes

- A retried table purge task no longer fails permanently when a snapshot's manifest list was
  already deleted by the cleanup tasks of an earlier attempt. Previously, the table's current
  metadata file was left behind in that case.
