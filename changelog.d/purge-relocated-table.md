### Fixes

- Purging a table whose location was changed no longer fails and leaves all of its files behind.
  Manifest lists and manifests outside the table's current locations are skipped with a warning,
  along with the files that only they list.
