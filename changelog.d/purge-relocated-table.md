### Fixes

- Purging a table whose location was changed no longer fails and leaves all of its files behind.
  Manifest lists and manifests outside the table's current locations are skipped, along with the
  files that only they list. The table's current metadata file is still deleted, so use the logged
  warnings about skipped files to find what was left behind.
