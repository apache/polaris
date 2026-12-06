### New Features

- GCS vended credentials now work on buckets with Hierarchical Namespace (HNS): the write rule also
  covers the `folders/<path>/` prefix of each write location. The new realm-level feature flag
  `GCS_HNS_PARENT_FOLDER_CREATION_ENABLED` (off by default) makes Polaris create the missing parent
  folders of write locations before vending. See the GCS configuration page for permissions.
