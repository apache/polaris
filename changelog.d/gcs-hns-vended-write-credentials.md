### New Features

- GCS vended credentials can now work on buckets with Hierarchical Namespace (HNS). The new
  realm-level feature flag `GCS_HNS_PARENT_FOLDER_CREATION_ENABLED` (off by default) enables HNS
  support: the write rule also covers the `folders/<path>/` prefix of each write location, and
  Polaris creates the missing parent folders of write locations before vending, within a 10 second
  total limit. With the flag off, vended credentials are unchanged and writes that create folders
  on HNS buckets fail. See the GCS configuration page for permissions.
