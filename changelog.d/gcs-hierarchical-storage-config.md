### New Features

- GCS storage configurations have a new optional `hierarchical` field that turns support for
  buckets with Hierarchical Namespace (HNS) on or off per catalog. With `true`, vended write
  credentials also cover the folders inside each write location, and Polaris creates the missing
  parent folders of write locations before vending.

### Deprecations

- The feature flag `GCS_HNS_PARENT_FOLDER_CREATION_ENABLED` is deprecated in favor of the
  `hierarchical` field of the catalog's GCS storage configuration. It is only used for catalogs
  where `hierarchical` is unset, including catalogs created before this release. The flag will be
  removed in a future release; before then, set `hierarchical: true` on every GCS catalog that
  needs HNS support. A REST update that replaces the storage configuration without `hierarchical`
  stores it as unset, so the catalog uses the flag (default false).
