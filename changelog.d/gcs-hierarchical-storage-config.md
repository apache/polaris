### New Features

- GCS storage configurations have a new optional `hierarchical` field that turns support for
  buckets with Hierarchical Namespace (HNS) on or off per catalog. With `true`, vended write
  credentials also cover the folders inside each write location, and Polaris creates the missing
  parent folders of write locations before vending. The CLI sets it with
  `polaris catalogs create --storage-type gcs --hierarchical`, and `polaris setup` exports and
  applies it.

### Deprecations

- The feature flag `GCS_HNS_PARENT_FOLDER_CREATION_ENABLED` is deprecated in favor of the
  `hierarchical` field of the catalog's GCS storage configuration. It is only used for catalogs
  where `hierarchical` is unset, including catalogs created before this release. A REST update
  that replaces the storage configuration without `hierarchical` falls back to
  `GCS_HNS_PARENT_FOLDER_CREATION_ENABLED` (default false).
