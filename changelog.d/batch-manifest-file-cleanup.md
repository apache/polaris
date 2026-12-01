### Fixes

- `DROP TABLE ... PURGE` on tables with large manifests no longer exhausts the object-store connection pool. `ManifestFileCleanupTaskHandler` now deletes content files in batches using `SupportsBulkOperations` when supported by the `FileIO` (such as `S3FileIO`), rather than dispatching individual deletion tasks per content file ([#6104](https://github.com/apache/polaris/issues/6104)).
