### Fixes

- `ManifestFileCleanupTaskHandler` now deletes content files in batches using `SupportsBulkOperations` when supported by the `FileIO` (such as `S3FileIO`), rather than dispatching individual deletion tasks per content file. This avoids starving process-wide object store connection pools during `DROP TABLE ... PURGE` ([#6104](https://github.com/apache/polaris/issues/6104)).
