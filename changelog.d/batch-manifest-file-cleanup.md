### Fixes

- `DROP TABLE ... PURGE` on tables with large manifests no longer exhausts the object-store connection pool when using a `SupportsBulkOperations` `FileIO` (such as `ResolvingFileIO` with `S3FileIO`). `ManifestFileCleanupTaskHandler` now sequentially deletes content files in bounded chunks of 1,000 via `SupportsBulkOperations` before deleting the manifest; custom `FileIO` implementations without `SupportsBulkOperations` still fan out per chunk on `executorService` ([#6104](https://github.com/apache/polaris/issues/6104)).
