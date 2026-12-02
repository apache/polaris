### Changes

- `BasePolarisSparkCatalog` and `PolarisSparkCatalog` now implement `java.io.Closeable`, closing the underlying `PolarisRESTCatalog` (and the Iceberg `SparkCatalog` if it is `Closeable`) when `close()` is called ([#6281](https://github.com/apache/polaris/issues/6281)).
