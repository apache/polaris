### New Features

- The Polaris Spark 4.0 client now supports `CREATE TABLE AS SELECT` (CTAS) and
  `DataFrameWriter.saveAsTable()` for Delta tables. Only creating a new table is supported.
  Replacing a table and using `mode("overwrite").saveAsTable()` are not supported.
  An explicit `LOCATION` or `path` is required.
