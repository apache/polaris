### Fixes

- The Spark plugin catalog now implements Spark's `FunctionCatalog`, so Iceberg HASH write
  clustering can resolve `bucket`, `days`, and `truncate` partition transforms. Time travel
  (`VERSION AS OF` / `TIMESTAMP AS OF`) and CTAS/RTAS schema nullability
  (`use-nullable-query-schema`) are forwarded to Iceberg's Spark catalog. `REFRESH TABLE` on a
  Paimon table invalidates Paimon's catalog cache, and `DROP TABLE` can remove a leftover Polaris
  registration when the physical Paimon table is already gone.
