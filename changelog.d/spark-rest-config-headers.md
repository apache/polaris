### Fixes

- The Spark plugin's generic-table REST client now sends `header.*` catalog properties on every
  request, matching Iceberg's REST catalog. Iceberg tables already sent those headers; Delta, Hudi,
  and Paimon registration calls did not, so `header.Polaris-Realm` could route generic-table
  traffic to the default realm.
