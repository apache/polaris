### Fixes

- Validated `pageToken` and `pageSize` in `CatalogHandlerUtils.paginate` for federated catalog list endpoints, avoiding integer overflow, negative-index 500s, and `pageSize=0` endless pagination loops.
