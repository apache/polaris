### Fixes

- View endpoints on a federated catalog whose remote catalog does not support views now return
  HTTP 400 instead of HTTP 500. `createView`, `registerView`, `loadView`, `replaceView`,
  `dropView`, `viewExists` and `renameView` dereferenced a view catalog that is null for such a
  catalog, while `listViews` already returned HTTP 400.
