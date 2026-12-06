### Fixes

- View endpoints on a federated catalog whose remote catalog does not support views now report an
  unsupported operation instead of failing with an internal error. `createView`, `registerView`,
  `loadView`, `replaceView`, `dropView`, `viewExists` and `renameView` dereferenced a view catalog
  that is null for such a catalog, while `listViews` already answered with a bad-request error.
