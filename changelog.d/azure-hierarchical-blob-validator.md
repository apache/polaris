### Upgrade notes

- Creating or updating an Azure catalog that sets `hierarchical` to `true` is now rejected when any
  allowed location uses the Blob endpoint (`blob.core.windows.net`). On that endpoint a SAS token
  always covers the whole container, so `hierarchical` has no effect there. An existing catalog with
  this configuration keeps working for reads and table access, but every update to the catalog
  fails, including an update that only changes properties, until you switch the locations to
  `abfss://` on the ADLS endpoint (`dfs.core.windows.net`) or set `hierarchical` to `false`. If no
  allowed locations are set, `default-base-location` is checked instead. To keep accepting such
  configurations, set `polaris.features."ENFORCE_AZURE_HIERARCHICAL_DFS_ENDPOINT"` to `false`.

### Changes

- Added the `ENFORCE_AZURE_HIERARCHICAL_DFS_ENDPOINT` feature flag, on by default, which rejects
  Azure catalogs that combine `hierarchical=true` with Blob endpoint locations.
