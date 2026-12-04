### Breaking changes

- A table using Azure BLOB endpoints in its storage locations in a `hierarchical` catalog is allowed
  at most one base location. This is required for issuing directory-scoped SAS tokens.

### Upgrade notes

- Review catalogs that have tables with multiple Azure BLOB base locations (for data and/or
  metadata files) and make sure the `hierarchical` flag is `false` or unset in their storage
  configuration.

### Changes

- For Azure storage configurations with `hierarchical` set to true, credential vending now
  generates a directory-scoped SAS token for locations that use the BLOB endpoint
  (`blob.core.windows.net`), as it already did for the ADLS endpoint. Previously, a container-level
  SAS token was issued for BLOB locations.
