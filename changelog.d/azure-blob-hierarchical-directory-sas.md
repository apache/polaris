### Breaking Changes

- A table using BLOB endpoints in its storage locations in a `hierarchical` catalog is allowed
  at most one base location. This is required for issuing directory-scoped SAS tokens. 
  Do not enable the `hierarchical` flag on catalogs affected by this, in which case SAS tokens 
  will continue to be scoped to the container.

### Changes

- For Azure storage configurations with `hierarchical` set to true, credential vending now
  generates a directory-scoped SAS token for locations that use the BLOB endpoint
  (`blob.core.windows.net`), as it already did for the ADLS endpoint. Previously, a container-level
  SAS token was issued for BLOB locations.
