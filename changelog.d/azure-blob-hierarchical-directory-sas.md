### Changes

- For Azure storage configurations with `hierarchical` set to true, credential vending now
  generates a directory-scoped SAS token for locations that use the BLOB endpoint
  (`blob.core.windows.net`), as it already did for the ADLS endpoint. Previously, a container-level
  SAS token was issued for BLOB locations.
