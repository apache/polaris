### Fixes

- Staged-create commits now honour `ALLOW_CLIENT_SPECIFIED_TABLE_LOCATION`. Committing a staged
  table with a caller-specified location, `write.data.path`, or `write.metadata.path` was accepted
  while that configuration is false, even though create, update, and multi-table commit already
  reject those requests. A staged commit that echoes the location Polaris generated at staging
  time is still accepted. Known limit: with `DEFAULT_UNIQUE_TABLE_LOCATION_ENABLED`, any location
  matching the generated `<table>-<32 hex>` form under the expected parent is accepted, which
  includes the location of a dropped table with the same name.
