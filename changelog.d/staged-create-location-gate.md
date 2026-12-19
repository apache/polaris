### Fixes

- Staged-create commits now honour `ALLOW_CLIENT_SPECIFIED_TABLE_LOCATION`. Committing a staged
  table with a caller-specified location, `write.data.path`, or `write.metadata.path` was accepted
  while that configuration is false, even though create, update, and multi-table commit already
  reject those requests. A staged commit that echoes the location Polaris generated at staging
  time is still accepted.
