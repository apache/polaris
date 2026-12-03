### Breaking changes

- Removed `ALLOW_EXTERNAL_TABLE_LOCATION`, deprecated in 1.7.0. Use
  `ALLOW_EXTERNAL_METADATA_FILE_LOCATION` instead.

### Upgrade notes

- Before upgrading, replace the server feature flag `ALLOW_EXTERNAL_TABLE_LOCATION` with
  `ALLOW_EXTERNAL_METADATA_FILE_LOCATION`. For existing catalogs, replace
  `polaris.config.allow.external.table.location` or legacy `allow.external.table.location`
  with `polaris.config.allow.external.metadata.file.location`, preserving its value.
  The removed properties no longer enable external metadata file locations.
