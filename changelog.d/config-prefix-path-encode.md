### Fixes

- Iceberg REST `GET /v1/config` now returns `overrides.prefix` percent-encoded as a path
  segment, so Iceberg Java and Polaris Spark clients can use catalog names that contain
  spaces or other reserved characters.
