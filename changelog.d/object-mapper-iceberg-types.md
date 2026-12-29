### Breaking changes

- The injectable `ObjectMapper` no longer supports Iceberg types other than `Namespace` and
  `TableIdentifier`. Custom extensions that use it for other Iceberg types, for example event
  listeners that write `TableMetadata` as JSON, need their own `ObjectMapper`, configured like the
  one in `IcebergJsonProvider`.
