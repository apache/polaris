### Breaking changes

- The injectable `ObjectMapper` no longer uses the settings needed for Iceberg REST messages. This
  affects custom extensions that use it, and custom REST endpoints:
  - Property names of custom types are no longer converted to kebab-case, and private fields are no
    longer included. JSON that was written with the previous names can still be read without an
    error, but the renamed properties are not set.
  - Iceberg types other than `Namespace` and `TableIdentifier` are no longer supported, for example
    in event listeners that write `TableMetadata` as JSON.
- Custom `ObjectMapperCustomizer`s and `quarkus.jackson.*` settings no longer affect Iceberg REST
  messages. A customizer that overrides a (de)serializer registered by Polaris needs a priority
  below -1.

### Upgrade notes

- Custom extensions that depend on the previous settings of the injectable `ObjectMapper` can create
  their own one with `IcebergJsonProvider.createObjectMapper`.
