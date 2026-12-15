### Breaking changes

- `GET /v1/config` now returns `overrides.prefix` percent-encoded. Clients that encode the prefix
  themselves, and custom `CatalogPrefixParser` implementations that return an encoded prefix, now
  produce a double-encoded prefix for catalog names with reserved characters.

### Upgrade notes

- `GET /v1/config` now returns `overrides.prefix` percent-encoded. Clients must use it in request
  paths as given, without encoding it again. Custom `CatalogPrefixParser` implementations must
  return the unencoded prefix from `catalogNameToPrefix`, since the server now encodes it.
