### Fixes

- Updating a principal, principal role or catalog role with `"properties": null` no longer removes
  all of its properties, and the properties are kept. `properties` is still required in these
  requests. A map replaces the properties, and an empty map clears them.

### Upgrade notes

- In `polaris-api-management-model`, `getProperties()` of `UpdatePrincipalRequest`,
  `UpdatePrincipalRoleRequest` and `UpdateCatalogRoleRequest` now returns `null` instead of an empty
  map when the request has `"properties": null`. Custom event listeners see the same `null` in the
  requests they get through `EventAttributes.UPDATE_PRINCIPAL_REQUEST`,
  `UPDATE_PRINCIPAL_ROLE_REQUEST` and `UPDATE_CATALOG_ROLE_REQUEST`.
