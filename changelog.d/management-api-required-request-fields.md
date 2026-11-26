### Fixes
- The Management API request wrappers `CreatePrincipalRequest`, `CreatePrincipalRoleRequest`,
  `CreateCatalogRoleRequest`, `GrantPrincipalRoleRequest`, `GrantCatalogRoleRequest`,
  `AddGrantRequest` and `RevokeGrantRequest` now declare their wrapped field (`principal`,
  `principalRole`, `catalogRole` or `grant`) as `required` in the OpenAPI specification. An explicit
  `null` value for that field now returns `400 Bad Request` instead of `500 Internal Server Error`.
  Generated clients will treat the field as required.
