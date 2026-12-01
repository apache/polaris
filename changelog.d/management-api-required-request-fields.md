### Changes

- The Management API request wrappers `CreatePrincipalRequest`, `CreatePrincipalRoleRequest`,
  `CreateCatalogRoleRequest`, `GrantPrincipalRoleRequest`, `GrantCatalogRoleRequest`,
  `AddGrantRequest` and `RevokeGrantRequest` now declare their wrapped field (`principal`,
  `principalRole`, `catalogRole` or `grant`) as `required` in the OpenAPI specification. Clients
  generated from the specification, including the Polaris Python SDK, now type that field as
  required instead of optional. Requests that already send the field are unaffected.

### Fixes

- A Management API request to one of the endpoints above whose wrapped field is an explicit `null`
  now returns `400 Bad Request` instead of `500 Internal Server Error`.
