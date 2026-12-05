### Highlights

- External authentication now supports opaque (non-JWT) access tokens. Quarkus validates opaque
  tokens through the token introspection endpoint of the identity provider, and the default
  principal mapper now resolves `polaris.oidc.principal-mapper.*` claim paths against the
  introspection response. Roles are derived from the `scope` field of the introspection response.

### Upgrade notes

- Custom `PrincipalMapper` and `PrincipalRolesMapper` implementations are now also invoked for
  identities authenticated with opaque tokens, whose principal is not a `JsonWebToken`. Such
  identities expose the token introspection response as a `TokenIntrospection` in the
  `introspection` identity attribute. Implementations that cast the principal to `JsonWebToken`
  must handle this case.
