### Breaking changes

- Polaris now decides whether the caller is authorized before it reports that an entity does not
  exist. A request that names a catalog, namespace, table, view, policy, semantic model, principal
  or role that does not exist is answered with `403 Forbidden` instead of `404 Not Found`, unless
  the privileges the caller holds on the existing parents of that entity allow the operation.
  Requests to the catalog API of a catalog that does not exist are answered with `403 Forbidden`.

### Upgrade notes

- Clients that rely on `404 Not Found` to detect a missing entity, for example before creating it,
  need privileges on the parent of that entity that allow the operation they use for the check,
  such as `TABLE_LIST` on the namespace for `HEAD` requests on its tables.
- The inputs of `PolarisAuthorizer` are unchanged, but `authorize` is now also called when the
  target of the request does not exist. Custom implementations that read resolved entities from
  the resolution manifest need to handle targets that could not be resolved;
  `AuthorizationIntentResolver` resolves such a target to its deepest existing parent.
