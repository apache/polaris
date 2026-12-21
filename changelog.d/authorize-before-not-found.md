### Breaking changes

- Polaris now decides whether the caller is authorized before it reports that an entity does not
  exist. A request that names a catalog, namespace, table, view, policy, semantic model, principal
  or role that does not exist is answered with `403 Forbidden` instead of `404 Not Found`, unless
  the privileges the caller holds on the existing parents of that entity allow the operation.
  Requests to the catalog API of a catalog that does not exist are answered with `403 Forbidden`.
  A table and a view cannot share a name: a request for one whose name belongs to the other is
  answered with `404 Not Found` if the caller may check that the other exists. A request for an
  entity in namespace `ns.tbl`, such as a metadata table or a branch of table `ns.tbl`, is answered
  with `404 Not Found` if table `ns.tbl` exists and the caller may check that it does.
- The Ranger authorizer now evaluates the resource named in the request also for an entity that
  does not exist, rather than the closest existing parent of that entity.

### Upgrade notes

- Clients that rely on `404 Not Found` to detect a missing entity, for example before creating it,
  need privileges on the parent of that entity that allow the operation they use for the check,
  such as `TABLE_LIST` on the namespace for `HEAD` requests on its tables. Clients such as Spark
  look up a name as a view before looking it up as a table: a caller without view privileges now
  gets `403 Forbidden` for a name that is neither, instead of a not-found error.
- The inputs of `PolarisAuthorizer` are unchanged, but `authorize` is now also called when the
  target of the request does not exist. Custom implementations that read resolved entities from
  the resolution manifest need to handle targets that could not be resolved;
  `AuthorizationIntentResolver` resolves such a target to its deepest existing parent.
