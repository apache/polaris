### Fixes

- Running `bootstrap` again now completes a realm whose bootstrap was interrupted part way through.
  Such a realm was left with a root principal but without the service admin role or the grants that
  make it an administrator, and was reported as already bootstrapped, so the root principal could
  authenticate while every management call it made was denied.

  A re-run re-asserts the service admin role and those grants, so an administrator assignment that
  was deliberately revoked afterwards is restored, and every grant it had to restore is logged at
  `WARN`. With the NoSQL metastore, a realm whose status is
  already active is reported as already bootstrapped without being examined, so a re-run does not
  repair it.
