### Fixes

- Relational JDBC: the first credential rotation of a principal created with
  `credentialRotationRequired` no longer fails with an internal error, without returning the new
  secret, when the principal is concurrently updated or granted a principal role.
