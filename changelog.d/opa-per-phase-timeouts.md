### New Features

- The OPA authorizer now accepts optional per-phase HTTP timeouts
  (`polaris.authorization.opa.http.connect-timeout`, `connection-request-timeout`, and
  `response-timeout`). Each falls back to the existing `timeout` when unset, so the default behavior
  is unchanged.
