### Fixes

- The OPA authorizer's configured HTTP timeout now also applies to establishing the connection and
  to leasing a pooled connection, not only to reading the response. Each phase is bounded by the
  timeout independently. Previously connecting to an unreachable OPA server or leasing a connection
  from an exhausted pool could block for Apache HttpClient's multi-minute defaults instead of the
  configured value.
