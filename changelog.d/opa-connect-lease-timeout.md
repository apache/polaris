### Fixes

- The OPA authorizer's configured HTTP timeout now bounds the whole request. It previously applied
  only to reading the response, so connecting to an unreachable OPA server or leasing a connection
  from an exhausted pool could block for Apache HttpClient's multi-minute defaults instead of the
  configured value.
