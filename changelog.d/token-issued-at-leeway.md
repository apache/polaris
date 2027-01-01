### New Features

- The clock skew tolerated on the `iat` claim of internal tokens is now configurable with
  `polaris.authentication.token-broker.issued-at-leeway`, or `authentication.tokenBroker.issuedAtLeeway`
  in the Helm chart. The default remains 5 seconds.
