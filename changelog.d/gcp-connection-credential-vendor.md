### Upgrade notes

- The production readiness check for connection credential vendors now also applies when
  `SUPPORTED_EXTERNAL_CATALOG_AUTHENTICATION_TYPES` is not configured and its default is in effect.
  A custom build that enables catalog federation but leaves out a vendor for one of the default
  authentication types (`OAUTH`, `BEARER`, `GCP`, `SIGV4`) now reports a severe error at startup;
  restrict `SUPPORTED_EXTERNAL_CATALOG_AUTHENTICATION_TYPES` to the types it supports.

### Fixes

- A server with catalog federation enabled and `GCP` listed in
  `SUPPORTED_EXTERNAL_CATALOG_AUTHENTICATION_TYPES` no longer fails to start with the severe
  production readiness error "no ConnectionCredentialVendor found for authentication type 'GCP'".
  Polaris now ships a connection credential vendor for `GCP` authentication.
