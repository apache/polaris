### Fixes

- When Polaris cannot impersonate the `gcsServiceAccount` of a catalog, credential vending now returns
  a status based on the GCP error, as it already does for AWS and Azure, instead of HTTP 500. For
  example, missing impersonation permissions now give `403 Forbidden`. Error responses of GCS
  credential vending no longer include Google's error message or the service account.
