### Fixes

- GCS credential vending now returns a status based on the GCP error, as it already does for AWS and
  Azure, instead of HTTP 500. For example, a server identity that cannot impersonate the catalog's
  `gcsServiceAccount` now gets `403 Forbidden`. A failure to refresh the server's own Google
  credentials is still a 500.
