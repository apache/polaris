### New Features

- Added the `ALLOW_CREDENTIAL_VENDING` feature flag (default: true) and the catalog property
  `polaris.config.allow-credential-vending`. When set to false, Polaris does not vend storage
  credentials to clients, for internal and external catalogs and all storage types, and requests
  that require vended credentials fail with 400. Polaris's own storage access does not change. Set
  the catalog property only after all nodes are upgraded, and remove it before a rollback: older
  nodes ignore it and reject catalog updates that contain it.
