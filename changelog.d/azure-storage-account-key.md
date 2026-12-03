### New Features

- Added optional `polaris.storage.azure.account-name` and `account-key` to sign Azure SAS tokens
  with a storage account key instead of a user delegation key. Additionally, if
  `RESOLVE_CREDENTIALS_BY_STORAGE_NAME` is enabled, a storage configuration's `storageName` selects
  `polaris.storage.azure.<storage>.account-name` and `account-key` instead, without falling back to
  the unnamed ones. The account name and key must be set (or unset) together. The account key
  properties under `polaris.storage.azure.*` are mutually exclusive with their sibling `tenant-id`,
  `client-id` and `client-secret` properties. If an account key is configured, all vended credentials
  in that catalog will be signed by that key and can be revoked only by revoking the key.
  Consequently, if an account key is configured, all locations inside the catalog are assumed to be
  under that storage account.
