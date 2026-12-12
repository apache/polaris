### New Features

- Added optional `polaris.storage.azure.account-name` and `account-key` to sign Azure SAS tokens
  with a storage account key instead of a user delegation key. With
  `RESOLVE_CREDENTIALS_BY_STORAGE_NAME` enabled, a storage configuration's `storageName` selects
  `polaris.storage.azure.<storage>.account-name` and `account-key` instead, without falling back to
  the unnamed ones. The account name and key must be set (or unset) together. If an account key is
  configured, all locations inside the catalog must be under that storage account.
