### New Features

- Added optional `polaris.storage.azure.account-name` and `account-key` to sign Azure SAS tokens
  with a storage account key instead of a user delegation key. The two options must be set
  together. The account key is used only for locations in the configured storage account; SAS
  tokens for other storage accounts are still signed with a user delegation key obtained with the
  Azure service principal credentials. With `RESOLVE_CREDENTIALS_BY_STORAGE_NAME` enabled, a
  storage configuration's `storageName` selects `polaris.storage.azure.<storage>.account-name` and
  `account-key` instead, without falling back to the unnamed ones.
