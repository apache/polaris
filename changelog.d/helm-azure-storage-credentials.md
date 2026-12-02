### New Features

- Helm chart: added `storage.secret.azureTenantId`, `azureClientId` and `azureClientSecret`, which load
  `polaris.storage.azure.tenant-id`, `client-id` and `client-secret` from the `Secret` named by
  `storage.secret.name`.
