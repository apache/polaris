### New Features

- `AFTER_VEND_CREDENTIALS` events now have a `credential_id` for Azure: the SHA-256 hash of the signature of the SAS
  token. It can be compared with the `AuthenticationHash` in the Azure storage logs, to find the Polaris request that an
  access to the storage belongs to. To leave it out, add `credential_id` to
  `polaris.event-listener.denylisted-attributes`, but only after all servers are upgraded, because older servers stop
  delivering events if they do not know a name in this list.
- Added the `AZURE_PER_PRINCIPAL_CREDENTIAL_CACHING_ENABLED` feature flag (default: false). If enabled, Polaris no longer
  gives the same Azure SAS token to two principals, so the `credential_id` of a new token belongs to one principal. Tokens
  that were already shared stay valid until they expire. Cached tokens are then reused less, and Polaris sends more
  requests to Azure.

### Changes

- SAS tokens that Polaris creates for Azure storage now contain a random correlation ID (`scid`), so that two tokens
  never have the same signature. This makes the tokens about 40 characters longer.
