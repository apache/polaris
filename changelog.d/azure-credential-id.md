### New Features

- `AFTER_VEND_CREDENTIALS` events now have a `credential_id` for Azure: the SHA-256 hash of the signature of the SAS
  token. It can be compared with the `AuthenticationHash` in the Azure storage logs, to find the Polaris request that an
  access to the storage belongs to. To leave it out, add `credential_id` to
  `polaris.event-listener.denylisted-attributes`, but only after all servers are upgraded, because older servers stop
  delivering events if they do not know a name in this list.

### Changes

- SAS tokens that Polaris creates for Azure storage now contain a random correlation ID (`scid`), so that two tokens
  never have the same signature. This makes the tokens about 40 characters longer.
