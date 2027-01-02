### New Features

- Added the `AFTER_VEND_CREDENTIALS` event. Polaris sends it for every response that contains storage credentials,
  whether the client loaded, created, staged or registered a table, or used the credentials endpoint. The event names
  the table, the granted storage actions and the expiration. For AWS STS credentials it also has the access key ID,
  which can be compared with CloudTrail. It never contains a secret.

### Upgrade notes

- Event listeners that receive all events, or the `CREDENTIAL` category, now also get `AFTER_VEND_CREDENTIALS`: one more
  event for each response that contains storage credentials. Name the type in
  `polaris.event-listener.<name>.enabled-event-types` only on servers that are already upgraded. Older servers do not
  start with it.
- `AFTER_VEND_CREDENTIALS` events contain the access key ID of vended AWS STS credentials. To leave it out, add
  `credential_id` to `polaris.event-listener.denylisted-attributes`, but only on servers that are already upgraded.
  Older servers do not know this name, and with it in their configuration, they do not deliver any events to the
  built-in listeners.
- Before you roll back to an older version, remove `AFTER_VEND_CREDENTIALS` and `credential_id` from the configuration.
