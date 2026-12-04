### Upgrade notes

- A principal rotating its own credentials must now authenticate with a token that Polaris issued
  for its current credentials. Other credentials are rejected with 403 Forbidden: tokens issued
  before the principal's credentials were reset, tokens issued by Polaris versions before 1.8.0,
  and credentials not issued by Polaris, such as tokens from an external identity provider with
  `polaris.authentication.credential-mode=internal` (the default), or from a custom token broker.
  To rotate, obtain a token with the principal's current client credentials, or ask an
  administrator to reset them.
