### Changes
- The Polaris Spark client now authenticates generic-table requests through the Iceberg
  `AuthManager` selected by `rest.auth.type`, instead of always reusing the Iceberg catalog's
  OAuth2 session. When `credential` is configured, the Iceberg catalog and the generic-table client
  each perform their own token exchange, so Polaris sees two token requests per catalog
  initialization.
