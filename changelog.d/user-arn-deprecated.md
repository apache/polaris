### Deprecations

- `userArn` in `AwsStorageConfigInfo` (management API) and `user_arn` in the CLI setup
  configuration are documented as deprecated and informational only. Polaris does not use them to
  assume roles or to vend credentials, so no client or server behavior changes.
