### Changes

- `polaris setup export` no longer writes `user_arn` for S3 catalogs, and `polaris setup apply`
  ignores a `user_arn` key in the config file. The server treats `userArn` as informational and
  does not use it, so existing config files that still contain it keep working.
