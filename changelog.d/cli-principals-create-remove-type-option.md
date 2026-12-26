### Fixes

- Removed the unused `--type` option from `polaris principals create`. The Principal model does
  not support a type field, and the server ignores any type value provided by the client,
  creating all principals as `SERVICE`.
- Removed the unused `type` field from `polaris setup export` and `polaris setup apply` principal
  creation. Exported configurations will no longer include this field.
- Removed the unused `PrincipalType` enum from CLI constants.

### Upgrade notes

- `polaris setup apply` continues to accept existing configuration files containing
  `type: service` for principals. The field is ignored, so you can remove it when updating your
  configuration files.
