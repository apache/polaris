### Fixes

- Fixed `polaris principal-roles list --catalog-role`, which previously failed with a validation
  error because the command implementation was incomplete. The command now requires `--catalog`
  and lists principal roles assigned to the specified catalog role.
