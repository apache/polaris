### Fixes

- AWS STS session tag values now replace characters STS does not allow with `_` and truncate on a
  code-point boundary. Multiple activated principal roles are joined with `:` for the
  `polaris:roles` tag. Credential vending with `SESSION_TAGS_IN_SUBSCOPED_CREDENTIAL` including
  `roles` no longer fails `AssumeRole` for principals with more than one role.
