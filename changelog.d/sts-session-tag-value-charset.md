### Fixes

- AWS STS session tag values now replace characters STS does not allow (including the comma that
  joined multiple activated roles) with `_`. Credential vending with
  `SESSION_TAGS_IN_SUBSCOPED_CREDENTIAL` including `roles` no longer fails `AssumeRole` for
  principals with more than one role.
