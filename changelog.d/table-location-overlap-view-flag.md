### Fixes

- Location overlap checks for new tables are no longer skipped when `VALIDATE_VIEW_LOCATION_OVERLAP`
  is false. That flag now only controls the checks for views, as documented. Creating, staging or
  registering a table at a location that overlaps another table or namespace is rejected unless
  `ALLOW_TABLE_LOCATION_OVERLAP` is enabled.
