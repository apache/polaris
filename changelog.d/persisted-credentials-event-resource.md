### Fixes

- Rows of `BEFORE_LOAD_CREDENTIALS` and `AFTER_LOAD_CREDENTIALS` events in the JDBC `events` table now name the
  table: `resource_type` is `TABLE` and `resource_identifier` is the table identifier. They were stored with the
  type `REALM` and the name of the event type as the identifier. Existing rows do not change.
