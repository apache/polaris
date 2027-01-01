### Fixes

- Credentials vended while creating, stage-creating or registering a table or view now carry the
  table's full namespace and its name in the STS session tags and role session name
  (`SESSION_TAGS_IN_SUBSCOPED_CREDENTIAL`, `SESSION_NAME_FIELDS_IN_SUBSCOPED_CREDENTIAL`).
  Previously the deepest namespace level was dropped, a single-level namespace was left out
  entirely, and the table was reported as `unknown`.
