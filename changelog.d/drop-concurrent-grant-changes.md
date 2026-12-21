### Fixes

- Dropping a table, role or principal no longer fails halfway when an entity it has grants with is modified at the same
  time. Previously the request could return a 500 error after the entity was already deleted, leaving the files of a
  purged table without a cleanup task, or the secrets of a principal in the metastore. This affected the persistence
  backends that apply each change as a separate atomic operation, such as relational JDBC.
