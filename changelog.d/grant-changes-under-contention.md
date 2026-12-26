### Fixes

- Granting and revoking privileges and creating catalogs no longer fail as easily when many requests change the grants of
  the same role at the same time. Requests now wait for a short random time before they retry. Previously a catalog
  creation could return a 500 error and leave a catalog without all of its initial grants. This affected the persistence
  backends that apply each change as a separate atomic operation, such as relational JDBC.
