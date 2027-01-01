### Fixes

- Bootstrapping another realm in a PostgreSQL database that is already in use no longer blocks the
  writes of the other realms, and no longer makes concurrent grants fail with a deadlock. The schema
  script now runs only if the database has no recorded schema version yet. A database with a
  different schema version is rejected without changing it.
