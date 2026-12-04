### Fixes

- With the NoSQL metastore, committing to a table or view that is dropped at the same time now fails
  with a 404 (`NoSuchTableException` or `NoSuchViewException`) instead of an internal error (500).
