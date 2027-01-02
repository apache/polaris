### Fixes

- With the relational JDBC metastore, dropping an attached policy no longer makes concurrent requests
  for the applicable policies of its target fail. A mapping left behind by a concurrent attachment or
  an interrupted drop no longer breaks these requests or blocks other policies of the same type.
