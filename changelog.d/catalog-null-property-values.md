### Fixes

- Creating or updating a catalog with a `null` value for a catalog property or a connection
  property now returns 400. Such a value was stored, and later requests to the catalog failed with
  500.
