### Fixes

- Creating or updating a catalog with a `null` value for a catalog property or a connection
  property now returns 400. Such a value was stored, and later requests to the catalog failed with
  500. A catalog that already stores a `null` catalog property is repaired by updating it with valid
  properties. A `null` connection property cannot be changed by an update, so that catalog has to be
  dropped and created again.
- Creating an Iceberg REST namespace or table with a `null` property value now returns 400 before
  the resource is created.
