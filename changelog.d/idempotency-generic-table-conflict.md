### Fixes

- Creating an Iceberg table with an `Idempotency-Key` now returns `409 Conflict` instead of
  `500 Internal Server Error` when a generic table with the same name already exists.
