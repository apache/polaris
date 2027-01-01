### Fixes

- Retrying a multi-table transaction with the same `Idempotency-Key` no longer applies it twice or
  fails with a conflict if the first request was committed. This also covers a retry that overlaps
  the first request, and tables that were dropped or renamed in the meantime.
