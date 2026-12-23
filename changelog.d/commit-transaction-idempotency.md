### Fixes

- Iceberg REST: a resent `commitTransaction` that carries a live `Idempotency-Key` now replays
  the original success (`204`) instead of applying the transaction again or returning `409`
  after the first request already committed.
