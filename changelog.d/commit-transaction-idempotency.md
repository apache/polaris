### Fixes

- Iceberg REST: a resent `commitTransaction` that carries a live `Idempotency-Key` now replays
  the original success (`204`) instead of applying the transaction again or returning `409`
  after the first request already committed. A multi-table retry still succeeds if one of the
  tables was dropped or renamed after the original commit, as long as the key remains live on a
  remaining table.
