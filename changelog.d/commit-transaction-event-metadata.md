### Fixes

- `AfterUpdateTable` events emitted for a `commitTransaction` request now carry the metadata of the
  table named in each change. Previously the metadata was matched to changes by position, so a
  transaction that updated the same table more than once attached another table's metadata (or
  `null`) to the later events. When the same table is updated more than once in one request, every
  event for that table carries the final merged metadata (the state that actually committed), not a
  snapshot after each individual change.
