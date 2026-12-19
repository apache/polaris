### New Features

- NoSQL persistence can read and write a new index format, version 2, which is designed to reduce
  the cost of reading few entries from large indexes and of updating them. The version used for new
  and rewritten indexes is configured with `polaris.persistence.nosql.preferred-index-write-version` and
  defaults to `1`. The "NoSQL index formats" page of the documentation describes the format
  versions.

### Upgrade notes

- Only set `polaris.persistence.nosql.preferred-index-write-version` to `2` when all Polaris nodes, and
  the version you may roll back to, can read version 2 indexes. Indexes written in version 2 keep
  using version 2, even after setting the option back to `1`.
