### Breaking changes

- NoSQL persistence now writes new and changed indexes in index format version 2 by default. The
  `polaris.persistence.preferred-index-write-version` option now defaults to `2`.

### Upgrade notes

- Polaris versions older than 1.10 cannot read index format version 2. When upgrading from such a
  version, or when you may need to roll back to such a version, set
  `polaris.persistence.preferred-index-write-version` to `1` when upgrading. Versions older than
  1.10 do not start with this option in their configuration file, so remove it when rolling back.
  Indexes written in version 2 keep using version 2, even after setting the option to `1`.
