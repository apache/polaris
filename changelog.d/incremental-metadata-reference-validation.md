### Changes

- Regular table commits now validate only the manifest lists, statistics files and partition
  statistics files that they add, instead of all of those the table references, so the cost of
  location validation on a commit no longer depends on the table's snapshot history. All of them
  are still validated when a table is created or registered, when its base location changes, and
  on the first commit to a table that Polaris 1.3.0 or later has not committed to before. Changing
  only `write.data.path` or `write.metadata.path` validates the new paths but not the existing
  files. If a catalog's allowed locations are narrowed, the files a table already references are
  not checked against them again until the table is registered again or its base location changes.

### Upgrade notes

- Polaris versions before 1.7.0 did not validate the locations of manifest lists, statistics files
  and partition statistics files on table commits. On a table that Polaris 1.3.0 or later has
  already committed to, references added by those versions are no longer validated on regular
  commits, only when the table is registered again or its base location changes.
