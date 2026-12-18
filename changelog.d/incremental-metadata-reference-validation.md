### Changes

- Regular table commits now validate only the manifest lists, statistics files and partition
  statistics files that they add, instead of all of those the table references, so the cost of
  location validation on a commit no longer depends on the table's snapshot history. All of them
  are still validated when a table is created or registered, when its base location changes, and
  on the first commit of a table created before Polaris 1.3.0. Changing only `write.data.path` or
  `write.metadata.path` validates the new paths but not the existing files.
