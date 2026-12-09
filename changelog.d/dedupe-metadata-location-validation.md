### Changes

- Creating, registering and committing to tables now validates each directory that holds manifest
  lists, statistics files and partition statistics files once, instead of validating every such
  file, so the cost of location validation no longer grows with a table's snapshot history. When
  one of these references is rejected, the `Invalid locations` error now names its directory rather
  than the file.
