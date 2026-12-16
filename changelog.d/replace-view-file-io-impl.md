### Fixes

- The view update endpoint now honours `ALLOW_SPECIFYING_FILE_IO_IMPL`. `replaceView` accepted an
  `io-impl` property that `createView`, `createTable`, `updateTable` and `commitTransaction` all
  reject while the configuration is disabled, so the property could still be set on a view by
  creating it without one and adding it on a later replace.
