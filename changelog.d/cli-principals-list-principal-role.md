### Fixes

- The Python CLI's `principals list` now accepts `--principal-role` to list only the principals
  assigned to that principal role. The filter was already implemented, but the option was never
  registered, so the CLI rejected it as an unrecognized argument.
