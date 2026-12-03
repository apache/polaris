### Fixes

- The Python CLI's `polaris profiles delete` now fails when the named profile does not exist.
  Deleting a profile that was already gone, or whose name was misspelled, reported
  `deleted successfully` and exited 0.
