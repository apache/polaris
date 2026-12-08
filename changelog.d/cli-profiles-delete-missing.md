### Upgrade notes

- The Python CLI's `polaris profiles delete` and `polaris profiles get` now exit with code 2 when
  the named profile does not exist, as `polaris profiles update` already did. Scripts that delete or
  read a profile that may not exist should check `polaris profiles list` first, or tolerate the
  failure.

### Fixes

- The Python CLI's `polaris profiles delete` and `polaris profiles get` now fail when the named
  profile does not exist. For a profile that was already gone, or whose name was misspelled,
  `delete` reported `deleted successfully` and `get` printed `not found`, and both exited 0.
