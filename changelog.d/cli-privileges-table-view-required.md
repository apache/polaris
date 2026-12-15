### Fixes

- Fixed argument validation for `polaris privileges table grant|revoke` and `polaris privileges view grant|revoke`.
  The commands now report a validation error when `--table` or `--view` is missing, instead of failing with an
  unexpected error and exit code 1.