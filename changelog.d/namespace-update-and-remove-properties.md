### Fixes

- A namespace properties update with both `updates` and `removals` no longer fails with
  `409 Concurrent modification of namespace` after saving only the updates. The request is now
  applied in a single write, so either all of its changes are saved or none are. This also fixes
  `polaris namespaces update` with both `--set-property` and `--remove-property`.
