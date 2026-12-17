### Fixes

- The Python CLI's `policies update` now keeps the policy's description when
  `--policy-description` is not given. Before, it sent no description, which cleared the existing
  one.

### Upgrade notes

- Scripts that ran `policies update` without `--policy-description` to clear a policy's description
  now need to pass `--policy-description ""`.
