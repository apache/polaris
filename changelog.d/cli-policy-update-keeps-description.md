### Fixes

- The Python CLI's `policies update` now keeps the policy's description when
  `--policy-description` is not given. Before, it sent no description, which cleared the existing
  one.
