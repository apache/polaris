### Fixes

- Listing applicable policies with a `target-name` and a missing or empty `namespace` now returns
  HTTP 400 (Bad Request) instead of returning catalog policies.
