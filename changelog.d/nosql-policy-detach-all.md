### Fixes

- NoSQL: Dropping a policy with `detach-all` now removes its mappings, so another policy of the same
  type can be attached to the same targets right away. Previously, attaching it failed with a 409
  until maintenance removed the mappings of the dropped policy.
