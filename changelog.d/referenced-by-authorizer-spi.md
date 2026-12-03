### New Features

- Authorizers can now see the chain of views through which a table or view is loaded. The Iceberg
  REST `referenced-by` query parameter of `loadTable`, `loadView` and `loadCredentials` is parsed
  and exposed as the new `referencedBy()` accessor of `SingleTargetAuthorizationIntent` (an ordered
  list of securables, outermost first, empty when there is no chain) and as the new
  `REFERENCED_BY` event attribute. The existing two-argument `SingleTargetAuthorizationIntent`
  constructor is kept. The built-in, OPA and Ranger authorizers do not read the chain, so their
  decisions are unchanged. The maximum chain length is set by the new `REFERENCED_BY_MAX_DEPTH`
  feature configuration, which defaults to 10.

### Upgrade notes

- A `referenced-by` query parameter that cannot be parsed, is deeper than
  `REFERENCED_BY_MAX_DEPTH`, repeats an entry or contains the target is now rejected with a 400.
  It was previously ignored.
