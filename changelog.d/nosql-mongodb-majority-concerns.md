### Changes

- The NoSQL MongoDB backend now always writes with write concern `majority`, reads references with
  read concern `majority`, and reads references and objects from the primary, regardless of the
  connection string and the server defaults. A write acknowledged by fewer members could be rolled
  back after a failover, losing a commit that was reported as successful. A secondary could return a
  reference before it has the objects the reference points to. A `w` value other than `majority` or
  a read preference other than `primary` is overridden, and a warning is logged at startup. A
  configured write timeout and `journal` setting are kept.

### Upgrade notes

- MongoDB deployments with a primary, a secondary and an arbiter cannot acknowledge majority writes
  while the secondary is unavailable. Polaris writes then wait until the secondary is back. Set
  `quarkus.mongodb.write-concern.w-timeout` to let them fail after that time instead.
- A configured read preference such as `primaryPreferred` no longer sends reads to a secondary.
  While no primary is available, for example during an election, reads wait up to
  `server-selection-timeout` for a new primary.
