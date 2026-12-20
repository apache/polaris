### Changes

- The NoSQL MongoDB backend now always writes with write concern `majority` and reads references
  with read concern `majority`, regardless of the connection string and the server defaults. A
  write acknowledged by fewer members could be rolled back after a failover, losing a commit that
  was reported as successful. A `w` value other than `majority` in the connection string is
  overridden, and a warning is logged at startup. A configured `wtimeoutMS` and `journal` setting
  are kept.

### Upgrade notes

- MongoDB deployments with a primary, a secondary and an arbiter cannot acknowledge majority writes
  while the secondary is unavailable. Polaris writes then wait until the secondary is back. Set
  `wtimeoutMS` in the connection string to let them fail after that time instead.
