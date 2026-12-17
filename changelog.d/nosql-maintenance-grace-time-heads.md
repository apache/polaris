### Fixes

- NoSQL maintenance no longer purges objects that a recent snapshot of a reference can still use.
  Every commit that was the head of its reference during the maintenance grace time
  (`polaris.persistence.nosql.maintenance.created-at-grace-time`, 3 hours by default) is now
  retained with the objects it references, even if the retention rules only keep newer commits.
  This can slightly increase the number of objects that maintenance retains.
