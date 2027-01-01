### Fixes

- With NoSQL persistence, requests of principals whose principal roles were granted a dropped
  catalog's roles, such as the service admin, no longer fail with an internal error after the
  maintenance run that purges the dropped catalog. Maintenance now also removes these grants in its
  first run after the drop.
