### Fixes

- Creating an external catalog with `OAUTH` authentication and no `clientId` or `clientSecret`, or
  with `BEARER` authentication and no `bearerToken`, now returns `400 Bad Request`. Blank values
  of these fields are rejected as well; they were accepted before. Previously a request without
  one of these fields failed with `500 Internal Server Error`, and a catalog without a `clientId`
  was still stored: reading it, listing the catalogs of the realm and deleting it then failed with
  `500` until it was deleted, and its client secret stayed in the secrets manager. If such a
  catalog exists, delete it; the delete request reports `500`, but it does remove the catalog.
