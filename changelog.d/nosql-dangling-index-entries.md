### Fixes

- NoSQL metastore: an index entry that references a missing object is now reported as an
  inconsistency instead of being treated as "not found". Requests that hit such an entry fail with
  HTTP 500 and a message starting with "Inconsistent metastore", instead of answering 404, and
  creating a catalog with the same name as a dangling entry no longer silently replaces it.
  Earlier versions could leave such entries behind after an ambiguous commit failure.
