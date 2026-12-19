### Fixes

- A storage host that cannot be resolved during File IO now returns HTTP 404 instead of 500,
  matching the response for a missing bucket or container. This covers every host-resolution
  failure surfaced by File IO, not only a nonexistent bucket host.
