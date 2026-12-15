### Fixes

- An unknown storage host during File IO now returns HTTP 404 instead of 500, matching the
  response for a missing bucket or container.
