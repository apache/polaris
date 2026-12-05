### Fixes

- Federated catalog list endpoints now return 400 for invalid `pageToken` or `pageSize` instead of a 500 or an endless page loop.
