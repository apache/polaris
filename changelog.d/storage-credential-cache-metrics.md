### New Features

- Added Micrometer metrics for the storage credential cache, tagged `cache=storage-credentials`:
  `cache.gets` (hit and miss), `cache.loads`, `cache.evictions` and `cache.size`. They show how often
  credential vending reaches the cloud provider.
