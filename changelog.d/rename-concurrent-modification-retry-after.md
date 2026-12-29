### Changes

- A table or view rename rejected because its source was concurrently modified now returns `Retry-After: 0` instead of `Retry-After: 3`. Iceberg Java clients then use their own exponential backoff rather than all retrying after the same fixed 3-second delay.
