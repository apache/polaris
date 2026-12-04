### Fixes

- S3 credentials vended for a bucket-root location now permit listing the bucket. The generated
  `s3:prefix` condition was `/*`, which no object key matches, so every `ListBucket` was denied
  while reads and writes on the same grant succeeded.
