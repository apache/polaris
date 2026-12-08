### Fixes

- Read-only AWS credentials vended without explicit KMS keys now use the catalog role's partition
  in the wildcard KMS resource ARN (`arn:aws-cn:kms:...` / `arn:aws-us-gov:kms:...`), so SSE-KMS
  decrypt works in China and GovCloud. Commercial `aws` is unchanged.
