### New Features

- Everpure FlashBlade credential vending now generates `prn::s3:<array>:<account>:` S3 session
  policy resources from `prn:` role ARNs, skips synthetic AWS `arn:*:kms:...` wildcard policy
  resources when no KMS keys are configured, and preserves the role PRN in STS AssumeRole
  requests.
