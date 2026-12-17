### Fixes

- Everpure FlashBlade credential vending now generates `prn::s3:<array>:<account>:` S3 session
  policy resources from `prn:` role ARNs while preserving the role PRN in STS AssumeRole
  requests.
