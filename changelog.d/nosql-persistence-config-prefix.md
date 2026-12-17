### Deprecations

- The NoSQL persistence properties `polaris.persistence.reference-previous-head-count`,
  `polaris.persistence.max-index-stripes`, `polaris.persistence.max-embedded-index-size`,
  `polaris.persistence.max-index-stripe-size`, `polaris.persistence.retry.*`,
  `polaris.persistence.bucketized-bulk-fetch-size` and `polaris.persistence.max-serialized-value-size`
  are deprecated in favor of the same properties under `polaris.persistence.nosql.*`, for example
  `polaris.persistence.nosql.retry.timeout`. The legacy properties are still honored when the new
  ones are not set.
