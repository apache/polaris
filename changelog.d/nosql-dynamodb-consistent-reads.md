### Changes

- The NoSQL DynamoDB backend now uses strongly consistent reads, which consume about twice
  the read capacity of eventually consistent reads. Deployments using provisioned capacity
  may need to adjust it.
