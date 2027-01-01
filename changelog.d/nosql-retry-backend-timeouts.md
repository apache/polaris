### Fixes

- NoSQL commits are now retried, instead of failing right away, after a MongoDB read fails because of
  a timeout or a lost connection, and after a DynamoDB batch read or write is throttled or exceeds a
  configured API call timeout. If the retries run out, the `RetryTimeoutException` now has the last
  database failure (`UnknownOperationResultException`) as its cause. Outside of commits, these
  failures still result in HTTP status 500, but the error type is now
  `UnknownOperationResultException` instead of the exception of the database client.
