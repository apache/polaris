### Fixes

- NoSQL commits are now retried, instead of failing right away, after a MongoDB read fails because of
  a timeout or a lost connection, and after a DynamoDB batch read or write times out or is throttled.
