### Fixes

- NoSQL: A commit that fails with a connection or server error no longer deletes objects that the
  catalog still needs, if the database had already applied the commit. This could happen with
  DynamoDB and could make catalog contents unreadable.
