### Fixes

- AWS credentials vended with the principal name in the role session name or in the session tags are
  again cached for each principal. Since 1.6.0, principals whose names only differ in characters
  that were replaced or cut off could receive the same cached credentials.
