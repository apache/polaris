### Fixes

- Semantic-model `dataset.source` accepts Ossie's `kind: table` identifier list, so a table name
  that contains `.` can be written without splitting on that character. String shorthand still uses
  last-segment parse. Unsupported source kinds return `400 Bad Request`.
