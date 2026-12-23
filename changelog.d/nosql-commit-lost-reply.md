### Fixes

- NoSQL persistence no longer reports a change as failed, or applies it twice, when the database
  applied the change but its reply was lost. In that case, a table commit deleted the metadata file
  that the table referenced, which made the table unreadable, and a purge did not delete the files of
  the dropped table.
- NoSQL persistence now deletes more of the objects that unsuccessful commit attempts leave behind,
  instead of keeping them until the next maintenance run.
