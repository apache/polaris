### Fixes

- When the task executor's bounded queue (`polaris.tasks.max-queued-tasks`) is full at the time an
  asynchronous task is retried, the rejected retry is now logged at WARN. Previously the retry was
  dropped without any log entry.
