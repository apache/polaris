### Changes

- Enabled event listeners are created at process startup. Invalid listener configuration, such as
  a webhook HTTP URL when `require-https` is true, now fails Polaris startup instead of dropping
  every event.
