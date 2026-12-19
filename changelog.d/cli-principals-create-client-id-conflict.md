### Fixes

- Fixed `polaris principals create` incorrectly using the global `--client-id`
  authentication option as the new principal's client ID. The value was sent
  in the create request but ignored by the server. Supplying a different value
  could also cause authentication to fail before the request was sent. The
  global `--client-id` option is now used only for authentication, and the
  server generates the new principal's client ID.
