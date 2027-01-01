### Breaking changes

- Requests with content after the JSON value in the body are now rejected with a 400 response. The
  extra content was ignored before.
- The server no longer starts if the value of a `polaris.features` setting has content after the
  JSON value. Such values were truncated before, for example `10 MB` was read as `10`.
- Responses of an Open Policy Agent (OPA) server with content after the JSON value now fail the
  authorization request. The extra content was ignored before.
- The injectable `ObjectMapper` now rejects content after the JSON value, which also affects custom
  extensions that use it. Custom deserializers that read nested values with
  `parser.getCodec().readTree(parser)` need to use `DeserializationContext.readTree(parser)` instead.
