### Changes

- The shared runtime `ObjectMapper` now rejects request bodies that contain content after the first
  JSON value, instead of silently ignoring the trailing content. A request whose body is a JSON
  value followed by more text is answered with HTTP 400.
