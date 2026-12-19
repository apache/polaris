### Upgrade notes

- A node without the `polaris-extensions-storage-hugging-face` extension cannot vend credentials
  for an `HF` catalog, so create such catalogs only after every node runs a build that includes the
  extension. A node without the extension also fails to start when a `polaris.storage.hugging-face.*`
  system property is set (`SRCFG00050`), so add those properties only to nodes that run such a
  build.

### New Features

- Hugging Face bucket storage. Catalogs can now use Hugging Face storage buckets, addressed as
  `hf://buckets/<namespace>/<bucket>/...`, through the new storage type `HF` and the new extension
  module `polaris-extensions-storage-hugging-face`, which the server bundle includes. The extension
  reads and writes buckets through OpenDAL's `hf` service and provides the `FileIO` that clients
  need for `hf://` locations. Set the default token with `polaris.storage.hugging-face.token`, named
  tokens with `polaris.storage.hugging-face.<storage>.token` (applied only when
  `RESOLVE_CREDENTIALS_BY_STORAGE_NAME` is true), and a non-default Hub with
  `polaris.storage.hugging-face.endpoint`. A realm opts in by adding `HF` to
  `SUPPORTED_CATALOG_STORAGE_TYPES`, whose default does not include it. Hugging Face offers no
  short-lived and no prefix-scoped bucket credential, so a vended credential is the server token
  itself and reaches every bucket that token reaches; Polaris' allowed-location checks remain the
  only boundary. The extension loads a native library, so the server must run on a JVM: a GraalVM
  native image build cannot use it.
