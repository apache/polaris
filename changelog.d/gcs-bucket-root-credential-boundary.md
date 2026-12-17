### Fixes

- GCS credential vending for a bucket-root location (e.g. `gs://bucket`) now authorizes objects in
  the bucket again. The generated access-boundary condition used an empty-path prefix of `/`,
  producing `.../objects//`, which no object name can start with, so every read, write and list was
  denied.
