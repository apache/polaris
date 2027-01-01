---
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
title: smallrye-polaris_storage_hugging_face
build:
  list: never
  render: never
---

Hugging Face access tokens the server holds for its bucket catalogs. A catalog never carries a secret: the token for a catalog comes from this server configuration only. 

The realm feature `RESOLVE_CREDENTIALS_BY_STORAGE_NAME` selects the token. When it is false (the default), every catalog uses the default `token`, and the catalog's `storageName` is ignored. When it is true, a catalog without a `storageName` uses the default token, and a catalog with a `storageName` uses `polaris.storage.hugging-face.<storage-name>.token`. A name without a configured token is refused. 

A named token set through environment variables gets its storage name in lower case: `POLARIS_STORAGE_HUGGING_FACE_PROD_TOKEN` sets the token for the storage name `prod`. Use environment variables only for a storage name of lower-case letters and digits with no separator. Set the token for any other name in `application.properties` or as a `-D` system property. Quote a name that holds a dot: `polaris.storage.hugging-face."prod.eu".token`. Without the quotes, the server start fails. 

Hugging Face offers no short-lived, no prefix-scoped and no downscopable bucket credential. A vended credential is the server-held token itself, so its reach is the token's reach: it is not limited to the table locations Polaris authorized. Give each namespace or bucket its own fine-grained token, use a read-only token for a read-only catalog, and keep `HF` out of a realm's `SUPPORTED_CATALOG_STORAGE_TYPES` unless the realm needs it. See (`HfCredentialsStorageIntegration`) for the full list of limits. 

While `quarkus.config.mapping.validate-unknown` is true (the default), a server build without this extension aborts at startup with `SRCFG00050` on a `polaris.storage.hugging-face.*` system property.

| Property | Default Value | Type | Description |
|----------|---------------|------|-------------|
| `polaris.storage.hugging-face.token` |  | `string` | Access token of the default Hugging Face account. The token must carry read and write permission on every bucket the catalogs use, and stands in for the whole account, so prefer one named token per namespace over a broad default token. |
| `polaris.storage.hugging-face.endpoint` |  | `string` | Hugging Face Hub endpoint, for a staged or self-hosted Hub. When absent, the Hub the OpenDAL binding defaults to, `https://huggingface.co`, is used. The value is also vended to clients as `hf.endpoint`, so they read and write through the same Hub. |
| `polaris.storage.hugging-face.`_`<storage>`_`.token` |  | `string` | Access token for catalogs with this `storageName`. It must carry read and write permission on every bucket those catalogs use. |
