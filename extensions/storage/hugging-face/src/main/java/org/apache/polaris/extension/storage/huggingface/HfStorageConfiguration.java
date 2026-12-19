/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.polaris.extension.storage.huggingface;

import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithName;
import io.smallrye.config.WithParentName;
import java.util.Map;
import java.util.Optional;
import org.apache.polaris.docs.ConfigDocs;

/**
 * Hugging Face access tokens the server holds for its bucket catalogs. A catalog never carries a
 * secret: the token for a catalog comes from this server configuration only.
 *
 * <p>The realm feature {@code RESOLVE_CREDENTIALS_BY_STORAGE_NAME} selects the token. When it is
 * false (the default), every catalog uses the default {@code token}, and the catalog's {@code
 * storageName} is ignored. When it is true, a catalog without a {@code storageName} uses the
 * default token, and a catalog with a {@code storageName} uses {@code
 * polaris.storage.hugging-face.<storage-name>.token}. A name without a configured token is refused.
 *
 * <p>A named token set through environment variables gets its storage name in lower case: {@code
 * POLARIS_STORAGE_HUGGING_FACE_PROD_TOKEN} sets the token for the storage name {@code prod}. Use
 * environment variables only for a storage name of lower-case letters and digits with no separator.
 * Set the token for any other name in {@code application.properties} or as a {@code -D} system
 * property. Quote a name that holds a dot: {@code polaris.storage.hugging-face."prod.eu".token}.
 * Without the quotes, the server start fails.
 *
 * <p>Hugging Face offers no short-lived, no prefix-scoped and no downscopable bucket credential. A
 * vended credential is the server-held token itself, so its reach is the token's reach: it is not
 * limited to the table locations Polaris authorized. Give each namespace or bucket its own
 * fine-grained token, use a read-only token for a read-only catalog, and keep {@code HF} out of a
 * realm's {@code SUPPORTED_CATALOG_STORAGE_TYPES} unless the realm needs it. See {@link
 * HfCredentialsStorageIntegration} for the full list of limits.
 *
 * <p>While {@code quarkus.config.mapping.validate-unknown} is true (the default), a server build
 * without this extension aborts at startup with {@code SRCFG00050} on a {@code
 * polaris.storage.hugging-face.*} system property.
 */
@ConfigMapping(prefix = "polaris.storage.hugging-face")
public interface HfStorageConfiguration {

  /**
   * Access token of the default Hugging Face account. The token must carry read and write
   * permission on every bucket the catalogs use, and stands in for the whole account, so prefer one
   * named token per namespace over a broad default token.
   */
  @WithName("token")
  Optional<String> token();

  /**
   * Hugging Face Hub endpoint, for a staged or self-hosted Hub. When absent, the Hub the OpenDAL
   * binding defaults to, {@code https://huggingface.co}, is used. The value is also vended to
   * clients as {@code hf.endpoint}, so they read and write through the same Hub.
   */
  @WithName("endpoint")
  Optional<String> endpoint();

  /**
   * Named Hugging Face access tokens, keyed by storage name. A catalog uses a named token only when
   * the realm feature {@code RESOLVE_CREDENTIALS_BY_STORAGE_NAME} is true. A name without a {@code
   * token} is not a server start failure, because the map holds no other key, and the catalog that
   * asks for it is refused at create and update.
   */
  @WithParentName
  @ConfigDocs.ConfigPropertyName("storage")
  Map<String, NamedToken> storages();

  /** One named Hugging Face access token. */
  interface NamedToken {
    /**
     * Access token for catalogs with this {@code storageName}. It must carry read and write
     * permission on every bucket those catalogs use.
     */
    @WithName("token")
    String token();
  }
}
