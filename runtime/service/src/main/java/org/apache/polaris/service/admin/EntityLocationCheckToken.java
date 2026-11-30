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
package org.apache.polaris.service.admin;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import org.apache.polaris.core.admin.model.EntityLocationCheckMode;
import org.jspecify.annotations.Nullable;

/**
 * The position of an entity location check in a catalog, carried between pages as the page token.
 *
 * <p>The check walks the namespaces of a catalog depth first. The position is the path from the
 * catalog down to the namespace being visited, so its size is bounded by the depth of the
 * namespaces. The serialized form starts with a version, so that the position can change later
 * without breaking tokens: a token with another version is rejected.
 *
 * <p>Serialized form: {@code version|mode|frame|frame|...}, URL-safe base64 encoded, where a frame
 * is {@code entityId~phase~listingToken}. The listing token is itself URL-safe base64, so it does
 * not contain the separators.
 */
record EntityLocationCheckToken(
    EntityLocationCheckMode mode, List<EntityLocationCheckToken.Frame> frames) {

  private static final int VERSION = 1;
  private static final String FRAME_SEPARATOR = "|";
  private static final String FIELD_SEPARATOR = "~";

  /** What a frame still has to do, in order. */
  enum Phase {
    /** List the tables and views of the namespace. */
    TABLES("T"),
    /** List the child namespaces, one at a time. */
    CHILDREN("C"),
    /** Nothing is left below this entity, so it is left as soon as its last child is done. */
    DONE("D");

    private final String code;

    Phase(String code) {
      this.code = code;
    }

    static Phase fromCode(String code) {
      for (Phase phase : values()) {
        if (phase.code.equals(code)) {
          return phase;
        }
      }
      throw invalid(null);
    }
  }

  /**
   * An entity on the path from the catalog to the current namespace.
   *
   * @param entityId the id of the catalog (first frame) or of a namespace
   * @param phase what is left to do for the entity
   * @param listing the backend token to continue the listing of {@code phase}, if started
   */
  record Frame(long entityId, Phase phase, @Nullable String listing) {}

  String encode() {
    StringBuilder text = new StringBuilder();
    text.append(VERSION).append(FRAME_SEPARATOR).append(mode.name());
    for (Frame frame : frames) {
      text.append(FRAME_SEPARATOR)
          .append(frame.entityId())
          .append(FIELD_SEPARATOR)
          .append(frame.phase().code)
          .append(FIELD_SEPARATOR)
          .append(frame.listing() == null ? "" : frame.listing());
    }
    return Base64.getUrlEncoder()
        .withoutPadding()
        .encodeToString(text.toString().getBytes(StandardCharsets.UTF_8));
  }

  /**
   * Decodes a client-supplied token.
   *
   * @throws IllegalArgumentException if the token cannot be used, which is reported as a 400
   */
  static EntityLocationCheckToken decode(String token) {
    try {
      String text = new String(Base64.getUrlDecoder().decode(token), StandardCharsets.UTF_8);
      String[] parts = text.split("\\|", -1);
      if (parts.length < 3 || !String.valueOf(VERSION).equals(parts[0])) {
        throw invalid(null);
      }
      EntityLocationCheckMode mode = EntityLocationCheckMode.valueOf(parts[1]);
      List<Frame> frames = new ArrayList<>();
      for (int i = 2; i < parts.length; i++) {
        String[] fields = parts[i].split(FIELD_SEPARATOR, -1);
        if (fields.length != 3) {
          throw invalid(null);
        }
        frames.add(
            new Frame(
                Long.parseLong(fields[0]),
                Phase.fromCode(fields[1]),
                fields[2].isEmpty() ? null : fields[2]));
      }
      return new EntityLocationCheckToken(mode, List.copyOf(frames));
    } catch (RuntimeException e) {
      // Whatever is wrong with the input (not base64, unknown mode, bad number), the client sent a
      // token that cannot be used.
      throw invalid(e);
    }
  }

  private static IllegalArgumentException invalid(@Nullable Throwable cause) {
    return new IllegalArgumentException("Invalid page token", cause);
  }
}
