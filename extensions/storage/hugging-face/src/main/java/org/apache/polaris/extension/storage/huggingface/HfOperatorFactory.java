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

import java.io.Serializable;
import java.util.Map;
import org.apache.opendal.Operator;

/**
 * Creates the OpenDAL {@link Operator} that reads and writes one Hugging Face bucket.
 *
 * <p>The indirection exists so that {@link HfFileIO} can run against an in-memory backend in tests:
 * {@link #opendal()} is the production factory, and a test substitutes an operator over OpenDAL's
 * {@code memory} service with the same path layout.
 */
@FunctionalInterface
public interface HfOperatorFactory extends Serializable {

  /**
   * Create an operator for one bucket.
   *
   * @param config the OpenDAL {@code hf} configuration: {@code repo_type}, {@code repo_id}, and
   *     optionally {@code token} and {@code endpoint}
   */
  Operator create(Map<String, String> config);

  /** The production factory: an operator over the OpenDAL {@code hf} service. */
  static HfOperatorFactory opendal() {
    return config -> Operator.of("hf", config);
  }
}
