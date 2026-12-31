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
package org.apache.polaris.persistence.nosql.api.exceptions;

import org.apache.polaris.persistence.nosql.api.Persistence;
import org.apache.polaris.persistence.nosql.api.commit.Committer;

/**
 * Thrown by {@link Persistence} implementations when the result of a database operation is unknown,
 * for example, because of a timeout, throttling, or a failover.
 *
 * <p>If the operation writes objects or updates a reference, the change may or may not have been
 * applied, and may still be applied later. A failed read changes nothing, only its result is
 * missing.
 *
 * <p>{@linkplain Committer Commits} are retried after this exception.
 */
public class UnknownOperationResultException extends PersistenceException {
  public UnknownOperationResultException(Throwable cause) {
    super(cause);
  }

  public UnknownOperationResultException(String message, Throwable cause) {
    super(message, cause);
  }
}
