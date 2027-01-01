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
package org.apache.polaris.tasks.spi;

/**
 * Receives the values from which a deterministic task ID is computed, see {@link
 * TaskIdGenerator#generateDeterministicId(String, java.util.function.Consumer)}.
 *
 * <p>Each value is encoded unambiguously, so different sequences of values yield different task
 * IDs. For example, {@code putString("ab").putString("c")} and {@code
 * putString("a").putString("bc")} yield different task IDs.
 */
public interface TaskIdFunnel {
  TaskIdFunnel putString(CharSequence value);

  TaskIdFunnel putLong(long value);

  TaskIdFunnel putInt(int value);

  TaskIdFunnel putBoolean(boolean value);
}
