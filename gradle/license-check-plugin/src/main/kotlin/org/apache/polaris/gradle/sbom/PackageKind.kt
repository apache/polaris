/*
 * Copyright (C) 2026 Dremio
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// Marker for Polaris LICENSE file - keep it
// CODE_COPIED_TO_POLARIS Copied from Project Nessie v. 0.110.1

package org.apache.polaris.gradle.sbom

enum class PackageKind(val type: String, val sbomBasenameSuffix: String) {
  SHADED_JAR("shaded-jar", ".jar.cdx.json"),
  BINARY_ZIP("binary-zip", ".zip.cdx.json"),
  BINARY_TAR("binary-tar", ".tgz.cdx.json"),
}
