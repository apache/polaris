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

import copiedcode.CopiedCodeCheckerExtension
import copiedcode.CopiedCodeCheckerPlugin
import org.gradle.api.artifacts.component.ModuleComponentIdentifier

apply<CopiedCodeCheckerPlugin>()

extensions.getByType<CopiedCodeCheckerExtension>().apply {
  addDefaultContentTypes()
  licenseFile.convention(layout.settingsDirectory.file("LICENSE"))
}

// Resolves the external dependencies of all resolvable configurations. The "Store Gradle Cache"
// CI job runs it, so that the saved cache also has the metadata of the dependencies other jobs
// downloaded; without it, every job re-checks those dependencies against the repositories.
tasks.register("resolveAllDependencies").configure {
  group = "build"
  description = "Resolves the dependencies of all resolvable configurations"
  val artifacts =
    files(
      configurations
        .filter { it.isCanBeResolved }
        .map { c ->
          c.incoming
            .artifactView {
              isLenient = true
              componentFilter { it is ModuleComponentIdentifier }
            }
            .files
        },
    )
  doLast { logger.info("Resolved {} files", artifacts.files.size) }
}
