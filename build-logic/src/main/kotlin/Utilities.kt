/*
 * Copyright (C) 2024 Dremio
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

import org.gradle.api.Project
import org.gradle.process.JavaForkOptions

/**
 * Whether the project is published to Maven repositories, see
 * `gradle/projects.attributes.properties`.
 */
val Project.isPublished: Boolean
  get() = extensions.extraProperties["polaris.published"] as Boolean

/** Paths of all projects that are not published, see `gradle/projects.attributes.properties`. */
val Project.unpublishedProjectPaths: Set<String>
  get() =
    (extensions.extraProperties["polaris.unpublishedProjects"] as Set<*>)
      .map { it as String }
      .toSet()

/**
 * Whether source checks (Checkstyle, Spotless) are enabled for the project, see
 * `gradle/projects.attributes.properties`.
 */
val Project.isSourceChecksEnabled: Boolean
  get() = extensions.extraProperties["polaris.sourceChecks"] as Boolean

/**
 * Extract the scala version from polaris spark project, and points the build directory to a sub-dir
 * that uses scala version as name. The polaris spark project name is in format of
 * <project>-<sparkVersion>_<scalaVersion>, for example: polaris-spark-3.5_2.12.
 */
fun Project.getAndUseScalaVersionForProject(): String {
  val sparkScala = project.name.split("-").last().split("_")

  val scalaVersion = sparkScala[1]

  // direct the build to build/<scalaVersion> to avoid potential collision problem
  project.layout.buildDirectory.set(layout.buildDirectory.dir(scalaVersion).get())

  return scalaVersion
}

/**
 * Adds the JPMS options required for Spark to run on Java 17, taken from the
 * `DEFAULT_MODULE_OPTIONS` constant in `org.apache.spark.launcher.JavaModuleOptions`.
 */
fun JavaForkOptions.addSparkJvmOptions() {
  jvmArgs =
    (jvmArgs ?: emptyList()) +
      listOf(
        // Spark 3.3+
        "-XX:+IgnoreUnrecognizedVMOptions",
        "--add-opens=java.base/java.lang=ALL-UNNAMED",
        "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
        "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
        "--add-opens=java.base/java.io=ALL-UNNAMED",
        "--add-opens=java.base/java.net=ALL-UNNAMED",
        "--add-opens=java.base/java.nio=ALL-UNNAMED",
        "--add-opens=java.base/java.util=ALL-UNNAMED",
        "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
        "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
        "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
        "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
        "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
        "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
        "--add-opens=java.security.jgss/sun.security.krb5=ALL-UNNAMED",
        // Spark 3.4+
        "-Djdk.reflect.useDirectMethodHandle=false",
      )
}
