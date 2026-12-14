### Changes

- The Polaris Spark client bundle no longer ships the `org.apache.polaris.core.*` classes, because
  the Spark plugin no longer depends on `polaris-core`. Applications that relied on these classes
  being available on the classpath through the Spark client bundle must add `polaris-core`
  explicitly.
