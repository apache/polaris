### New Features

- Added the Apache Cassandra backend (beta) for the NoSQL metastore, available in the Polaris
  server and the Admin Tool with `polaris.persistence.type=nosql` and
  `polaris.persistence.nosql.backend=Cassandra`. It requires Apache Cassandra 5.0 or later, and the
  configured keyspace must be created before bootstrapping. Cassandra 4.x can be used by creating
  the tables manually. Connections support username/password authentication and TLS or mTLS via
  the Quarkus TLS Registry.
