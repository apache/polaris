---
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
title: "Apache ZooKeeper: vulnerabilities in the ZooKeeper server"
linkTitle: ZooKeeper server CVEs
type: docs
date: 2026-11-06
cve:
  - CVE-2026-115448
  - CVE-2026-100302
  - CVE-2026-100300
  - CVE-2026-100252
  - CVE-2026-100235
  - CVE-2026-84501
  - CVE-2026-84439
  - CVE-2026-79993
  - CVE-2026-59969
  - CVE-2026-59739
versions:
  - "1.8.0"
  - "1.9.0"
  - "1.9.1"
  - "1.10.0"
components:
  - pkg:maven/org.apache.zookeeper/zookeeper@3.8.6
  - pkg:maven/org.apache.zookeeper/zookeeper-jute@3.8.6
analysis:
  state: not_affected
  justification: code_not_reachable
---
These CVEs affect Apache ZooKeeper 3.8.6 (see the
[ZooKeeper security page](https://zookeeper.apache.org/security.html)). All of them are in code that
only runs in a ZooKeeper **server**:

- [CVE-2026-115448](https://zookeeper.apache.org/security.html#cve-2026-115448): unbounded recursion
  when the server writes its data tree to a snapshot (`DataTree`).
- [CVE-2026-100302](https://zookeeper.apache.org/security.html#cve-2026-100302): unbounded size of
  the response that the server builds for `multiRead` requests (`FinalRequestProcessor`,
  `ZooKeeperServer`).
- [CVE-2026-100300](https://zookeeper.apache.org/security.html#cve-2026-100300): invalid data under
  `/zookeeper/quota` crashes the thread that applies transactions on the server (`DataTree`,
  `PrepRequestProcessor`). The fix also validates this data in `Quotas` and `StatsTrack`, which the
  client only uses in the quota commands of the ZooKeeper CLI.
- [CVE-2026-100252](https://zookeeper.apache.org/security.html#cve-2026-100252): SASL authorization
  ID not checked on the client port of the server (`SaslServerCallbackHandler`).
- [CVE-2026-100235](https://zookeeper.apache.org/security.html#cve-2026-100235): race between `setACL`
  and other operations in the request pipeline of the server (`PrepRequestProcessor`).
- [CVE-2026-84501](https://zookeeper.apache.org/security.html#cve-2026-84501): log forgery through the
  `EnsembleAuthenticationProvider` server authentication provider.
- [CVE-2026-84439](https://zookeeper.apache.org/security.html#cve-2026-84439): injection in the audit
  log (`AuditEvent`), which only a server writes, when `zookeeper.audit.enable` is set.
- [CVE-2026-79993](https://zookeeper.apache.org/security.html#cve-2026-79993): missing ACL check of the
  `deleteContainer` operation on the server (`ZooKeeperServer`).
- [CVE-2026-59969](https://zookeeper.apache.org/security.html#cve-2026-59969): with quorum TLS in FIPS
  mode, a server accepts the certificate of a peer server whose hostname does not match. The fix is in
  `SSLContextAndOptions`, a class that the client also uses, but only in the code that creates the
  sockets of the connections between servers. The client creates its TLS connections with Netty
  (`ClientCnxnSocketNetty`), and already verifies the hostname in FIPS mode.
- [CVE-2026-59739](https://zookeeper.apache.org/security.html#cve-2026-59739): the server replays
  watch events on reconnection (`SetWatches`) without checking ACLs (`DataTree`). The client only
  sends `SetWatches` requests.

Polaris is **not affected**. The `zookeeper` JAR, which contains both the ZooKeeper client and
server, reaches the Polaris server through `hadoop-auth`, a dependency of the Apache Ranger
authorizer and of the Hadoop catalog federation. Polaris does not run a ZooKeeper server: the
libraries shipped with Polaris (Ranger, SolrJ, Curator, Hadoop) only use the ZooKeeper client, and
no code shipped with Polaris starts a ZooKeeper server.
