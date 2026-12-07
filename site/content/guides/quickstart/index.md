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
linkTitle: "Quickstart"
title: "Quickstart"
description: "Run Apache Polaris locally with an in-memory metastore and RustFS object storage. The setup creates a catalog and principal for you."
weight: 10
body_class: polaris-quickstart
cascade:
    type: guides
menus:
    main:
        parent: Guides
        weight: 2
params:
  facts:
    - icon: fa-brands fa-docker
      label: "Runs locally with Docker"
---

<!--
```shell
cd "$SITE_TEST_GUIDE_DIR"
docker compose up
```
-->

{{< learning-path/hero actionTarget="#running-the-quickstart" actionLabel="Run the Quickstart" >}}

{{< alert note "Local evaluation only" >}}
This setup is for local evaluation and development. It is not intended for production use.
{{< /alert >}}

## Prerequisites

- Docker and Docker Compose v2 installed and running.
- `curl` to download the Compose configuration and run the REST API examples.
- [jq](https://jqlang.org/download/) to run the REST API token example.

## Running the Quickstart

Run the following command:

```bash
curl -s https://raw.githubusercontent.com/apache/polaris/refs/heads/main/site/content/guides/quickstart/docker-compose.yml | docker compose -p polaris-quickstart -f - up -d
```

This command will start Polaris + RustFS and automatically create:

- Catalog: `quickstart_catalog`
- Principal: `quickstart_user` (can manage content in `quickstart_catalog`)

Check the logs for credentials and example commands:

```bash
docker compose -p polaris-quickstart logs
```

### Useful URLs

- Polaris REST API: [http://localhost:8181](http://localhost:8181)
- RustFS Console: [http://localhost:9001](http://localhost:9001)

If you came from [Polaris 101](/guides/polaris-101/#try-it-now), return there for the namespace
checkpoint. When you're done with the Quickstart environment, stop the services:

```bash
docker compose -p polaris-quickstart down
```

## Next Steps

- [Binary Distribution](/releases/latest/getting-started/binary-distribution)
- [Setup Tools](/releases/latest/getting-started/setup-tools)
- [Spark Integration](/guides/spark)
- [Full Documentation](/releases/latest/)
