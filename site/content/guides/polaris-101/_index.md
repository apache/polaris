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
linkTitle: "Polaris 101"
title: "Polaris 101: A Learning Path"
description: "A step-by-step learning path for newcomers, from catalog fundamentals to querying the same Iceberg table from Spark and Trino, all on one local environment."
weight: 15
layout: learning-path
tags:
  - learning-path
  - beginner
menus:
    main:
        parent: Guides
        weight: 3
params:
  # Rendered by the `learning-path/*` shortcodes. A chapter links to its page once
  # `page` resolves to an existing file in this directory; until then it is shown
  # as "Coming soon". Chapters are flat files (`<page>.md`), not page bundles, because
  # the guides CI (`it/site_checks/markdown_testing.py`) only tests `guides/*/*.md`.
  # Use `shell` code fences for commands in chapters: the CI doesn't run `bash` fences.
  facts:
    - icon: fa-regular fa-clock
      label: "About 95 minutes"
    - icon: fa-solid fa-signal
      label: "Beginner"
    - icon: fa-brands fa-docker
      label: "Runs locally with Docker"
  parts:
    - title: "Foundations"
      summary: "The ideas behind a lakehouse catalog, before touching any code."
      chapters:
        - title: "Catalog fundamentals"
          page: "01-catalog-fundamentals"
          kind: "Concept"
          duration: "10 min"
          icon: fa-solid fa-layer-group
          summary: "Why a lakehouse needs a catalog, what the Iceberg REST protocol standardizes, and which problems Polaris solves."
        - title: "Understanding Polaris"
          page: "02-understanding-polaris"
          kind: "Concept"
          duration: "15 min"
          icon: fa-solid fa-sitemap
          summary: "Realms, catalogs, namespaces and tables, the metastore, and how credential vending keeps storage access secure."
    - title: "Your first table"
      summary: "Start the environment and create your first Iceberg table."
      chapters:
        - title: "Getting started"
          page: "03-getting-started"
          kind: "Hands-on"
          duration: "10 min"
          icon: fa-solid fa-rocket
          summary: "Start the shared local environment, check that every service is healthy, and find your credentials."
        - title: "Working with Polaris"
          page: "04-working-with-polaris"
          kind: "Hands-on"
          duration: "20 min"
          icon: fa-solid fa-table
          summary: "Create a catalog, a namespace and an Iceberg table, with short examples using the REST API, the CLI and the Console."
    - title: "Building with Polaris"
      summary: "Secure your data and share it across engines."
      chapters:
        - title: "Access control"
          page: "05-access-control"
          kind: "Hands-on"
          duration: "20 min"
          icon: fa-solid fa-user-shield
          summary: "Use Polaris roles and privileges to grant and verify access. Reset and rotate credentials for internal principals, and learn where external authenticators and authorizers fit."
        - title: "Engine interoperability"
          page: "06-engine-interoperability"
          kind: "Hands-on"
          duration: "20 min"
          icon: fa-solid fa-arrows-left-right
          summary: "Write data with Apache Spark and query the same table with Trino, with Polaris as the single source of truth."
        - title: "Polaris Admin Tool"
          page: "07-polaris-admin-tool"
          kind: "Hands-on"
          icon: fa-solid fa-screwdriver-wrench
          summary: "Use the Admin Tool to bootstrap a Polaris realm and initialize its metastore."
---

{{< learning-path/hero fallbackTarget="#try-it-now" >}}

## What you'll build

The planned hands-on chapters will share a local Docker Compose environment. Each chapter
will begin by checking that the environment is running so you can pick up where you left off.
For the exercise available today, use the Quickstart setup described in [Try it now](#try-it-now).

{{< learning-path/environment >}}

## How each chapter works

Hands-on chapters follow the same structure, so you always know where you are:

1. **Concept:** a short explanation of the idea, with a diagram.
2. **Exercise:** commands you run against your local environment.
3. **Under the hood:** what Polaris stored, and which REST calls were made.
4. **Checkpoint:** a quick check that confirms the exercise worked.

The project's CI will run the commands in the hands-on chapters to help keep them in sync with
Polaris.

## Before you start

- [Docker](https://docs.docker.com/get-docker/) and [Docker Compose](https://docs.docker.com/compose/install/) v2
- `curl` and [jq](https://jqlang.org/download/) for the Quickstart REST API exercise
- A terminal and a web browser
- No prior Iceberg or Polaris knowledge is needed

{{< alert note "Local evaluation only" >}}
The environment in this learning path is for learning and evaluation.
It is not intended for production use.
{{< /alert >}}

## Try it now

**Concept.** A Polaris catalog organizes Iceberg tables into namespaces.

**Exercise.** Follow the [Quickstart](/guides/quickstart/) to start Polaris and RustFS locally.
In the Docker Compose logs, find the REST API examples and run the commands to get a token,
create a namespace, and list namespaces.

**Under the hood.** Quickstart creates `quickstart_catalog` and grants `quickstart_user`
permission to manage content in that catalog. The REST API commands use that principal's token.

**Checkpoint.** The list namespaces response should include `my_namespace`.

When you're done, use the stop command in the Quickstart to shut down the exercise environment.

## The chapters

{{< learning-path/chapters >}}

## Where to go next

When you finish the learning path, the [Guides](/guides/) show Polaris with other storage
systems, metastores and identity providers, and the [documentation](/releases/latest/) covers
every feature in depth.
