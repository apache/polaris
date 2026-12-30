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
linkTitle: Semi-Automated Release Guide
title: Semi-Automated Release Guide
type: docs
weight: 100
params:
  show_page_toc: true
---

**Audience**: Release Managers

## Overview
The steps performed in the [Manual Release Guide](../manual-release-guide/) have been automated to a large extent. This semi-automated release guide outlines the workflows that can be used to perform a release with little manual intervention.

_Note that all screenshots in this page are for illustration purposes only. The actual repository name, version numbers, etc. may be different._

## Dry-run mode
Each of the Github Workflows that have been developed comes with a `dry-run` mode. It is enabled ticking the `Dry run mode` checkbox before starting the workflow. When enabled, the workflow will not perform any destructive action (e.g. tag creation, branch deletion, etc.) but instead print out the commands that would have been executed.

Dry-run mode is enabled by default. So ensure that you uncheck the `Dry run mode` checkbox before starting the workflow.

## Prerequisites
### Announce the intent to cut a release
Polaris follows a schedule-driven release model. The first thing to do is to send an e-mail to the dev@polaris.apache.org mailing list to announce the intent to cut a release, approximately a week before the scheduled release date. The e-mail should include the following information:
* The version number of the release (e.g. 1.4.0)
* The tentative date of the release (e.g. 2026-01-19)

Note that the tentative date is only a suggestion. The actual date of the release will be determined by taking community feedback into account. For instance, if specific pull requests are about to be merged, the release may be delayed by a couple of days to include them.

```
[DISCUSS] Apache Polaris [major].[minor].[patch]
```

```
Hello everyone,

The purpose of this e-mail is to collect feedback on the upcoming Apache
Polaris [major].[minor].[patch] release. The tentative release date is
YYYY-MM-DD. Please let me know if you have any concerns or comments, or if
there are some specific pull requests that you would like to see included in
the release.

Thanks,
```

### Ensure that the changelog is up to date
As part of Polaris development process, for each major change in the codebase, a new changelog fragment should be added to the `changelog.d` directory (see `changelog.d/README.md`). This is usually verified during pull request reviews. But some changes may have been missed. So before cutting a release, it is important to ensure that the changelog fragments and the `CHANGELOG.md` file are up to date.

## Release branch creation workflow
The first Github workflow to run is [`Release - 1 - Create Release Branch`](https://github.com/apache/polaris/actions/workflows/release-1-create-release-branch.yml). This workflow will create a release branch from the main branch. The release branch is named after the release number and does not include the patch version. For instance, the release branch for version 1.3.0 is named `release/1.3.x`. It should **only be executed only once** per `major.minor` version.


![Screenshot of the first release workflow for 1.3.0-incubating](/img/release-guides/github-workflow-1.png "Screenshot of the first release workflow for 1.3.0-incubating")

Once the workflow has run, the run details page contains a recap of the main information, including whether dry-run mode was enabled, the release branch name and the Git SHA of the commit that was used to create the release branch.

![Screenshot of a detailed run of the first release workflow for 1.3.0-incubating](/img/release-guides/github-workflow-1-detail.png "Screenshot of a detailed run of the first release workflow for 1.3.0-incubating")

### Bump the version on main
Once the release branch exists, submit a PR against `main` that bumps the version to the next minor
SNAPSHOT version, so that builds from `main` no longer carry the version of the release. For example,
after creating `release/1.3.x`, bump `main` from `1.3.0-SNAPSHOT` to `1.4.0-SNAPSHOT`. The Helm chart
and the Python client carry the version independently, so update all of these files:

* `version.txt`: the SNAPSHOT version, for example `1.4.0-SNAPSHOT`.
* `helm/polaris/Chart.yaml`: the `version` and `appVersion` fields, to the SNAPSHOT version.
* `client/python/pyproject.toml`: the `version` field, to the version without `-SNAPSHOT`, for
  example `1.4.0`.
* `client/python/uv.lock`: the `version` of the `apache-polaris` package, to the same version as in
  `pyproject.toml`.

## Release candidate tag creation workflow
The second Github workflow to run is [`Release - 2 - Update version and Changelog for Release Candidate`](https://github.com/apache/polaris/actions/workflows/release-2-update-release-candidate.yml). This workflow will:
* Verify that all Github checks are green for the release branch.
* For RC0 only: update the project version files with the final version number, create the section of the release in `CHANGELOG.md` from the changelog fragments in `changelog.d`, and commit the changes to the release branch.
* Create the `apache-polaris-[major].[minor].[patch]-rc[N]` tag

The rules to create the `[major].[minor].[patch]-rc[N]` tag are as follows:
* Find the last patch number for the `[major].[minor]` version by looking at existing tags, or 0 if no tag exists.
* Find the last RC number for the `[major].[minor].[patch]` version by looking at existing tags, or 0 if no tag exists.
* If a final release tag exists for the `[major].[minor].[patch]` version, then use `[major].[minor].[patch+1]-rc0`
* Else if an RC tag exists for the `[major].[minor].[patch]-rc[N]` version, then create `[major].[minor].[patch]-rc[N+1]`
* Else create `[major].[minor].[patch]-rc0`

This workflow can only be run from a `release/[major].[minor].x` branch. Selecting any other branch in the Github Actions UI will result in a failure.

![Screenshot of the second release workflow for 1.3.0-incubating](/img/release-guides/github-workflow-2.png "Screenshot of the second release workflow for 1.3.0-incubating")

Like for the other workflow runs, the run details page contains a recap of the main information, with all the steps that were executed.

![Screenshot of a detailed run of the second release workflow for 1.3.0-incubating](/img/release-guides/github-workflow-2-detail.png "Screenshot of a detailed run of the second release workflow for 1.3.0-incubating")

## RC≥1 only - Update release branch and create tag
If the first release candidate is rejected, additional code changes may be needed.

Each code change that should be added to the release branch must be cherry-picked from the main branch and proposed in a dedicated pull request. The pull request must be reviewed and approved before being merged. This step is mandatory so that Github runs the CI checks. The subsequent workflows will verify that those checks passed.

Once the pull requests have been merged, run the [`Release - 2 - Update version and Changelog for Release Candidate`](https://github.com/apache/polaris/actions/workflows/release-2-update-release-candidate.yml) workflow again to create a new RC tag. The workflow will automatically determine the next RC number. If the cherry-picked changes added changelog fragments, the workflow merges them into the existing `CHANGELOG.md` section of the release and commits the result before creating the tag. The workflow fails if any fragment remains unmerged.

## Build and publish release artifacts
The third Github workflow to run is [`Release - 3 - Build and publish release artifacts`](https://github.com/apache/polaris/actions/workflows/release-3-build-and-publish-artifacts.yml). This workflow will:
* Build the source and binary artifacts
* Generate and sign a standalone build-environment JSON record for the source/binary/Maven job, and show its contents in the workflow summary
* Stage artifacts to the Apache dist dev repository
* Publish the source and binary artifacts to the Apache Nexus repository
* Close the Apache Nexus repository
* Build Docker images for the server and the admin tool
* Build the Helm chart
* Create signature and checksum for all package files
* Copy package files to Apache dist dev repository
* Generate an e-mail to notify the community of the availability of the release candidate

The release workflow pins a full Temurin JDK build and Helm version.
Renovate proposes updates to the `setup-java` versions in release-3 and release-4 together, staying on Java 21 and including JDK build-number updates.
Review these updates before creating a release candidate tag.
Renovate also manages the pinned Helm version through its built-in support for `azure/setup-helm`.
The build-environment record is staged with the distribution files and later attached to the GitHub release; it is not included inside the source or binary archives.
Ordinary contributor builds do not require the exact release JDK.
Compilation and documentation cache keys include the selected JDK's exact runtime version and vendor.
Changing JDK patch version or vendor therefore prevents reuse of those tasks' local and remote cached outputs from the previous JDK.
Those tasks run again unless the cache already contains outputs for the newly selected JDK.

This workflow must be run from an RC tag (e.g., `apache-polaris-1.3.0-rc0`). Select the tag from the `Use workflow from` dropdown in the Github Actions UI. Selecting any other reference in the Github Actions UI will result in a failure.

![Screenshot of the third release workflow for 1.3.0-incubating](/img/release-guides/github-workflow-3.png "Screenshot of the third release workflow for 1.3.0-incubating")

## Start the vote thread

The last step for a release candidate is to send a VOTE thread on the dev mailing list. The run details page for the third workflow contains a ready-to-send e-mail to notify the community of the availability of the release candidate and start the vote.

![Screenshot of a vote e-mail for 1.3.0-incubating](/img/release-guides/github-workflow-3-detail.png "Screenshot of a vote e-mail for 1.3.0-incubating")

The next steps depend on the vote result.

## Close the vote thread
### If the vote failed
If the vote failed, run the Github workflow [`Release - X - Cancel Release Candidate After Vote Failure`](https://github.com/apache/polaris/actions/workflows/release-X-cancel-release-candidate.yml). This workflow will:
* Drop the Apache Nexus staging repository
* Delete the release artifacts (including Helm Chart) from the Apache dist dev repository
* Prepare an e-mail template to notify the community of the vote result

![Screenshot of the cancel RC workflow for 1.3.0-incubating](/img/release-guides/github-workflow-X.png "Screenshot of the cancel RC workflow for 1.3.0-incubating")

The run details page contains a recap of the main information, with all the steps that were executed.
It also contains the e-mail template to notify the community of the vote result.
Ensure to replace the `[REASON - TO BE FILLED BY RELEASE MANAGER]` placeholder with the actual reason for the vote failure.
Then send the e-mail to the Polaris dev mailing list.

![Screenshot of a detailed run of the cancel RC workflow for 1.3.0-incubating](/img/release-guides/github-workflow-X-detail.png "Screenshot of a detailed run of the cancel RC workflow for 1.3.0-incubating")

### If the vote passed
When the release candidate vote passes, send a new e-mail with the vote result:

```
[RESULT][VOTE] Release Apache Polaris [major].[minor].[patch] (rc[N])
```

```
Thanks everyone who participated in the vote for Release Apache Polaris [major].[minor].[patch] (rc[N]).

The vote result is:

+1: a (binding), b (non-binding)
+0: c (binding), d (non-binding)
-1: e (binding), f (non-binding)

We will proceed with publishing the approved artifacts and sending out the announcement soon.
```

Then submit a PR against `main` that brings in the changes that the release made to `CHANGELOG.md` on the release branch:
* the new `## [x.y.z]` section,
* the `## [Unreleased]` section, emptied of the entries that moved into the release,
* the links at the end of the file: the new `[x.y.z]: ...` definition, and the updated `[Unreleased]: ...` link. Without them, the next release fails to update the links, because it expects the `[Unreleased]` link to compare the latest release with `HEAD`.
* the deletion of the changelog fragments whose entries moved into the release section.

These propagation steps assume a release cut from `main`, rather than an independently maintained release line. Delete only fragments whose entries have moved into the release section on `main`; preserve fragments added after branching, and reconcile any fragments edited on `main` since then.

For an independent maintenance release, review propagation separately: consuming a fragment there does not mean that `main` no longer needs it. Preserve notes still needed for `main`'s next release, and do not replace its `[Unreleased]` comparison base with an older maintenance release.

Do this only once the vote has passed, not for each release candidate.

## Publish the release
The final workflow to run is [`Release - 4 - Publish Release After Vote Success`](https://github.com/apache/polaris/actions/workflows/release-4-publish-release.yml). This workflow will:
* Verify that the release branch HEAD matches the last RC tag
* Create a final release tag
* Rebuild and publish Docker images to Docker Hub
* Create a Github release with the release artifacts (downloaded from dist dev)
* Release the candidate repository on Apache Nexus

This workflow can only be run from the `release/[major].[minor].x` branch for which a vote has passed. The workflow verifies that no commits have been added to the release branch since the last RC was created. It also requires the Nexus staging repository id (`orgapachepolaris-<ID>`) that was created by the previous workflow.

![Screenshot of the fourth release workflow for 1.3.0-incubating](/img/release-guides/github-workflow-4.png "Screenshot of the fourth release workflow for 1.3.0-incubating")

### Manual steps on dist.apache.org

The workflow does not move artifacts from the dist dev to the dist release SVN repository, because the credentials used by the workflow do not have write access to the release area. A PMC member must run the following commands manually after the workflow completes.

Move the release artifacts, Helm chart, and Python client from `dev/polaris` to `release/polaris`:

```
svn mv https://dist.apache.org/repos/dist/dev/polaris/[major].[minor].[patch] \
  https://dist.apache.org/repos/dist/release/polaris/[major].[minor].[patch] \
  -m "Release Apache Polaris [major].[minor].[patch]"

svn mv https://dist.apache.org/repos/dist/dev/polaris/helm-chart/[major].[minor].[patch] \
  https://dist.apache.org/repos/dist/release/polaris/helm-chart/[major].[minor].[patch] \
  -m "Release Apache Polaris Helm chart [major].[minor].[patch]"

svn mv https://dist.apache.org/repos/dist/dev/polaris/python-client/[major].[minor].[patch] \
  https://dist.apache.org/repos/dist/release/polaris/python-client/[major].[minor].[patch] \
  -m "Release Apache Polaris Python client [major].[minor].[patch]"
```

Transfer the Helm index and Artifact Hub metadata from dist dev to dist release. If `index.yaml` and `artifacthub-repo.yml` already exist under `release/polaris/helm-chart/` (which is the case after the first release), remove them first or `svn mv` will fail with "already exists":

```
svn rm https://dist.apache.org/repos/dist/release/polaris/helm-chart/index.yaml \
  https://dist.apache.org/repos/dist/release/polaris/helm-chart/artifacthub-repo.yml \
  -m "Remove previous Helm index and artifacthub-repo.yml (superseded by [major].[minor].[patch])"

svn mv https://dist.apache.org/repos/dist/dev/polaris/helm-chart/index.yaml \
  https://dist.apache.org/repos/dist/dev/polaris/helm-chart/artifacthub-repo.yml \
  https://dist.apache.org/repos/dist/release/polaris/helm-chart/ \
  -m "Transfer Helm index and artifacthub-repo.yml for [major].[minor].[patch] release"
```

Finally, remove old release versions from `release/polaris`, `release/polaris/helm-chart`, and `release/polaris/python-client` that are superseded by the new release (ASF policy requires keeping only the current release in the `release/` area; older versions are archived automatically). For each old version directory listed by `svn list`:

```
svn rm https://dist.apache.org/repos/dist/release/polaris/[old-version] \
  -m "Remove old release [old-version] (superseded by [major].[minor].[patch])"

svn rm https://dist.apache.org/repos/dist/release/polaris/helm-chart/[old-version] \
  -m "Remove old Helm chart [old-version] (superseded by [major].[minor].[patch])"

svn rm https://dist.apache.org/repos/dist/release/polaris/python-client/[old-version] \
  -m "Remove old Python client [old-version] (superseded by [major].[minor].[patch])"
```

## Publish docs
These steps have not been automated yet.

### Upload the documentation
Now that the release artifacts have been published, the next step is to publish the associated documentation on the website.

First, checkout the release tag:

```
git checkout apache-polaris-[major].[minor].[patch]
```

Set up a worktree for the versioned docs and create a new branch:

```
site/bin/checkout-releases.sh
cd site/content/releases
git checkout -b versioned-docs-[major].[minor].[patch]
mkdir [major].[minor].[patch]
```

Copy the documentation from the release tag:

```
cp -r ../../content/in-dev/unreleased/* [major].[minor].[patch]/
```

Update the binary distribution download link in `[major].[minor].[patch]/getting-started/binary-distribution.md`.
Replace any old release URL with the correct one for this release. For a non-incubating release the URL format is:

```
https://downloads.apache.org/polaris/[major].[minor].[patch]/polaris-bin-[major].[minor].[patch].tgz
```

Edit the file `[major].[minor].[patch]/_index.md`. Compare with template
`site/content/in-dev/release_index.md` and perform the following modifications:

* Change the `title` from `Apache Polaris Documentation (Unreleased)` to `Apache Polaris [major].[minor].[patch] Documentation`.
* Change the `linkTitle` from `In Development` to `[major].[minor].[patch]`.
* Change the `weight` accordingly, e.g. for a version 1.2.3 use weight -10203.
* Set the `release_version` parameter everywhere: `release_version: '[major].[minor].[patch]'`
* Adjust the `menus` section to register this release in the Documentation dropdown menu (see existing releases for examples).
* Adjust the `cascade` section accordingly.
* Remove the `alert warning` block that warns that the documentation is for the main branch.

Update the "latest" redirect in the versioned-docs branch: edit `releases/latest/index.md` (i.e. `site/content/releases/latest/index.md` when using the Git worktree) and update the `redirect_to` parameter in the front matter to point to the new release (e.g., change `redirect_to: '/releases/1.3.0/'` to `redirect_to: '/releases/[major].[minor].[patch]/'`).

Commit and push to your fork:

```
git add .
git commit -m "Add documentation for [major].[minor].[patch]"
git push <your-fork> versioned-docs-[major].[minor].[patch]
```

Clean up the worktree:

```
cd ../../..
site/bin/remove-releases.sh
```

Then open a PR against the `versioned-docs` branch with your changes.

### Update the download links on the website
The final step is to update the "Download" page on Polaris website with links to the newly released artifacts.  Checkout the `main` branch locally.

```
git checkout -b main-site-download-links-[major].[minor].[patch] main
```

Create a new directory and file for the release under `site/content/downloads/[major].[minor].[patch]/index.md`. The file should contain the following information:

* Front matter with appropriate metadata (title, weight, etc.)
* A table with links to each of the artifacts, its PGP signature and associated checksum. All links in this section MUST point to `https://dlcdn.apache.org/` or `https://downloads.apache.org/`.
* The release date.
* A paragraph with the release notes.

Refer to the `README.md` file under `site/content/downloads/README.md` for a full description of the
downloads page structure and requirements when adding a new release.

Also edit `site/content/downloads/latest/index.md` and update the `redirect_to` parameter to point to
the new release (e.g., change `redirect_to: '/downloads/1.3.0/'` to `redirect_to: '/downloads/[major].[minor].[patch]/'`).

Finally, edit the file `site/hugo.yaml`.  Add a new bullet point under `active_releases` for the new
release; remove the oldest release from this list.

Also edit `site/static/.htaccess` and update the version in both `RewriteRule` lines for `releases/latest/` to point to the new release (e.g., change `1.3.0` to `[major].[minor].[patch]`):

```
RewriteRule ^releases/latest$ /releases/[major].[minor].[patch]/ [R=302,L]
RewriteRule ^releases/latest/(.*)$ /releases/[major].[minor].[patch]/$1 [R=302,L]
```

Finally, edit the `doap.rdf` file at the root of the repository (used by the ASF projects directory) and add a new
`<release>` entry for the new release, next to the existing one(s):

```xml
<release>
  <Version>
    <name>[major].[minor].[patch]</name>
    <created>[YYYY-MM-DD]</created>
    <revision>[major].[minor].[patch]</revision>
  </Version>
</release>
```

The `created` date is the release date (the same date used on the downloads page).

Then open a PR against the `main` branch with your changes.

### Update the dependency CVE assessments
The website publishes the project's assessment of CVEs that scanners flag in Polaris dependencies,
as VEX documents generated from the pages under `site/content/community/security-advisories/dependency-cves/` (see the
[CVE Status for Dependencies](../../security-advisories/dependency-cves/) page). Each page lists the releases that its
assessment applies to in its `versions` front matter field, and a release that is not listed has not
been assessed.

For each assessment that has `not_affected` as its state and lists the previous release, check
whether it also applies to the new release: the binary distribution of the new release must ship the
same flagged components (the `components` field of the page), and the reasoning on the page must
still hold. If it does, add the new release to `versions`. Otherwise, leave the release out, and
update the assessment or add a new page as needed.

If at least one assessment lists the new release, add the digests of the multi-platform image indexes
of the release's container images to `site/data/vex_images.yaml`. The images are published by the
release workflow, after the vote has passed:

```
skopeo inspect --raw docker://apache/polaris:[major].[minor].[patch] | sha256sum
skopeo inspect --raw docker://apache/polaris-admin-tool:[major].[minor].[patch] | sha256sum
```

Then update the version and timestamps of the VEX documents in `site/data/vex.yaml`. The site build
fails while this file is out of date:

```
site/bin/update-vex-metadata.sh
```

These changes can be part of the PR that updates the download links.
