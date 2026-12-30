<!--
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Contributing to Apache Polaris

Thank you for considering contributing to Apache Polaris. Any contribution (code, test cases, documentation, use cases, ...) is valuable!

This documentation will help you get started. 

## Contribute bug reports and feature requests 

You can report an issue in the Polaris Catalog [issue tracker](https://github.com/apache/polaris/issues). 

### How to report a bug

Note: If you find a  **security vulnerability**, do _NOT_  open an issue. Please email security@apache.org instead.

When filing an [issue](https://github.com/apache/polaris/issues), make sure to answer these five questions:
1. What version of Apache Polaris are you using?
2. What operating system and processor architecture are you using?
3. What did you do?
4. What did you expect to see?
5. What did you see instead?

Troubleshooting questions should be posted on: 
* [Slack](https://join.slack.com/t/apache-polaris/shared_invite/zt-2y3l3r0fr-VtoW42ltir~nSzCYOrQgfw)
* [dev mailing list](mailto:dev@polaris.apache.org) (you can [subscribe](mailto:dev-subscribe@polaris.apache.org)) instead of the issue tracker. 

Maintainers and community members will answer your questions there or ask you to file an issue if you’ve encountered a bug.

### How to suggest a feature or enhancement

Apache Polaris aims to provide the Apache Iceberg community with new levels of choice, flexibility and control over their data, with full enterprise security and Apache Iceberg interoperability with Amazon Web Services (AWS), Confluent, Dremio, Google Cloud, Microsoft Azure, Salesforce and more.

If you're looking for a feature that doesn't exist in Apache Polaris, you're probably not alone. Others likely have similar needs. Please open a [GitHub Issue](https://github.com/apache/polaris/issues) describing the feature you'd like to see, why you need it, and how it should work.

When creating your feature request, document your requirements first. Please, try to not directly describe the solution.

## Before you begin contributing code 

### Review open issues and discuss your approach

If you want to dive into development yourself then you can check out existing open issues or requests for features that need to be implemented. Take ownership of an issue and try fix it. 

Before starting on a large code change, please describe the concept/design of what you plan to do on the issue/feature request you intend to address. If unsure if the design is good or will be accepted, discuss it with the community in the respective issue first, before you do too much active development. 

### Provide your changes in a Pull Request

The best way to provide changes is to fork Apache Polaris repository on GitHub and provide a Pull Request with your changes. To make it easy to apply your changes please use the following conventions:

#### Before opening a pull request

* Pull Requests should be based on the `main` branch.
* Create a branch that will house your change:
  ```bash
  git clone https://github.com/apache/polaris
  cd polaris
  git checkout main
  git pull
  git checkout -b my-branch
  ```
* Work on the changes of your pull requests locally.
* Recommended checks:
  ```bash
  # Ensure the code is properly formatted and compiles:
  ./gradlew format compileAll
  # Ensure the code is passing the checks (including formatting checks & tests):
  ./gradlew check
  ```
* You may want to push your changes to your personal Polaris fork. Git will emit a URL that you can use to create the Pull Request. Do not create the Pull Request yet.
  ```bash
  git push --set-upstream your-github-accout
  ```

#### Opening a Pull Request

* The Pull Request summary should provide a concise summary of the change, get inspired by [Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/).
* The Pull Request description should provide the background (rationale) of the change and describe the changes in way that someone who has no prior knowledge can understand the rationale of the change and the change itself.
* If there is a matching GitHub Issue, add a separate line at the end of the commit message of the issue that the PR fixes. Do not add the issue number into the subject.
  ```
  Fixes #123456
  ```
  If the PR does not fully fix the issue, use `Related to #123456` instead of `Fixes #123456`.

Tips:
* If the branch for your Pull Request contains only one (squashed) commit, GitHub will populate the PR summary and description from that single commit.
* When opening a PR consider whether the PR is "draft" or already "ready for review". "Draft" means work in progress, things will change, but comments are welcome. "Ready for review" means that the PR is requested to be merged as is (pending review feedback).

#### Working on a Pull Request

* Don't forget to periodically rebase your branch:
  ```bash
  git pull --rebase
  git push your-github-accout my-branch --force
  ```
* Test that your changes work by adapting or adding tests. Verify the build passes (see `README.md` for build instructions).
* If your Pull Request has conflicts with the `main` branch, please rebase and fix the conflicts.
* If your PR requires more work or time or bigger changes, please put the PR to "draft" state to indicate that it is not meant to be "thoroughly" reviewed at this point.

#### Closing a Pull Request

* Review time is limited. Committers may close a pull request without a detailed review, for example when the author cannot explain the change when asked or does not engage with review feedback (such as letting an agent answer without reviewing the answers), when the pull request is one of many similar ones that the author cannot follow through on (see the [Guidelines for AI-assisted Contributions](#guidelines-for-ai-assisted-contributions)), or when it skips a [design discussion](#review-open-issues-and-discuss-your-approach) that a large change needs.
* Committers may also close a technically correct pull request when the problem it solves does not justify the added code and its long-term maintenance. Discussing the problem in an issue or on the dev mailing list first helps to avoid that.
* When closing a pull request, leave a short comment with the reason. Not disclosing AI usage is not a reason to close a pull request. Anyone can ask to reconsider it on the pull request or on the dev mailing list.

#### Merging a Pull Request

* When a PR is about to be merged, cross-check the commit summary and message for the merged Git commit.
* Keep in mind that the Git commit subject and message is going to be read by other people, potentially even after years. The Git commit subject and message will appear "as is" in release notes.
* Make sure the subject and message are properly formatted and contains a concise description of the changes in way that someone who has no prior knowledge can understand the rationale of the change and the change itself. Remove information that's of no use for someone reading the Git commit log, for example single intermediate commit messages like `formatting` or `fix test`.
* If the pull request disclosed AI assistance, make sure the final commit message keeps the AI disclosure trailers (see [Disclosing AI usage](#disclosing-ai-usage)), grouped at the end of the message. Commit messages are concatenated by default when squashing, so remove duplicated trailers, but keep one for each distinct tool and model.

#### Guidelines for AI-assisted Contributions

Contributors may use a variety of tools when preparing changes to Polaris, including AI systems (e.g., large language models or code assistants). Contributors using such systems are expected to adhere to the following principles:

* Regardless of how a change is produced, the individual submitting the pull request is considered the author of the contribution and is fully responsible for it.
* The pull request author **must understand the implementation end-to-end** and be able to **explain and justify the design and code** during review.
* Tools, including AI systems, **are not** considered contributors. **Responsibility and authorship remain with the human** submitting the change.
* **Respect ASF policy**. Contributors are responsible for ensuring generated code can be contributed to Polaris under ASF license and [ASF Generative Tooling Guidance](https://www.apache.org/legal/generative-tooling.html).
* **Review before anything is published**. Do not let agents act publicly on your behalf, for example open, comment on, review or push to pull requests and issues, without reviewing and confirming what they publish. For example, do not assign issues to agents that open pull requests on their own. The rules for agents are in [AGENTS.md](https://github.com/apache/polaris/blob/main/AGENTS.md).
* **No bulk submissions**. Agents may search for and suggest issues, but you choose what to work on. Do not let agents go through open issues one after another, or produce pull requests, issues, comments or other public contributions in a loop or on a schedule. Pick issues you understand and can follow through on, including review feedback.

##### Disclosing AI usage

Disclosing significant AI assistance is **recommended**, not mandatory. "AI assistance" covers very different workflows, from accepting an IDE completion to generating whole changes, so use your judgment and share meaningful details with reviewers where helpful. As a rule of thumb, disclose when AI generated a meaningful part of the code, tests or documentation; routine assistance (e.g. a code completion, or polishing a commit message) does not need to be disclosed. If you combine several tools or do not know an exact model version, report what you know. What matters most is that you understand the change and can explain it: the pull request template has a checkbox that only the human author can tick to confirm this.

When disclosing, please do it in two places, so that it is visible both in the review and in the project history:

* **Commit messages**: commits prepared with significant AI assistance should include a trailer naming the tool and the model, each with its version. `Assisted-By` is the preferred trailer. There is no standard classification system for AI tools, so these values are free-form:

  ```
  Assisted-By: <Tool name> <Tool version> (<Model name> <Model version>)
  ```

  `Generated-By` (the trailer suggested by the ASF Generative Tooling Guidance) is also fine. Please avoid `Co-Authored-By` for AI tools: tools are not contributors, and that trailer is meant for people who can be contacted about the change. GitHub may also display it as a co-author, which can be confused with human co-authors. If a pull request already uses it, there is no need to rewrite history; committers may adjust it when merging.
* **Pull request description**: mention which tool(s) were used and, where possible, which parts of the change were AI-generated, rather than only stating that AI was used. Tick the corresponding checkbox in the pull request template.

Example of a pull request description:

```markdown
Fixes #1234

Bootstrap reported success even when the credentials file names no realms; it
now fails with an error. Added a unit test, and verified manually with a
bootstrap run on an empty credentials file.

The fix and the unit test were drafted with Claude Code 2.1 (Claude Opus 4.5);
I reviewed all of it.
```

Example of the matching commit message:

```
Fix bootstrap reporting success when no realms are given

Assisted-By: Claude Code 2.1 (Claude Opus 4.5)
```

## Java version requirements

The Apache Polaris build currently requires Java 21 or later. There are a few tools that help you running the right Java version:

* [SDKMAN!](https://sdkman.io/) follow the installation instructions, then run `sdk list java` to see the available distributions and versions, then run `sdk install java <identifier from list>` using the identifier for the distribution and version (>= 21) of your choice.
* [jenv](https://www.jenv.be/) If on a Mac you can use jenv to set the appropriate SDK.

## Code Contribution Guidelines

To ensure smooth collaboration and to maintain a high-quality codebase, please adhere to the following guidelines when make code contributions:

* Follow the existing code style and conventions used.
* Write clear, concise, and well-documented code. This includes providing inline comments when necessary.
* Keep your changes focused and granular. Separate unrelated changes into multiple pull requests.
* Write unit tests for your code changes, whenever applicable, and make sure the existing tests pass successfully.
* Make sure your code compiles without any errors or warnings.
* Avoid introducing unnecessary dependencies. If you need to include a new dependency, please justify it and discuss with the community first (using the dev mailing list).
* Be responsive and open to feedback during the code review process.
* Change of public interface (or more generally speaking Polaris extension point) should be discussed and approved on the dev mailing list.
  The discussion on the dev mailing list should happen before having a "ready-for-review" Pull Request.
* `git log` can help you find the original/relevant authors of the code you are modifying. If you need, feel free to tag the author in your Pull Request comment if you need assistance or review.
* Do not re-create a pull-request for the same change. Use one Pull Request related to the same change(s). The purpose here is to keep the history and all comments in the Pull Request.
* Consider open questions and concerns in all comments of your Pull Request, provide replies and resolve addressed comments, if those don't serve reference purposes. If a comment doesn't contain `nit`, `minor`, or `not a blocker` mention, please provide feedback to the comment before merging.
* Give time for review. For instance two working days is a good base to get first reviews and comments.
* If you have the feeling that the discussions in a Pull Request are not going to a consensus, feel free to bring the discussion on the dev mailing list.
