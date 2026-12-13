# Trino agent guidance

For other topics not covered here (Web UI build, release process, IDE setup rationale),
see [`.github/DEVELOPMENT.md`](.github/DEVELOPMENT.md).

## Building

Build, test and pre-PR check commands are in the [Building](.github/DEVELOPMENT.md#building)
section of `DEVELOPMENT.md`.

## Code style

Before writing Java code, read the [Code Style](.github/DEVELOPMENT.md#code-style) section of
`DEVELOPMENT.md`. Before adding or changing configuration or session properties, read its
[Configuration and session properties](.github/DEVELOPMENT.md#configuration-and-session-properties)
section.

## Java formatting

Run `mvnd airstyle:format` after Java edits — the `airstyle-maven-plugin` (`io.airlift:airstyle-maven-plugin`)
applies the canonical Airstyle scheme, which is what CI checks. Scope a single file with
`mvnd -pl <module> airstyle:format -Dincludes=**/FileName.java`, and use `airstyle:check` to verify
without rewriting.

## Product tests

Write unit or in-JVM integration tests (`DistributedQueryRunner`, including with Testcontainers) in the
relevant module by default — do not add product tests in `testing/trino-product-tests` for SQL
semantics, type mappings, planner/optimizer behavior, error handling, or connector logic that does not
require the packaged Trino distribution or cross-engine interoperability.

Product tests are only for verifying the packaged Trino server and client artifacts (plugin classloader
isolation, shipped dependencies and native libraries, cross-plugin conflicts, packaged CLI/JDBC jars)
and interoperability with hosted or multi-service external environments (such as Databricks, cloud
storage, Kerberos, or cross-engine Hive/Spark stacks). When the point of a test is data or metadata
produced by another engine (e.g., Hive, Spark, Databricks), that engine must produce it. Keep product
tests to minimal smoke tests; see
[`testing/trino-product-tests/DEVELOPER_GUIDE.md`](testing/trino-product-tests/DEVELOPER_GUIDE.md#when-to-write-a-product-test).

## Commits and pull requests

Pull request descriptions use [`.github/pull_request_template.md`](.github/pull_request_template.md).

CI enforces these rules, so check them before pushing:

- Commit messages: the [check-commit-messages policy](https://github.com/airlift/github-actions/tree/main/check-commit-messages#policy),
  run by the `check-commit-messages` job in [`.github/workflows/ci.yml`](.github/workflows/ci.yml).
- Commit structure: the `check-commits-dispatcher` and `check-commit` jobs in the same file.
- Pull request description: [`.github/workflows/pr-description-check.yml`](.github/workflows/pr-description-check.yml).
