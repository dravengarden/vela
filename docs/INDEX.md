---
type: docs_index
description: Documentation of Vela, a local OpenTelemetry collector and command line that says what its answers are missing.
---

# Vela documentation

Vela keeps OpenTelemetry logs, metrics and traces on the machine that produced them, and answers
questions about them. It is one executable: `vela serve` collects, and all other commands read
the files, also when the collector is down. Every answer says what is missing.

New here? [Get started](getting-started.md) takes five minutes.

## Get started

- [Get started](getting-started.md) — Install Vela, store a first record and read an answer.
- [Install](install.md) — Nix, Cargo or an archive, and which version has which feature.
- [Connect an application](integration.md) — Python, Node.js, Go and Rust with OpenTelemetry SDKs.
- [Compare two versions of an agent](tutorials/compare-agent-variants.md) — Tutorial: record trials, judge them, compare, and find out why one failed.

## Guides

- [Find and compare errors](guides/errors.md) — The most common errors, and those that are new in a release.
- [Keep numbers longer than records](guides/views.md) — Views: a year of counts and percentiles without a year of logs.
- [See what an agent sent to its model](guides/agent-contexts.md) — The messages of each request, and what an edit removed.
- [Connect an agent](guides/connect-an-agent.md) — MCP, the command line and a skill, all of them only reading.
- [Send alerts](guides/alerts.md) — Signed webhooks for severe logs and for rules over metrics.
- [Set how long data is kept](guides/retention.md) — Age and size for all streams or one, and streams that stay for good.
- [Limit memory, CPU, disk and network](guides/limits.md) — What the server and each query may take from the host.
- [Collect the systemd journal](guides/journal.md) — With proof that nothing was skipped.
- [Collect Prometheus metrics](guides/prometheus.md) — Scrape endpoints without an SDK.
- [Turn logs into metrics](guides/metric-intervals.md) — Count logs in fixed intervals with `vela agg`.
- [Read from other processes and hosts](guides/remote-reads.md) — Queries over SSH or a local socket, with a policy.
- [Fix problems](guides/troubleshooting.md) — Incomplete answers, full disks, damaged or old stores.

## Concepts

- [Coverage](concepts/coverage.md) — How an answer says what it could not see.
- [Architecture](architecture.md) — The parts, and the way of data through them.
- [Views](concepts/views.md) — What stays when the records are gone.
- [Evals](concepts/evals.md) — Trials, steps, judgements and graders.
- [Guarantees](product-contract.md) — What Vela promises, and what it does not.

## Reference

- [Commands](reference/commands.md) — Every command, shared options and exit codes.
- [Configuration](reference/configuration.md) — Every field of `vela.toml`.
- [Query language](query-language.md) — Inputs, filters, output and sources of `vela query`.
- [SQL](reference/sql.md) — Tables, dialect, functions and limits of `vela sql`.
- [Views](reference/views.md) — Fields, columns, limits and errors of `[[views]]`.
- [Trials, steps and judgements](reference/evals.md) — Columns, and the attributes that fill them.
- [Statistics functions](reference/statistics.md) — Confidence intervals, and `path_diff`.
- [Metric queries](reference/metric-queries.md) — The PromQL subset.
- [OpenTelemetry mapping](otel-mapping.md) — How each field of OpenTelemetry is stored.
- [Storage format](storage.md) — Every file in a data directory.

## Project

- [Changelog](../CHANGELOG.md) — What changed in each release, and what is not released yet.
- [Roadmap](../ROADMAP.md) — What is available, planned and out of scope.
- [Security](../SECURITY.md) — Threat model, and how to report a problem.
- [Contributing](../CONTRIBUTING.md) — Build, test and propose a change.
- [Releasing](releasing.md) — How a release is built and published.

## Design history

These records say why something was built as it is. They are not updated. Where they differ from the
pages above, the pages above are right.

- [Storage and query in columns](design/sota-storage-query.md) — Columnar segments, parallel queries and limits for each stream.
- [OpenTelemetry collector](design/otel-blackbox.md) — Why 0.3.0 moved to the official SDKs.
- [Metric sizing run](design/metric-sizing.md) — Disk, memory and latency for 30 days of metrics on one host.
- [Overview of 0.2](design/overview.md) — Goals of the first public design.
- [Storage of 0.2](design/storage.md) — Why plain files, and who owns them.
- [Data model of 0.2](design/data-model.md) — Records, metrics and legacy rows.
- [Query of 0.2](design/query.md) — Filters, aggregation and performance.
- [Release of 0.2](design/release.md) — Packages and distribution.

## In the repository

- [README](../README.md) — Overview.
- [Specifications](../specs/README.md) — The binding rules, each with the tests that check it.
- [OpenAPI](../spec/openapi.yaml) — The HTTP interface and the webhook.
- [Agent skill](../skills/vela/SKILL.md) — Teaches a coding agent to use Vela, with its [JSON output](../skills/vela/references/output.md).
- [Rules for coding agents](../AGENTS.md) — For work on Vela itself.
- [Soak benchmark](../bench/soak/README.md) — Idle reads and restarts on a store with old data.
- [Comparison benchmark](../bench/sota/README.md) — Size, ingest and queries against other systems.
- [Edge bridge](../edge/cloudflare/README.md) — TypeScript bridge to the `wasm32` module.
