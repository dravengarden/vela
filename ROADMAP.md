# Vela roadmap

This is the public planning surface for Vela. It describes capability
boundaries, not delivery dates. A feature moves to **Available** only when its
contract, failure behaviour, and tests are documented. Every item is judged
against the [core principles](specs/decisions/adr-0011-core-principles.md),
with very-high-probability reliability and minimal application impact.

## Status definitions

| Status | Meaning |
| --- | --- |
| Available | Shipped with a documented contract and tests |
| Planned | Direction accepted; not yet implemented |
| Deferred | Intentionally outside the current product boundary |
| Non-goal | Will not be built; contradicts the core principles |

## Available

- Single-owner plain-file store with crash consistency at file granularity,
  background compression, and retention by age and bytes.
- `record` (OTel `LogRecord`) with per-file resource/scope definitions.
- `vela query` over stores, NDJSON/OTLP files, and `journald` with fallback
  and fan-out, `--filter` expressions, explicit coverage, and exit codes
  `0`/`3`/`1`.
- `vela agg` grouping with p50/p95/p99, and idempotent metric intervals via
  `--emit-metrics` read back by `vela metrics`.
- OTLP/HTTP collector for logs, metrics and traces including opt-in full
  traces. Use official OpenTelemetry SDKs.
- Opt-in signed webhook delivery (`[[remote.webhook]]`) with episode budgets.
- [Standalone Linux journal acquisition](docs/guides/journal.md)
  with grouped sync proof, explicit gap recovery and optional reader access.
- Columnar segments with filters, so that a query reads only the blocks that it
  needs. Bounded aggregation omits excess groups and reports partial coverage.
- Read-only SQL with `vela sql`, with [tables for evals](docs/concepts/evals.md) and
  statistics. The tables of agent contexts are experimental.
- [Views](docs/concepts/views.md) that keep numbers of logs and spans after the records
  are gone.
- `vela maintain --verify`, which reads every sealed segment and reports damage.
- GitHub Release binary archives and Nix flake for Linux x86_64/aarch64 and
  macOS Apple silicon.

## Planned

### Query performance

- Extend bounded parallel compute scans to additional query paths.
- **Newest-first early exit refinements** for `--limit N`, extending today's
  index-based segment skipping so scans stop as soon as no unscanned file can
  hold a newer match.
- Received-time range indexes for pruning.
- Dedicated filter flags (`--event`, `--trace-id`, `--attr`, `--resource`) as
  shorthands for `--filter` expressions.

### Aggregation and metrics

- Configurable lateness and interval-file retention for `--emit-metrics`.
- Views of raw metrics, and plans that use sums of numbers with fractions from views
  of logs and spans. These need an exact sum that does not depend on the order. SQL
  has these sums already.

### Sources

- A `composite` source kind (a fan-out group that behaves as one source) and
  optional `--dedupe`, including journald entry merging across sources.

### Fleet Hub

- **Cloudflare-native event Hub.** One outbound connection per host carries
  alert transitions and liveness to a Worker with one Durable Object per host.
  The Hub notifies, detects silent hosts and offers an authenticated query
  gateway that reads through each host. Raw data stays on the hosts.

### Store maintenance

- Renaming damaged segments with a `~` suffix (journald style), so that they are
  skipped without reading them again.
- Lower OS CPU and I/O priority for background compression.

## Deferred

- Archive backfill, full export, gRPC reception and additional acquisition
  adapters. Read-only sources remain independent of acquisition.
- **Multiple writers per stream.**
- **Windows** builds, and Intel macOS CLI builds.

## Non-goals

- Exactly-once delivery, a log storage write-ahead log, or `fsync` per record.
- Automatic repair of damaged files.
- Shipping raw logs, traces or metrics off the host.
