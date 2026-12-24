---
description: Describes the Vela collector, local storage, remote delivery, and offline read paths.
---

# Architecture

Vela is one executable with two sides that share nothing but files. `vela serve` receives
telemetry and writes it. All other commands read the files. This page shows the parts and the way
that data takes through them.

## Components

```mermaid
flowchart LR
    Apps["Any App (Official OTel SDKs)"] -->|"OTLP/HTTP (Protobuf/JSON)
127.0.0.1:4318 or Unix socket"| S["vela serve"]
    E["Prometheus or OpenMetrics endpoint"] --> P
    J["journalctl"] --> P["vela pull (Linux)"]
    P -->|"Unix OTLP and sync polling"| S
    S --> FS[("vela-observability-fs
logs/<svc>/, traces/<svc>/, metrics/, raw-metrics-v1/")]
    S -.->|"Isolated Bounded Queues"| R["RemotePipeline (remote.webhook)"]
    FS --> Q["vela query / trace / agg / metrics"]
    EXT["journald / NDJSON files"] --> Q
    R -->|"webhook (signed L3, <=4 KiB)"| WH["Alert Router / Webhook"]
```

| Crate | Role |
| --- | --- |
| `vela-observability-core` | OTel `LogRecord`, `Attr`, `Filter`, histograms, `QueryResult`/`Coverage`, `EpisodeBudget`, `redact`, OpenAPI `WebhookEvent`/`EvidenceRef`. Compiles to `wasm32`. |
| `vela-observability-compute` | Bounded row and metric plans, evaluation clocks, coverage and episode state |
| `vela-observability-cel` | Typed CEL expressions for rows and decisions |
| `vela-observability-promql` | Strict PromQL subset compiled to MetricPlanV1 |
| `vela-observability-otlp` | Zero-macro OTLP v1 Protobuf and JSON codecs for logs, metrics, and traces. |
| `vela-observability-fs` | Single-owner plain-file store (`active-<n>.jsonl`, `seg-<n>.col`, `.idx.json`), columnar segments, retention, query/agg scans, metric intervals and raw sample storage. |
| `vela-observability-sources` | Multi-source fallback and fan-out (`log_fs`, `ndjson_file`, `journald`). |
| `vela-observability-query` | Shared diagnostic query engine, target resolver, `vela exec`, and deterministic federation merge. |
| `vela-observability-mcp` | Read-only 5-tool stdio MCP server (`vela mcp --stdio`). |
| `vela-observability-wasm` | Zero-dependency `wasm32` bridge over `vela-observability-core`. |
| `vela-observability-server` | `vela.toml` validation (`config check`), HMAC-SHA256 webhook signing/verification, per-service `StreamManager`, OTLP/HTTP loopback/Unix-socket server, and `remote.webhook` pipeline. |
| `vela-observability-sql` | `vela sql`: tables, functions and limits on top of Apache DataFusion |
| `vela-observability` | The `vela` binary. |

## Write path

1. Applications instrument with official OpenTelemetry SDKs (or native
   `tracing` / `slog` / `logging` bridges) and export OTLP/HTTP Protobuf or
   JSON (optionally gzipped) to local loopback (`127.0.0.1:4318`) or a Unix
   domain socket (`/run/vela/otlp.sock`).
2. `vela serve` enforces `server.max_request_bytes`, decodes the batch, and
   routes logs/traces by sanitized `service.name` (capped at `max_streams`,
   overflow `_other`) into per-service `vela-observability-fs` `AsyncLogWriter`s.
3. Traces obey `signals.traces.mode` (`off` by default, `errors_slow`,
   `summary`, or `full`). Metric acceptance waits for durable WAL
   prefix publication under `<data_dir>/raw-metrics-v1/`. The independent
   compute worker evaluates raw queries on aligned clocks, including silence.
4. Local `vela-observability-fs` writers append batches, group syncs on a timer and at rotation, compress cold
   segments with rate-limited zstd, and enforce both per-stream and
   `storage.global_max_bytes` caps.
5. Optional [`[limits]`](guides/limits.md) bound
   threads, memory, connections and rates. A request is refused as a whole before
   step 4, and background work waits before that happens.

The [standalone pull process](guides/journal.md)
holds its own checkpoints and only needs journal permissions for journal acquisition. Only serve writes the
stream. A log append receipt identifies the stream, writer epoch,
generation and exclusive end byte. Pull waits for a covering watermark
on that same stream and epoch before retiring the group.

## Remote alerts

Remote delivery is disabled by default and strictly decoupled from local disk
writes:

- Every configured `[[remote.webhook]]` sink owns an independent bounded queue
  and worker thread.
- `webhook` filters direct log alerts by `min_severity` (default `fatal`) and
  delivers live rule transitions (`Firing`/`Resolved`), redacts secrets, caps
  payloads to `<= 4096` bytes, enforces `EpisodeBudget` deduplication,
  attaches `evidence_ref`, and signs every request with HMAC-SHA256
  (`X-Vela-Delivery-Id`, `X-Vela-Timestamp`, `X-Vela-Signature`) per
  [`spec/openapi.yaml`](../spec/openapi.yaml).
- Self-observability counters (`sent`, `retried`, `dropped`, `backlog`,
  `last_error`, `actual_retention_hours`, `total_bytes`) are exposed on
  `GET /stats`.

## Read path

Every command that reads opens the files directly, without a lock and without
`vela serve`. If the server crashed, you can still ask why.

A command reads one or more *sources*: a data directory, a stream, files of NDJSON or OTLP, or
the systemd journal. With several, there are two modes:

- **Fallback** asks them in order, and takes the first answer that has records.
- **Fan-out** asks all, and puts the answers together in the order of time. It does not remove
  records that two sources have.

In both modes the answer says which sources replied, and how complete it is. See
[Sources](query-language.md#sources) and [Coverage](concepts/coverage.md).

## Where things are stored

| Below the data directory | Holds |
| --- | --- |
| `logs/<service>/`, `traces/<service>/` | One stream for each service: files, their limits, and a lock |
| `logs/<service>/views/` | The [views](concepts/views.md) of the stream |
| `raw-metrics-v1/` | Samples of metrics, in blocks |

[Storage format](storage.md) describes every file.
