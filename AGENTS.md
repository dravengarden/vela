# AGENTS.md — Vela

Operating rules for coding agents and humans working in this repository.

## Project at a glance

- **What:** a single-binary Rust local OpenTelemetry blackbox (`vela serve`)
  and zero-SPOF diagnostic CLI (`vela query`, `vela trace`, `vela agg`,
  `vela metrics`, `vela tail`, `vela stats`, `vela config check`,
  `vela webhook test`).
- **No proprietary client SDKs:** Applications integrate with official
  OpenTelemetry SDKs over standard OTLP/HTTP. Vela's own HTTP and outbound
  webhook contracts live in [`spec/openapi.yaml`](spec/openapi.yaml) with
  deterministic test vectors in [`spec/vectors/`](spec/vectors/). Integration
  guidance lives in [`docs/integration.md`](docs/integration.md),
  [`examples/`](examples/), and [`skills/vela/SKILL.md`](skills/vela/SKILL.md).
- **Crate layout:**

  | Directory | Contents |
  | --- | --- |
  | `rust/crates/vela-core` | OTel `LogRecord`, `Attr`, `Filter`, metrics/histograms, `QueryResult`/`Coverage`, `EpisodeBudget`, `redact`, OpenAPI `WebhookEvent`/`EvidenceRef` (WASM-compatible) |
  | `rust/crates/vela-compute` | Bounded row and metric plans, evaluation clocks, coverage and episode state |
  | `rust/crates/vela-cel` | Typed CEL expressions for rows and decisions |
  | `rust/crates/vela-promql` | Strict PromQL subset compiled to MetricPlanV1 |
  | `rust/crates/vela-otlp` | Zero-macro OTLP v1 Protobuf (`prost::encoding`) & JSON codecs for logs, metrics, and traces |
  | `rust/crates/vela-fs` | Single-owner plain-file store (`active-<n>.jsonl`, `seg-<n>.col`, `.idx.json`, `pruned.json`), columnar `VLC1` segments, retention, query/agg scans, intervals and raw metric WAL, blocks and manifests |
  | `rust/crates/vela-sources` | `log_fs`, `ndjson_file`, and `journald` local sources; fallback and fan-out |
  | `rust/crates/vela-query` | Shared diagnostic query engine, target resolver, `vela exec`, and federation merge |
  | `rust/crates/vela-mcp` | Read-only 5-tool stdio MCP server (`vela mcp --stdio`) |
  | `rust/crates/vela-wasm` | Zero-dependency `wasm32` bridge over `vela-core` |
  | `rust/crates/vela-server` | Strict `vela.toml` parser & `config check`, HMAC-SHA256 webhook signing/verification, multi-service `StreamManager`, OTLP/HTTP server (`vela serve`), and decoupled `remote.webhook` pipeline |
  | `rust/crates/vela-cli` | The `vela` binary |
  | `spec/` | `openapi.yaml` (OpenAPI 3.1) and deterministic `vectors/` |
  | `examples/` | Reference `vela.toml` and 20-line official OTel SDK recipes |
  | `skills/vela/` | Agent skill for integrating with Vela and diagnosing production systems |

## Core principles

[ADR 0011](specs/decisions/adr-0011-core-principles.md) decides design
questions. Vela exists to let an AI analyse as far as it is able to. The AI
is always the first user, before human readers. Do not
carry over limits from software designed for humans. In this order:

1. **Answers an agent can rely on.** Judge query features by how often an agent
   gets a correct answer. The query layer may be complex inside.
2. **The API says what to compute, never how.** Plans do not name files, views
   or indexes.
3. **General operations before special features.** A domain command is a plan
   that is already written.
4. **Storage stays, until a change is worth it.** Change it for a large, measured
   gain, and migrate the data with it. Compatibility is not a goal.

## Living specifications

- Use [specs/README.md](specs/README.md) for durable architecture, domain
  contracts, and ADRs. Migrate progressively from verified source and tests;
  distinguish documentation drift, intentional trade-offs, and suspected bugs
  rather than turning accidental behavior into a requirement.
- Keep operational guidance in [docs/INDEX.md](docs/INDEX.md) and the HTTP
  contract and vectors in `spec/`. Run `just check-spec` for both the OpenAPI
  contract check and the strict Vasco documentation/specification gate.

## Invariants

- **100% OTLP/HTTP compatibility:** Never add proprietary client logging SDKs
  or child-process ingest wrappers in other languages.
- **One owner per stream, zero-SPOF reads:** Only `vela serve` (or explicit
  `vela maintain`) holds `owner.lock`. Query/trace/agg/metrics never
  take locks and never require `vela serve` to be alive.
- **Cost & isolation:** Remote webhook sinks default to disabled, require
  error/fatal severity floors (or live rule transitions), cap webhooks at 4 KiB,
  and run on isolated bounded queues that never block local storage or OTLP
  ingress.
- **Honest results:** Every query and trace result carries `coverage`,
  `reasons`, and `sources_tried`. Exit codes: `0` complete, `3` partial or
  unverified, `1` unavailable/error, `2` usage.
- **No duplicate crate versions:** `cargo deny` enforces
  `multiple-versions = "deny"`. The only exceptions are the second versions
  that DataFusion forces: exact-version `skip` entries with a reason in
  `deny.toml`. For any other crate, align versions instead of adding a skip.
- **No private information:** Public repository — never commit private
  hostnames, internal domains, personal paths, or credentials. Verify with
  `just release-tooling-check`.

## Quality gates

```bash
nix develop -c just check
nix develop -c just release-tooling-check
```
