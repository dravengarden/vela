---
description: Every vela command in one place, with the options that many of them share.
---

# Commands

One table for each task. `vela <command> --help` lists all options of the version that you have
installed.

## Collect

| Command | Does |
| --- | --- |
| `vela serve --config vela.toml` | Receives OpenTelemetry data, stores it, removes old data, runs rules and sends alerts |
| `vela pull --config pull.toml` | Delivers the [systemd journal](../guides/journal.md) and [Prometheus endpoints](../guides/prometheus.md) to the server |
| `vela pull status --config pull.toml` | How far the journal is behind. Exits 1 if it is late, stopped or in a gap |
| `vela pull rebase --config pull.toml --source local` | Accepts a gap in the journal, and starts again from the oldest entry |

## Diagnose

| Command | Answers |
| --- | --- |
| `vela status` | Is each service healthy, and does its telemetry arrive? |
| `vela errors top`, `show`, `compare` | [Which errors](../guides/errors.md) are common, and which are new in a release? |
| `vela slow top`, `show` | Which operations are slow? |
| `vela compare --service S --release A --against B` | Did latency or errors change between two releases? |
| `vela trace <trace_id>` | What happened in one request, with its spans and logs in order? |

## Search and count

| Command | Does |
| --- | --- |
| `vela query` | Finds logs by [filters](../query-language.md) |
| `vela agg` | [Counts logs](../query-language.md#vela-agg) by fields and time |
| `vela tail --dir STREAM` | Prints the newest records of one stream |
| `vela records` | Records exactly as they are stored, in pages |
| `vela sql` | Runs [SQL](sql.md) over logs, spans and metrics |
| `vela metrics query` | Evaluates [PromQL](metric-queries.md) over raw metrics |
| `vela metrics schema`, `cardinality`, `targets`, `gaps` | Which metrics, series and scrapes there are |
| `vela schema` | Which fields the logs have, and what is known of [older data](views.md#history-in-vela-schema) |

## Plans

A plan is a computation in a file: fields, filters, groups and reductions. It has a schema and
fixed limits, and its answer says for each value how many records were used. Use it in
scripts and for what later becomes a rule. For a question that you ask once, SQL is easier.

```toml title="plan.toml"
version = 1
group_by = ["route"]

[fields]
route = { attr = "attributes.route", type = "string" }
ms = { attr = "attributes.duration_ms", type = "double", missing = "exclude", invalid = "exclude" }

[reduce]
requests = { op = "count" }
slowest = { op = "max", expr = "ms" }
```

| Command | Does |
| --- | --- |
| `vela plan check --file plan.toml` | Validates it |
| `vela plan explain --file plan.toml` | Shows what it would read and need |
| `vela plan run --file plan.toml --data-dir DIR --from 1h --json` | Runs it |

The fields are in [`plan-v1.json`](../../contracts/plan-v1.json), and the language of
expressions in [CEL v1](../../contracts/cel-v1.md).

## Rules and alerts

| Command | Does |
| --- | --- |
| `vela rule check --config vela.toml` | Validates the rules |
| `vela replay --config vela.toml --rule ID --since 24h` | Shows when a rule [would have fired](../guides/alerts.md#when-would-it-have-fired) |
| `vela webhook test --config vela.toml --sink NAME` | Sends a test event to a webhook |

## For agents and other programs

| Command | Does |
| --- | --- |
| `vela mcp --stdio` | [MCP server](../guides/connect-an-agent.md) with five tools that only read |
| `vela exec` | Answers one question in JSON, also [over SSH](../guides/remote-reads.md) |
| `vela inspect --operation JSON` | The same operations from a shell |
| `vela capabilities --json` | Functions and limits of this version |

## Maintain

| Command | Does |
| --- | --- |
| `vela config check --file vela.toml` | Validates the [configuration](configuration.md) |
| `vela validate --kind KIND --file FILE` | Validates a `sources` file, a `webhook-event` or a `legacy-row` |
| `vela stats --dir STREAM` | Size, age and policy of a stream |
| `vela maintain --dir STREAM` | [Applies limits](../guides/retention.md#streams-without-a-server) to a stream without a server |
| `vela maintain --dir STREAM --verify` | Reads every file in full, and [reports damage](../guides/troubleshooting.md#damaged-segments) |
| `vela maintain --force-compact --config vela.toml` | [Merges metric blocks](../guides/retention.md#merge-metric-blocks-now) of a stopped server |

## Options that many commands share

| Option | Meaning |
| --- | --- |
| `--data-dir DIR` | Data directory of the server |
| `--dir DIR` | One stream, such as `/var/lib/vela/logs/api`. For `vela metrics` the data directory |
| `--from`, `--to` | [Time range](../query-language.md#time-bounds): `30m`, `2026-11-30T10:00:00Z` or epoch milliseconds |
| `--service NAME` | One service |
| `--json` | The full answer as JSON |
| `--limit N` | At most this many rows |
| `--target NAME`, `--targets FILE` | Ask [another host](../guides/remote-reads.md) |
| `--profile`, `--max-threads`, ... | [Limits](../guides/limits.md#queries) of this command |

## Exit codes

| Code | Meaning |
| --- | --- |
| 0 | Complete |
| 1 | Error, or no source could be read |
| 2 | Wrong usage |
| 3 | Partial or unverified. For some commands also an answer that a limit cut |

[Coverage](../concepts/coverage.md) explains when an answer is complete.

## Environment

| Variable | Meaning |
| --- | --- |
| `VELA_CONFIG` | Path of `vela.toml` for `serve`, `config check` and `maintain` |
| `VELA_DATA_DIR` | Data directory for `vela sql` |
| `VELA_SOURCES` | [Sources file](../query-language.md#sources) for `vela query` |
