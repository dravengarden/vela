---
description: Inputs, time ranges, filters, output, sources and exit codes of vela query, vela agg and vela tail.
---

# Query language

`vela query` finds records, `vela agg` counts them, and `vela tail` shows the newest ones. This
page specifies what they read, the filter language, their output and their exit codes.

```bash
vela query --data-dir /var/lib/vela --service api --level error --from 30m
vela query --data-dir /var/lib/vela --filter 'attributes.http.route =~ "^/v1/" and attributes.latency_ms > 500'
```

For joins, percentiles by group and anything with several steps, use [SQL](reference/sql.md).
To let Vela find common errors for you, use [`vela errors`](guides/errors.md).

## Selecting the input

`vela query` reads exactly one of the following, in this order of
precedence:

| Input | Flag | Notes |
| --- | --- | --- |
| Files | `--file FILE` (repeatable) | Read-only; `.zst` decompressed on the fly; `--map` for foreign JSON |
| Sources config | `--sources FILE` or `VELA_SOURCES` | Chain of sources, see [Sources](#sources) |
| Server data directory | `--data-dir DIR` | All services, or the one of `--service`. Overrides `VELA_SOURCES` and conflicts with explicit `--sources`, `--dir` or `--file` |
| Stream directory | `--dir DIR` | `log_fs` source; add `--journald-fallback` to fall back to journald |
| Discovered config | — | First of `$XDG_CONFIG_HOME/vela/sources.json`, `~/.config/vela/sources.json`, `/etc/vela/sources.json` |
| Default | — | journald (with `--service` as the unit) |

A `log_fs` path can be the data directory, its `logs` or one stream. An empty store is
`complete`. Symbolic links are skipped, and that and damaged streams make the answer
`partial`.

`vela agg`, `vela tail` and `vela stats` read one stream directory (`--dir`) and refuse a
directory that holds several.

## Time bounds

`--from` and `--to` are inclusive and accept:

- epoch milliseconds: `1796028773002`
- RFC 3339: `2026-11-30T10:00:00Z`, `2026-11-30T10:00:00.123+08:00`
- a duration before now: `500ms`, `30s`, `15m`, `6h`, `7d`

For `vela sql` and the other commands with these options the same forms work.

Bounds compare against each record's effective time
([OpenTelemetry mapping](otel-mapping.md#record-and-logrecord)).

## Simple filters

| Flag | Commands | Meaning |
| --- | --- | --- |
| `--level L` | query, agg | Minimum level: `trace`, `debug`, `info`, `warning`/`warn`, `error`/`err`, `critical`/`crit`/`fatal` |
| `--service S` | query, agg | Service equals `S`; a `.service` suffix is ignored on either side (`api` matches `api.service`) |
| `--code C` | query | `code` equals `C` (legacy row `code`, `legacy.code`, or `event_name`) |
| `--contains T` | query | Case-insensitive (ASCII) substring of the message, code, or any string field |
| `--where k=v` | query (repeatable) | Field `k` equals `v` (non-string values compare by their JSON text) |
| `--filter EXPR` | query, agg | Boolean expression, see below |

All given filters must match. Simple filters run before `--filter`.

## Filter expressions

```text
expr    := or
or      := and ( "or" and )*
and     := unary ( "and" unary )*
unary   := "not" unary | "(" expr ")" | "exists" path
         | path ["not"] "in" ( "(" literal ("," literal)* ")" | "[" literal ("," literal)* "]" )
         | path op literal
op      := "=" | "==" | "!=" | "<" | "<=" | ">" | ">=" | "=~" | "!~"
path    := body | msg | message
         | severity | level
         | service | code | id | trace_id | ts | time
         | attributes.<key> | attributes["<key>"]
         | fields.<key> | fields["<key>"]
         | resource.<key> | resource["<key>"]
         | scope.name | scope.version
         | <bare-name>
literal := "string" | 'string' | number | true | false | null | bare-word
```

Keywords (`and`, `or`, `not`, `exists`, `in`) are case-insensitive.

Equality and `in` predicates on `trace_id`, `span_id`, `code`/`event_name`,
`service`, and `level` lower bounds are eligible for pruning with
the filters of each block in the footer of `seg-<n>.col`, and raw-line byte
prefiltering. A recorded journal gap has
unknown bounds and remains visible even if every segment is skipped.

[Columnar segments](storage.md#columnar-segment-seg-ncol) are pruned in blocks
by all of these conditions and by time. A `--contains`
text narrows the search if it has at least three ASCII letters in a row.

### Paths

| Path | Value |
| --- | --- |
| `body`, `msg`, `message` | The message (string body, or the JSON text of a structured body) |
| `severity`, `level` | The level; compared by severity order |
| `service` | `service.name` of the record's resource |
| `code`, `id`, `trace_id` | As in [query projection](otel-mapping.md#query-projection) |
| `ts`, `time` | Effective time in epoch milliseconds |
| `attributes.<key>`, `fields.<key>` | One attribute. A dotted key is one flat key: `attributes.http.route` is the attribute `"http.route"` |
| `attributes["<key>"]` | Same, for keys with unusual characters |
| `resource.<key>` | A resource attribute other than `service.name`, e.g. `resource.host.name` |
| `scope.name`, `scope.version` | The instrumentation scope |
| `event_name`, `span_id`, any other bare name | The field of that name, e.g. `event_name = "db.timeout"` |

### Semantics

- A missing path makes every comparison and regex **false**; use `exists`
  or `not exists` to test presence.
- Numbers compare numerically, strings with strings (byte order), booleans
  with booleans, and `null` equals `null`. Comparing different kinds is
  false, except `!=`, which is true.
- `level`/`severity` compare against a level name: `level >= warning`.
- `=~` and `!~` take a string regex (Rust `regex` syntax, linear time,
  case-sensitive; use `(?i)` for case-insensitive). Non-string values are
  matched against their text form.
- Quoted literals are always strings. A bare word is a string unless it is
  `true`, `false`, `null`, or a number. A bare dotted word is one string
  (`event_name = db.timeout`).
- Limits: 4 KiB of expression text, 64 predicates, regexes up to 1 MiB
  compiled.

### Examples

```bash
vela query --dir ./logs/api --filter 'level >= warning and attributes.http.route =~ "^/v1/"'
vela query --dir ./logs/api --filter 'resource.deployment.environment.name = prod and not exists trace_id'
vela query --dir ./logs/api --filter 'event_name = "db.timeout" or (attributes.latency_ms > 500 and service = api)'
vela query --dir ./logs/api --filter 'scope.name = "api.http" and body =~ "(?i)timeout"'
vela agg   --dir ./logs/api --filter 'attributes["user.tier"] = premium' --group-by http.route
```

## Output limits

| Flag | Default | Effect |
| --- | --- | --- |
| `--limit N` | 200 | Keep the newest `N` matches |
| `--max-bytes N` | 262144 | Keep the newest matches whose serialized size fits |
| `--json` | off | Print the full result document |

Records are always returned oldest first. When a limit cuts the result,
`truncated` is `true`.

- Stream directories (`--dir`, `log_fs`) keep the **newest** matches; the
  scan visits files newest first and skips segments whose index shows they
  cannot hold a record newer than the oldest one already kept.
- Files (`--file`, `ndjson_file`) are read in order and reading **stops at
  the first** `--limit` matches. Narrow the window with `--from`/`--to` to
  reach later lines.
- When several sources answer (fan-out), the merged rows are cut to the
  newest `--limit`.

A command exits `3` if a limit cut the answer, also if the coverage is `complete`.

Without `--json`, records print one per line as
`<ts_ms> <level> <service> <code> <msg>` on stdout, and a summary line
`# coverage=<c> records=<n> truncated=<bool>` plus one `# <reason>` line per
reason on stderr.

## Foreign files and `--map`

`vela query --file` reads, line by line:

- Vela lines: legacy rows, `record`, and definition lines (so a store's
  `active-*.jsonl` or `seg-*.col` can be read directly);
- OTLP/JSON `ExportLogsServiceRequest` lines (Collector file exporter);
- any other JSON object, whose core fields are found by `--map` or by
  default keys:

| `--map` key | Default keys tried |
| --- | --- |
| `time` (or `ts`) | `ts_ms`, `time_unix_nano`, `observed_time_unix_nano`, `ts`, `time`, `timestamp`, `@timestamp`, `t` |
| `level` (or `severity`) | `level`, `severity_number`, `severity`, `lvl`, `severity_text` |
| `msg` (or `message`, `body`) | `msg`, `message`, `body`, `MESSAGE` |
| `service` | `service`, `service.name`, `app`, `logger`, `_SYSTEMD_UNIT` |
| `code` | `code`, `error_code`, `event_name` |

```bash
vela query --file app.ndjson --map time=ts,level=lvl,msg=message,service=app --level warning
vela query --file otel-export.json --filter 'resource.k8s.pod.name =~ "^api-"' --json
```

Lines longer than 16 MiB, lines that are not valid JSON, and OTLP records
the decoder rejects are skipped and make the result `partial`. OTLP records
without `timeUnixNano` or `observedTimeUnixNano` have time 0 here.

## Sources

A sources file selects and orders sources:

```json
{
  "version": 1,
  "sources": [
    {"name": "local", "kind": "log_fs", "priority": 0, "path": "/var/lib/myapp/logs"},
    {"name": "export", "kind": "ndjson_file", "priority": 5, "path": "/var/log/otel/logs.json", "map": {"time": "ts"}},
    {"name": "journal", "kind": "journald", "priority": 20, "unit": "myapp.service"}
  ]
}
```

| Kind | Required | Coverage it can report |
| --- | --- | --- |
| `log_fs` | `path` (server data directory, logs root or stream) | `complete` or `partial` |
| `ndjson_file` | `path`; optional `map` | `complete` or `partial` |
| `journald` | optional `unit` (else `--service`) | `unverified`, or `partial` when its row cap was hit |

Sources run in ascending `priority`. Unknown fields and retired source kinds
are rejected; validate a file with `vela validate --kind sources --file sources.json`.

`--mode fallback` (default) and `--mode fanout` are described in
[Architecture](architecture.md#read-path). Fan-out does not
deduplicate rows returned by more than one source.

## Result document

```json
{
  "coverage": "complete",
  "truncated": false,
  "bytes": 251,
  "sources_tried": [
    {"name": "local-fs", "kind": "log_fs", "status": "ok", "records": 1}
  ],
  "records": [
    {"ts_ms": 1796051941199, "level": "error", "service": "api", "code": "db.timeout",
     "msg": "upstream timeout",
     "fields": {"event_name": "db.timeout", "http.route": "/v1/items", "latency_ms": 120,
                "resource.deployment.environment.name": "prod", "scope.name": "api.http"}}
  ]
}
```

- `reasons` is omitted when empty.
- `sources_tried[].status` is `ok`, `unavailable` (missing directory, binary,
  or configuration), or `error`; failed attempts carry `error`.
- `bytes` is the serialized size of `records`.

## Coverage and exit codes

| Coverage | When | Exit |
| --- | --- | --- |
| `complete` | Local sources read everything in the window | `0`, or `3` if `truncated` |
| `unverified` | The answer came from `journald` | `3` |
| `partial` | Unreadable files, a window reaching into pruned data, a remote row cap, or a failed source in fan-out | `3` |
| `unavailable` | No source answered | `1` |

Other errors (invalid filter, unreadable configuration) exit `1`; invalid
command-line usage exits `2`.

Rules:

- **Fallback:** sources are asked in priority order and the first answer
  with records is used, with its own coverage. Failures before it are listed
  in `reasons` but do not lower coverage. An empty answer never wins over
  records (sources often hold different data, for example a remote log
  service followed by unrelated local stores). When every source is empty,
  coverage is the weakest of the sources that answered.
- **Fan-out:** coverage is the weakest member's; any failed member makes the
  result at least `partial`.
- `truncated` by `--limit` or `--max-bytes` alone does not lower the coverage
  of a local source: the newest records are complete. The exit code is `3`.

For an introduction, and how to use this in a script, read
[Coverage](concepts/coverage.md).

## `vela agg`

```text
vela agg --dir DIR [--group-by service,level] [--bucket 5m] [--metric-field F]
         [--from ...] [--to ...] [--level L] [--service S] [--filter EXPR] [--top 50] [--json]
```

- `--group-by` takes `level`, `service`, `code`, or any field name
  (`http.route`, `resource.host.name`); missing values are `-`. The path of a
  filter works too (`attributes.http.route`), and `field:<name>` takes a name
  as it is.
- `--bucket` adds a time bucket to each group.
- `--metric-field` reports `samples`, `min`, `max`, `avg`, `p50`, `p95`, and
  `p99` of a numeric field.
- `--top` keeps the largest groups by count.
- Output reports `scanned_records`, `matched_records`, `segments_scanned`,
  `segments_pruned`, `segments_unreadable`, `coverage`, `reasons`,
  `truncated`, and `dropped_group_records`. At most 1,024 distinct groups
  are admitted in scan order; existing groups continue accumulating.
  Groups omitted by this cap, unreadable files, and retention gaps
  produce partial coverage (exit 3). A top-only limit truncates output
  without degrading coverage, and exits 3, too.

With `--emit-metrics --out DIR --emitter ID`, `agg` writes metric interval
files instead of printing groups; see
[Turn logs into metrics](guides/metric-intervals.md) and
[Metric data points](otel-mapping.md#metric-data-points).

| Flag | Default | Meaning |
| --- | --- | --- |
| `--out DIR` | — | Metrics directory (must not be inside a log stream) |
| `--emitter ID` | — | `[A-Za-z0-9._-]{1,64}`; bound to the job definition and inputs |
| `--interval` | `60s` | Interval width, at least `10s` |
| `--metric-prefix` | `vela.logs` | Metric name prefix |
| `--max-points` | 2000 | Series per metric and interval, including the overflow series |
| `--from` / `--to` | — | Backfill these closed intervals instead of the recent window |

## `vela tail`

`vela tail --dir DIR [-n 50] [--json]` prints the newest `n` records of one
stream, oldest first. It applies no filters and reports no coverage.
