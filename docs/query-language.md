---
description: Explains query inputs, filters, source selection, coverage, and diagnostic command output.
---

# Query language and query contract

This document specifies how `vela query`, Use `vela query --data-dir ./data --service api --json` to select a service
or omit `--service` for all services. A single `log_fs` path can point to
`./data`, `./data/logs` or one stream. Empty collections are complete.
Skipped symlinks and damaged streams produce partial coverage.

For full scans use `vela schema --data-dir ./data --json` or
`vela plan run --file plan.toml --data-dir ./data --json`. These share
compute limits across streams and avoid the source-chain sample cap.

`vela agg`, `vela tail`, and
`vela metrics` select records, which sources they read, and how they report
coverage and exit codes. `vela <command> --help` is the authoritative flag
list; this document must match it.

## Selecting the input

`vela query` reads exactly one of the following, in this order of
precedence:

| Input | Flag | Notes |
| --- | --- | --- |
| Files | `--file FILE` (repeatable) | Read-only; `.zst` decompressed on the fly; `--map` for foreign JSON |
| Sources config | `--sources FILE` or `VELA_SOURCES` | Chain of sources, see [Sources](#sources) |
| Server data directory | `--data-dir DIR` | Discover `logs/<service>/` across services. Overrides `VELA_SOURCES` and conflicts with explicit `--sources`, `--dir` or `--file` |
| Stream directory | `--dir DIR` | `log_fs` source; add `--journald-fallback` to fall back to journald |
| Discovered config | — | First of `$XDG_CONFIG_HOME/vela/sources.json`, `~/.config/vela/sources.json`, `/etc/vela/sources.json` |
| Default | — | journald (with `--service` as the unit) |

`vela agg`, `vela tail`, and `vela stats` read one stream directory
(`--dir`) and refuse a directory that holds
several. `vela metrics` reads a metrics directory written
by `vela agg --emit-metrics`.

## Time bounds

`--from` and `--to` are inclusive and accept:

- epoch milliseconds: `1796028773002`
- RFC 3339: `2026-11-30T10:00:00Z`, `2026-11-30T10:00:00.123+08:00`
- a duration before now: `500ms`, `30s`, `15m`, `6h`, `7d`

Bounds compare against each record's effective time
([otel-mapping.md](otel-mapping.md#record-and-logrecord)).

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
[architecture.md](architecture.md#read-path-zero-spof). Fan-out does not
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
| `complete` | Local sources read everything in the window | `0` |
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
  of a local source: the newest records are complete.

Scripts should branch on the exit code first and on `coverage` and `reasons`
second:

```bash
vela query --sources sources.json --level error --from 30m --json > out.json
case $? in
  0) echo "complete" ;;
  3) jq -r '.coverage, .reasons[]?' out.json ;;   # usable, but not proven complete
  *) echo "no answer" >&2 ;;
esac
```

## `vela agg`

```bash
vela agg --dir DIR [--group-by service,level] [--bucket 5m] [--metric-field F]
         [--from ...] [--to ...] [--level L] [--service S] [--filter EXPR] [--top 50] [--json]
```

- `--group-by` takes `level`, `service`, `code`, or any field name
  (`http.route`, `resource.host.name`, `field:<name>`); missing values are
  `-`.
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
  without degrading coverage.

With `--emit-metrics --out DIR --emitter ID`, `agg` writes metric interval
files instead of printing groups; see
[runbook.md](runbook.md#metric-intervals) and
[otel-mapping.md](otel-mapping.md#metric-data-points).

| Flag | Default | Meaning |
| --- | --- | --- |
| `--out DIR` | — | Metrics directory (must not be inside a log stream) |
| `--emitter ID` | — | `[A-Za-z0-9._-]{1,64}`; bound to the job definition and inputs |
| `--interval` | `60s` | Interval width, at least `10s` |
| `--metric-prefix` | `vela.logs` | Metric name prefix |
| `--max-points` | 2000 | Series per metric and interval, including the overflow series |
| `--from` / `--to` | — | Backfill these closed intervals instead of the recent window |

## `vela metrics`

```bash
vela metrics --dir METRICS_DIR [--emitter ID] [--name METRIC]... [--from 1h] [--to ...] [--combine-emitters] [--json]
```

Reports, for every series, the summed value or merged histogram over the
window, plus `intervals_complete` and the list of `intervals_incomplete`
(`partial`, `stale`, or `missing` with a reason). `coverage` is `complete`
only when every interval of every selected emitter is complete; otherwise
`partial` and exit `3`.

## `vela tail`

`vela tail --dir DIR [-n 50] [--json]` prints the newest `n` records of one
stream, oldest first. It applies no filters and reports no coverage.

## Raw metric queries

Use the data root for raw queries. Omit `--from` for an instant result.
A range includes both endpoints when the final step lands on `--to`.
The five-minute default lookback can be shortened with `--lookback`.

```bash
vela metrics schema --dir /var/lib/vela --from 5m --json
vela metrics cardinality --dir /var/lib/vela --from 5m --limit 20 --json
vela metrics targets --dir /var/lib/vela --from 5m --json
vela metrics gaps --dir /var/lib/vela --from 5m --json
vela metrics query --expr 'sum by (target_id) (rate(requests_total[1m]))' --check
vela metrics query --dir /var/lib/vela --expr 'rate(requests_total[1m])' --from 5m --step 15s --explain
vela metrics query --dir /var/lib/vela --expr 'rate(requests_total[1m])' --from 5m --step 15s --json
```

Use `--file` for a JSON or TOML [MetricPlanV1](../contracts/metric-plan-v1.json).
`vela capabilities` lists supported functions and limits. The evaluator
uses the last write at a timestamp, left-open range windows and epoch-aligned
subqueries. For counters it includes a bounded predecessor, counts observed
increments across resets and divides by actual elapsed seconds for `rate`.
A move from 10 at second 9 to 16 at second 12 over (10,15] gives increase
6 and rate 2/s. There is no endpoint extrapolation. Check step coverage
and reasons, especially before interpreting `absent` or `unless`. Query
results include labels that diagnostics hide. Treat them as local evidence.

## Read-only SQL (`vela sql`)

```bash
vela sql --schema
vela sql "SELECT service, level, count(*) AS n FROM logs GROUP BY 1, 2" --data-dir /var/lib/vela --from 1h --objects
vela sql "SELECT name, avg(score_value) AS avg_score FROM annotations GROUP BY name" --data-dir /var/lib/vela --objects
vela sql "SELECT s.resource ->> 'host.name' AS host, avg(m.value) AS avg_value FROM metrics AS m JOIN metric_series AS s USING (series_id) WHERE m.name = 'system.cpu.utilization' GROUP BY 1" --data-dir /var/lib/vela --from 1h --json
```

`vela sql` runs one `SELECT` in the SQL of Apache DataFusion. It reads the files of the
store directly, takes no lock and writes nothing to disk. `--schema` prints all
columns with comments.

| Table or view | Rows |
| --- | --- |
| `logs` | Log records |
| `spans` | Spans |
| `metric_series` | Series of raw metrics, with `labels`, `resource` and `scope` |
| `metrics` | Samples of raw metrics; join `metric_series` with `USING (series_id)` |
| `samples` | Samples with the one before each: the input of `counter_rate` and `histogram_quantile`. See [Rates and quantiles](#rates-and-quantiles) |
| `annotations` | Judgements: logs with the event name `gen_ai.evaluation.result` |
| `view_<name>` | Numbers of logs and spans that the server keeps longer than the records. See [Older than the records](#older-than-the-records) |
| `trials`, `steps` | Runs, and what happened in them. See [Compare runs](#compare-runs) |
| `requests`, `context`, `messages`, `transcript` | Model requests of agents, and the messages in each. Experimental. See [Agent contexts](#agent-contexts) |

A `series_id` is valid within one query only. Of several records with the same
`vela.key`, only the latest is there. Secrets are redacted before SQL sees a
record. `--dir` reads single log streams; the answer to a
query on `spans` or the metric tables then has the coverage `unavailable`.

### SQL dialect

The dialect is [Apache DataFusion 56 SQL](https://datafusion.apache.org/user-guide/sql/)
with its functions and those of
[`datafusion-functions-json`](https://github.com/datafusion-contrib/datafusion-functions-json).
`SHOW TABLES`, `DESCRIBE logs`, `SHOW FUNCTIONS LIKE 'date%'` and `EXPLAIN [ANALYZE]` work
too. These points differ from PostgreSQL or are easy to get wrong:

| To do this | Write | Note |
| --- | --- | --- |
| Read a key | `attributes ->> 'task.id'` | Dots belong to the key. A missing key gives `NULL` |
| Read a nested key | `attributes -> 'otel.span' ->> 'kind'` | `->` is for a further step, and keeps the type in the output |
| Compute with a value | `(attributes ->> 'attempt')::BIGINT` | `->>` gives text. `json_get_int(attributes, 'attempt')` also works, and `TRY_CAST` gives `NULL` where a cast fails |
| Join text | `'x' \|\| (attributes ->> 'task.id')` | Without the parentheses the query is refused |
| A row for each element | `unnest(json_get_array(attributes, 'tags'))` | Elements are JSON, so text has quotes: `json_as_text(element)` removes them |
| Regular expression | `body ~ 'time(d )?out'` | `~*` ignores case. No look-around and no `REGEXP` |
| Divide | `7 / 2.0` | `7 / 2` is `3` |
| Count a condition | `count(*) FILTER (WHERE status = 'error')` | `sum` and `avg` need `(status = 'error')::INT` |
| Percentile | `percentile_cont(duration_ms, 0.95)` | `approx_percentile_cont` needs less memory |
| Time | `to_timestamp_millis(ts_ms) > now() - INTERVAL '1 hour'` | `ts_ms` is a number and does not compare with a timestamp |
| Time buckets | `date_bin(INTERVAL '5 minutes', to_timestamp_millis(ts_ms))` | Or `date_trunc('hour', ...)` |

- Text is in single quotes. Double quotes are for names: `variant = "new"` looks for
  a column `new`.
- Give computed columns a name with `AS`. Two columns with the same name are refused
  with `--objects`.
- `attributes ->> 'attempt' > '10'` compares text and is true for `'9'`. Without the
  quotes, `> 10` compares numbers, and the query fails if a value is not a number.

- Also there: window functions, `WITH RECURSIVE`, `QUALIFY`, `DISTINCT ON`,
  `GROUP BY ROLLUP (...)`, `SELECT * EXCLUDE (...)` and `ASOF JOIN` with
  `MATCH_CONDITION`.
- Clauses that the engine would read but not carry out are refused, and most messages
  name what to write instead. Examples are `TABLESAMPLE`, `WITH ROLLUP`, `PREWHERE`,
  `FETCH FIRST` and `FOR UPDATE`.
- To take a sample of whole runs, write
  `WHERE trace_id IN (SELECT trace_id FROM trials ORDER BY random() LIMIT 100)`.
- `--schema` has all columns with comments.

### Rates and quantiles

```bash
vela sql "SELECT date_bin(INTERVAL '5 minutes', to_timestamp_millis(ts_ms)) AS t, counter_rate(sample, before) ->> 'rate' AS per_second FROM samples WHERE name = 'http.requests' GROUP BY t ORDER BY t"
vela sql "SELECT service, histogram_quantile(0.95, sample, before) ->> 'value' AS p95 FROM samples WHERE name = 'http.duration' GROUP BY service"
```

Both functions correct resets for each series and then add up the series of a group.
They take cumulative and delta series and return a JSON object:

| Function | Fields |
| --- | --- |
| `counter_rate(sample, before)` | `increase`, `rate` (per second) |
| `histogram_quantile(q, sample, before)` | `value`, `count`, `sum` |
| Both | `series`, `resets`, and `notes` if something weakens the answer |

- A gauge, mixed kinds or temporalities, and several metrics in one group are refused.
- Growth belongs to the bucket of the later sample. Nothing is extrapolated: `rate`
  divides by the time from the sample before the group to its last sample.
- A bucket of `date_bin` holds its start; a window of `vela metrics query` holds its
  end. The two can differ for a sample exactly on the edge.
- Without a sample before the group, the growth up to its first sample is unknown, and
  a note says so.

For a label, add `JOIN metric_series USING (series_id)`.

### Older than the records

A query of `logs` or `spans` whose range reaches records that are gone has the coverage
`partial`. Its `reasons` name the tables that still have their numbers. These are the
views that [`[[views]]`](runbook.md#keep-answers-longer-than-records-views) in the
configuration declares, here one with the name `http`:

```sql
-- Requests and errors by month
SELECT date_trunc('month', to_timestamp_millis(ts_ms)) AS month, sum(records) AS n,
       sum(records) FILTER (WHERE status >= '500') AS errors
FROM view_http GROUP BY 1 ORDER BY 1;

-- The slowest routes, with a p95 and a mean
SELECT route, sum(duration_ms_count) AS n,
       histogram_quantile(0.95, duration_ms_hist) ->> 'value' AS p95,
       sum(duration_ms_sum) / sum(duration_ms_count) AS mean, max(duration_ms_max) AS worst
FROM view_http GROUP BY route ORDER BY max(duration_ms_max) DESC LIMIT 20;
```

| Column | Meaning |
| --- | --- |
| `ts_ms` | Start of the step, such as the hour |
| `signal`, `stream` | `logs` or `traces`, and the directory, mostly the service |
| One for each field | Text, as `->>` gives it. `(not kept)` stands for an object, a list or a null |
| `records` | How many records the row stands for |
| `x_count`, `x_sum`, `x_min`, `x_max` | Of the numbers in the measure `x` |
| `x_hist` | Their distribution, for `histogram_quantile(q, x_hist)` |

- Always write `sum(records)`, never `count(*)`: a row stands for many records, and one
  kind can have several rows in a step.
- The tables have old and current records, each once. Do not add a count of `logs`.
- `histogram_quantile` returns JSON with `value`, `lo` and `hi`. The exact percentile is
  between `lo` and `hi`; how close they are depends on the bounds of the view.
- `--from` and `--to` take whole steps, also the ones that they cut.
- `SHOW TABLES` lists the views, `DESCRIBE view_http` its columns, and
  `vela sql --schema --data-dir DIR` has both with comments.
- After a change of the fields of a view, `view_http` starts again with the records that are
  there. The numbers from before are in a table with a longer name, which the reasons name.

### SQL limits

| Limit | Value |
| --- | --- |
| Statement | One, only reading, at most 65,536 bytes, 500 operators and 2,500 words. Values of an `IN` list do not count |
| Time | 30 seconds, or `--max-wall-ms` |
| Memory | 256 MiB, or `--max-memory-bytes` (at least 16 MiB is used). Nothing moves to disk |
| Rows | 1,000, or `--limit` up to 100,000 |
| Output | 1 MiB, or `--max-bytes` up to 4 MiB |

A query that needs more memory fails. When time, rows or bytes run out, the rows so
far come back with `truncated: true` and exit `3`; after the time limit `coverage`
is also `partial` and `reasons` has `compute_budget_exceeded`. Do not use a sum or a
count from such an answer. Exit codes are `0` complete, `3` partial, unverified or
truncated, `1` error or unavailable, `2` usage error.

If a query is too large, set `--from` and `--to`, or filter on `ts_ms`, `trace_id`,
`service`, `event_name` or `level`. These filters save reading. In the metric tables
`ts_ms`, `name`, `service`, `kind` and `series_id` do.

SQL is also the operation `sql` of `QueryV1` (capability `sql_v1`) in `vela exec` and
in `vela_query` of `vela mcp --stdio`. There the budget of the request sets the
limits: by default 3 seconds, 50 rows and 16 KiB.

### Compare runs

A **trial** is one run of an agent, a job or a test: a trace whose root span has
`task.id` or `variant`. `trials` has a row for each, `steps` has its spans, span
events and logs in order, and `annotations` has the judgements about it.

| Attribute of the root span | Column | Meaning |
| --- | --- | --- |
| `task.id`, `task.version` | `task_id`, `task_version` | What was to be done. Leave out for real sessions |
| `variant` | `variant` | Digest of what is compared: model, prompt, tools, harness |
| `attempt` | `attempt` | Number of the try |
| `assignment` | `assignment` | How the variant was chosen, e.g. `random` |
| `session.id` or `gen_ai.conversation.id` | `session_id` | What repeated trials have in common |
| `error.type` | `error_type` | Tells a failure of the infrastructure from one of the variant |

A judgement is an OTLP log with the event name `gen_ai.evaluation.result`, the
`trace_id` of the trial and, for one step, its `span_id`. Besides the
`gen_ai.evaluation.*` attributes it has `vela.grader`, `vela.grader.version` and
`vela.evidence`. Give it a `vela.key` made of the trial, the step, the name, the
grader and its version: a correction then replaces it, and a new version of the
grader stands next to it. Store traces with `mode = "full"`, as the other modes
drop attributes and events, and set `keep = true` on the streams that must stay.

Read one trial in pages, search in the trials that a query chose, and put two
side by side:

```sql
SELECT step, type, name, status, left(body, 500) AS body
FROM steps WHERE trace_id = '4bf9...' AND step BETWEEN 1 AND 50 ORDER BY step;

SELECT trace_id, step, name FROM steps
WHERE trace_id IN (SELECT trace_id FROM trials WHERE variant = 'new' AND status = 'error')
  AND (body ~ 'permission denied' OR attributes ~ 'permission denied');

SELECT pair ->> 0 AS step_a, pair ->> 1 AS step_b, pair ->> 2 AS name
FROM (SELECT unnest(json_get_array(path_diff(trace_id = '4bf9...', step, name))) AS pair
      FROM steps WHERE trace_id IN ('4bf9...', '9c1d...') AND type = 'span');
```

Only logs have a `body`; the text of spans and span events is in `attributes`.

With literal trace ids, `steps` reads only those traces. With a subquery it
numbers all traces in the time range first, so set `--from` and `--to`. The range
also cuts a trace that begins before it, and `step` then counts from the first
record in the range. Use the same range for all pages of a trace, or none.

The aggregates below return a JSON object as text. Read a field with
`json_get_float(result, 'estimate')`. A cluster, such as a session or a
task, counts as one observation, however many rows it has.

| Function | Estimate | Interval |
| --- | --- | --- |
| `mean_ci(value, cluster)` | mean of the cluster means | t |
| `ratio_ci(num, den, cluster)` | `SUM(num) / SUM(den)` | t, linearised over clusters |
| `diff_ci(value, is_b, cluster)` | mean of B minus mean of A | Welch |
| `paired_diff_ci(value, is_b, pair)` | mean over pairs of B minus A | paired t |
| `cuminc_ci(step, ended, at, cluster)` | share of runs that ended in one way up to step `at` | log-log, jackknife over clusters |

- An optional last argument sets the level (`0.95`). It must be a constant.
- A value is a number or a condition, such as `status = 'ok'`. Cast text first.
- `FILTER` and `GROUP BY` work. `DISTINCT` and `ORDER BY` inside the call are
  refused, and so is a window that does not begin at its first row.
- `cuminc_ci` takes the last step of each run and `ended`: `1` for the way in
  question, `2` for any other way, `0` for a run that still goes on.
- Every result has `clusters`, `n`, `unknown` (rows whose value is `NULL`),
  `skipped` (rows without a cluster or an arm) and `max_cluster_share`, for each
  arm where there are two. `clusters_in_both` above zero means that the arms of
  `diff_ci` are not independent: compare within the cluster with
  `paired_diff_ci`.
- `lo` and `hi` are `null`, with a `note`, when there is no variation or fewer
  than two clusters. Five passes of five do not make an interval of zero width.
- Nothing is withheld and nothing is a verdict. Whether arms were assigned at
  random is in `trials.assignment`.

```sql
SELECT paired_diff_ci(a.score_value, t.variant = 'new', t.task_id) AS effect
FROM trials AS t JOIN annotations AS a USING (trace_id)
WHERE a.name = 'pass' AND a.grader = 'tests' AND t.variant IN ('old', 'new');
```

`rust/crates/vela-sql/testdata/statistics.R` writes the reference that the tests
compare with, from `t.test`, `survey::svyratio` and `survival::survfit`.

### Agent contexts

These tables are experimental: names and columns can still change. They show what an
agent sent with each model request, and how one context came from another.

| Table | Rows |
| --- | --- |
| `requests` | A model request: tokens, the previous request, and how many messages were `kept`, `added` and `removed` since then |
| `context` | A message of a request: `part` (`instructions`, `tools`, `input`, `output`), `position` from 0, `message_id` |
| `messages` | A message, once in its run, with its text in `body` |
| `transcript` | `context` with the columns of `messages`, and `missing` |

`vela serve` fills them from spans with the attributes `gen_ai.input.messages`,
`gen_ai.system_instructions`, `gen_ai.tool.definitions` and `gen_ai.output.messages` of
OpenTelemetry. A span with `gen_ai.operation.name` of `chat`, `generate_content` or
`text_completion` is in `requests` also without them. A span of a whole agent call
(`invoke_agent`, `invoke_workflow`) is not, as it repeats the tokens of its requests; its
messages are in `context`.

- A **run** is a `gen_ai.conversation.id`, or a trace without one. Join messages by
  `service`, `run` and `message_id`.
- The previous request is the one that `gen_ai.request.previous_response.id` names. If it is
  not in the run, it is the last request of the same agent that began before, and
  `previous_inferred` is true. Doubt that one where an agent sends requests in parallel.
- `kept`, `added` and `removed` count instructions, tools and input. A changed message is one
  that was removed and one that was added. They are `NULL` if one of the two contexts is not known.
- If a client sends only what is new because the provider keeps the rest, the store has only
  that, and `removed` counts the rest.
- `input_tokens` has the cached tokens in it, as OpenTelemetry asks for. Check that your client does so.
- `missing` is true where the store has the message no longer. Such rows stay, so count them
  before you say what a model saw.
- `--from` hides earlier requests, so the first one after it has no previous one. A filter in
  the statement does not. Messages are found up to a day before `--from`, and after `--to`.
- Only `body` makes a query read the text of messages. Leave it out where `role`, `name` or
  `bytes` is enough.

What did the model see at a request?

```sql
SELECT part, position, role, name, missing, left(body, 500) AS body
FROM transcript
WHERE span_id = '00f0...' AND part <> 'output'
ORDER BY array_position(['instructions', 'tools', 'input'], part), position;
```

What did an edit remove, and was the same content read again later? The same result of
another tool call is another message, so this compares the responses:

```sql
WITH gone AS (
    SELECT r.run, r.span_id, r.ts_ms, c.message_id
    FROM requests r JOIN context c ON c.span_id = r.previous_span_id AND c.run = r.run
    WHERE r.removed > 0 AND c.part = 'input'
        AND NOT EXISTS (SELECT 1 FROM context n
            WHERE n.span_id = r.span_id AND n.run = r.run AND n.message_id = c.message_id)
), results AS (
    SELECT m.run, m.message_id, m.name, f.first_ms,
        json_get_json(m.body, 'parts', 0, 'response') AS response
    FROM messages m JOIN (SELECT run, message_id, min(ts_ms) AS first_ms
        FROM context GROUP BY run, message_id) f USING (run, message_id)
    WHERE m.type = 'tool_call_response'
)
SELECT g.run, g.span_id, old.message_id, old.name,
    EXISTS (SELECT 1 FROM results new WHERE new.run = g.run AND new.response = old.response
        AND new.first_ms >= g.ts_ms) AS again
FROM gone g JOIN results old USING (run, message_id)
ORDER BY g.run, g.ts_ms, old.name;
```

How many cached tokens did an edit cost, and how many tokens did it save?

```sql
SELECT r.span_id, r.removed, r.added,
    p.input_tokens - r.cached_tokens AS cache_lost,
    p.input_tokens - r.input_tokens AS smaller_by
FROM requests r JOIN requests p ON p.run = r.run AND p.span_id = r.previous_span_id
WHERE r.removed > 0;
```

Do runs that failed differ in what they removed? This needs `task.id` or `variant` on the
root span; see [Compare runs](#compare-runs):

```sql
SELECT t.status, m.name, count(DISTINCT t.trace_id) AS runs, count(m.message_id) AS n
FROM trials t LEFT JOIN (
    SELECT r.trace_id, c.message_id, r.run, r.service
    FROM requests r JOIN context c ON c.span_id = r.previous_span_id AND c.run = r.run
    WHERE r.removed > 0 AND c.part = 'input'
        AND NOT EXISTS (SELECT 1 FROM context n
            WHERE n.span_id = r.span_id AND n.run = r.run AND n.message_id = c.message_id)
) gone USING (trace_id)
LEFT JOIN messages m ON m.message_id = gone.message_id AND m.run = gone.run
    AND m.service = gone.service
GROUP BY t.status, m.name ORDER BY t.status, m.name;
```
