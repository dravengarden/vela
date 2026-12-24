---
description: Tables, dialect, functions and limits of vela sql.
---

# SQL

`vela sql` runs one `SELECT` over the stored logs, spans and metrics. Use it for joins,
percentiles by group, and questions with several steps. It only reads: it takes no lock,
writes nothing, and works while the server is down.

> [!NOTE]
> `vela sql` is on `main` and not yet in a release. The last release is 0.3.0. See
> [Install](../install.md#unreleased-features).

```bash
vela sql --schema
vela sql "SELECT service, level, count(*) AS n FROM logs GROUP BY 1, 2" --data-dir /var/lib/vela --from 1h --objects
vela sql "SELECT name, avg(score_value) AS avg_score FROM annotations GROUP BY name" --data-dir /var/lib/vela --objects
vela sql "SELECT s.resource ->> 'host.name' AS host, avg(m.value) AS avg_value FROM metrics AS m JOIN metric_series AS s USING (series_id) WHERE m.name = 'system.cpu.utilization' GROUP BY 1" --data-dir /var/lib/vela --from 1h --json
```

`--schema` prints all tables and columns with comments, also those of your
[views](views.md) if you add `--data-dir`. `VELA_DATA_DIR` can stand for `--data-dir`.

## Tables

| Table | Rows |
| --- | --- |
| `logs` | Log records |
| `spans` | Spans |
| `metric_series` | Series of raw metrics, with `labels`, `resource` and `scope` |
| `metrics` | Samples of raw metrics; join `metric_series` with `USING (series_id)` |
| `samples` | Samples with the one before each: the input of `counter_rate` and `histogram_quantile`. See [Rates and quantiles](#rates-and-quantiles) |
| `annotations` | Judgements: logs with the event name `gen_ai.evaluation.result` |
| `view_<name>` | Numbers of logs and spans that the server keeps longer than the records. See [Views](views.md#the-table-view_name) |
| `trials`, `steps` | Runs, and what happened in them. See [Trials, steps and judgements](evals.md) |
| `requests`, `context`, `messages`, `transcript` | Model requests of agents, and the messages in each. Experimental. See [Agent contexts](../guides/agent-contexts.md) |

A `series_id` is valid within one query only. Of several records with the same
`vela.key`, only the latest is there. Text that looks like a credential is
removed before SQL sees a record. `--dir` reads single log streams; the answer to a
query on `spans` or the metric tables then has the coverage `unavailable`.

## Dialect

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

## Rates and quantiles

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

## Records that are gone

A query of `logs` or `spans` whose range reaches removed records has the coverage `partial`.
Its reasons name the tables `view_<name>` that still have their numbers. See
[Views](views.md#the-table-view_name).

## Statistics

`mean_ci`, `ratio_ci`, `diff_ci`, `paired_diff_ci`, `cuminc_ci` and `path_diff` compare runs.
See [Statistics functions](statistics.md).

## Limits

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

## From an agent or another host

SQL is also the operation `sql` of `QueryV1` (capability `sql_v1`) in `vela exec` and
in `vela_query` of `vela mcp --stdio`. There the budget of the request sets the
limits: by default 3 seconds, 50 rows and 16 KiB.
