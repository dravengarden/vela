---
description: Declare a view, check it, and ask about data that is no longer there.
---

# Keep numbers longer than records

This guide keeps the logs of a web service for two hours and their numbers for a year.
Then it asks about requests, errors and latency from three days ago. Read
[Views](../concepts/views.md) first if you want to know what a view is.

> [!NOTE]
> Views are on `main` and not yet in a release. The last release is 0.3.0. See
> [Install](../install.md#unreleased-features).

## 1. Declare the view

Save this as `vela.toml`:

```toml title="vela.toml"
machine = "demo"

[storage]
data_dir = "data"

[signals.logs]
max_age = "2h"

[[views]]
name = "http"
service = "web-*"
signal = "logs"
fields = ["attributes.route", "attributes.status"]
measures = { "attributes.duration_ms" = "auto" }
step = "1h"
max_age = "365d"
```

- `fields` are what you select and group by. Name only fields whose values repeat.
- `measures` are numbers. `"auto"` picks bounds for the distribution that fit most
  numbers. Give your own list, such as `[50, 100, 250, 1000]`, if you know the limits
  that matter.
- `step` is the finest time that you can ask for later.

The two hours are for this guide. In production, keep records for days, because you need
them to look into a problem.

## 2. Check and start

```bash
vela config check --file vela.toml
vela serve --config vela.toml
```

```text
config OK: vela.toml
vela serve listening on http://127.0.0.1:4318
```

A mistake in the view stops the start and says what is wrong:

```text
[error] views[0] (invalid_view): step must be between 1s and 1d and divide a day
```

## 3. Send some logs

Your application sends logs with these attributes through its
[OpenTelemetry SDK](../integration.md). To try the view now, use this script. It sends
100 records for each hour of the past, and needs only Python.

<details>
<summary>send.py</summary>

```python title="send.py"
import json, random, sys, time, urllib.request

first, last = int(sys.argv[1]), int(sys.argv[2])   # hours ago
random.seed(7)
now = time.time()
records = []
for hours_ago in range(first, last, -1):
    for _ in range(100):
        route = random.choice(["/cart", "/checkout", "/search"])
        slow = route == "/checkout" and hours_ago <= 24   # got slower a day ago
        status = 500 if random.random() < (0.08 if slow else 0.01) else 200
        when = now - hours_ago * 3600 + random.uniform(0, 3600)
        records.append({
            "timeUnixNano": str(int(when * 1e9)),
            "severityNumber": 17 if status == 500 else 9,
            "body": {"stringValue": f"GET {route}"},
            "attributes": [
                {"key": "route", "value": {"stringValue": route}},
                {"key": "status", "value": {"intValue": str(status)}},
                {"key": "duration_ms", "value": {"doubleValue":
                    round(random.lognormvariate(6 if slow else 4, 0.5), 1)}},
            ]})
request = {"resourceLogs": [{
    "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "web-shop"}}]},
    "scopeLogs": [{"logRecords": records}]}]}
print(urllib.request.urlopen(urllib.request.Request(
    "http://127.0.0.1:4318/v1/logs", json.dumps(request).encode(),
    {"content-type": "application/json"})).read().decode())
```

</details>

Send three days of old records in a second terminal. Wait two minutes, so that the server
closes the file, makes the view and removes the records, which are older than two hours.
Then send current ones:

```bash
python3 send.py 72 3
sleep 120
python3 send.py 2 0
```

## 4. Ask about the records, and see that they are gone

```bash
vela sql "SELECT count(*) AS n FROM logs" --data-dir data
```

```text
n
200
# coverage=partial rows=1 truncated=false
# requested range overlaps pruned data
# older records are gone, but view_http has their numbers since 2026-12-21 10:00:00 UTC by route, status (sum(records), see DESCRIBE)
```

Only the 200 current records are left. The answer is `partial`, the command exits 3, and
the last line names the table to ask.

## 5. Ask the view

```bash
vela sql "SELECT route, sum(records) AS requests,
                 sum(records) FILTER (WHERE status = '500') AS errors
          FROM view_http GROUP BY route ORDER BY route" --data-dir data
```

```text
route	requests	errors
/cart	2378	26
/checkout	2353	74
/search	2369	23
# coverage=complete rows=3 truncated=false
```

These are all 7,100 records, old and current. Each row of the table stands for many
records, so **always write `sum(records)`, never `count(*)`**.

When did `/checkout` get slow?

```bash
vela sql "SELECT date_trunc('day', to_timestamp_millis(ts_ms)) AS day,
                 sum(records) AS requests,
                 round(json_get_float(histogram_quantile(0.95, duration_ms_hist), 'value')) AS p95,
                 max(duration_ms_max) AS slowest
          FROM view_http WHERE route = '/checkout' GROUP BY 1 ORDER BY 1" --data-dir data
```

```text
day	requests	p95	slowest
2026-12-21T00:00:00	425	114.0	218.3
2026-12-22T00:00:00	796	130.0	320.0
2026-12-23T00:00:00	806	788.0	1938.9
2026-12-24T00:00:00	326	891.0	1697.8
# coverage=complete rows=4 truncated=false
```

`p95` is an estimate from the distribution. `histogram_quantile` also returns `lo` and
`hi`, between which the exact percentile is. `slowest` is exact.

## 6. Use it from a plan

A [plan](../reference/commands.md#plans) needs no change. This one groups by route and
counts how many requests took up to 100 ms, up to 1,000 ms, and longer:

```toml title="plan.toml"
version = 1
group_by = ["route"]

[fields]
route = { attr = "attributes.route", type = "string" }
ms = { attr = "attributes.duration_ms", type = "double", missing = "exclude", invalid = "exclude" }

[reduce]
requests = { op = "count" }
slowest = { op = "max", expr = "ms" }
speed = { op = "histogram", expr = "ms", bounds = [100, 1000] }
```

```bash
vela plan run --file plan.toml --data-dir data --json |
  jq -c '.coverage, (.results[] | [.key[0], .values.requests.value, .values.slowest.value, .values.speed.value.counts])'
```

```text
"complete"
["/cart",2378,370.8,[2096,282,0]]
["/checkout",2353,1938.9,[1406,924,23]]
["/search",2369,324.2,[2090,279,0]]
```

The bounds of the plan must be among those of the view. `"auto"` has 1, 1.25, 1.6, 2, 2.5,
3.15, 4, 5, 6.3 and 8 with every power of ten, so 100 and 1000 are there.

To see what older data can answer, read `history` in the output of `vela schema`:

```bash
vela schema --data-dir data --from 1h --json |
  jq -c '.history[] | {table, fields, measures: (.measures | keys), step_ms, from_ms}'
```

```text
{"table":"view_http","fields":["attributes.route","attributes.status"],"measures":["attributes.duration_ms"],"step_ms":3600000,"from_ms":1797847200000}
```

## Views of spans

For spans, use `signal = "traces"`. The name of a span is `msg`, and its kind, status and
duration are attributes of `otel.span`:

```toml
[[views]]
name = "calls"
signal = "traces"
fields = ["service", "msg", "attributes.otel.span.status"]
measures = { "attributes.otel.span.duration_ms" = "auto" }
step = "1h"
```

The view has the spans that the server stores. With
[`mode = "errors_slow"`](../integration.md#configure-trace-evidence) these are the failed
and slow ones only, so its counts are not the traffic. Use `mode = "full"`, or
[RED metrics](../integration.md#configure-trace-evidence), to count all.

## Choose fields and step

- Leave out what never repeats. If one file has more than `max_rows` different rows
  (20,000), it gets no part, and its records are missing from the view.
- Two small views are better than one with everything: one for each hour that stays a
  year, and one for each minute with more fields that stays a month.
- A reader takes the smallest view that can answer. You do not choose.

## Change a view

You can change `max_age`, `max_bytes_per_stream` and `max_rows` at any time.

A change of `fields`, `measures` or `step` starts a new view, which begins with the
records that are still there. The old numbers stay until their own limit, in a table with
a longer name. After taking `status` out of the view above, there are two tables:

```bash
vela sql "SHOW TABLES" --data-dir data | grep view_
```

```text
datafusion	public	view_http_d7c8db	BASE TABLE
datafusion	public	view_http	BASE TABLE
```

If a new version of Vela changes the format of views, the server makes them again from the
records that are there. Numbers of records that are already gone are lost then. The
[changelog](../../CHANGELOG.md) says so for each such version.

## If something is missing

| You see | Reason | Do this |
| --- | --- | --- |
| No table `view_<name>` | No file was sealed yet, or no service matches | Wait a minute after the last record; compare `service` with the names in `data/logs/` |
| `partial`: "older data is kept in steps of N ms ..." | The range starts or ends within a step | Start and end on a multiple of the step |
| `partial`, and `missing_up_to_ms` in `history` | Records were gone before the view existed, or a file had too many rows | Nothing brings them back; use fewer fields for the future |
| A plan is `partial`, SQL is not | The plan uses a field, a filter or bounds that the view does not have | Compare the plan with `history` |

All rules are in the [view reference](../reference/views.md).
