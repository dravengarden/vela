---
description: What a view keeps when the records are gone, how questions use it, and when to use one.
---

# Views

A view keeps the answers to a class of questions after the logs and spans behind them
are gone. Records take much space, so a server removes them after some days. A view of
the same records can take a small part of the space and stay for a year.

> [!NOTE]
> Views are on `main` and not yet in a release. The last release is 0.3.0. See
> [Install](../install.md#unreleased-features).

## What a view is

You choose fields, measures and a step of time:

```toml
[[views]]
name = "http"
fields = ["attributes.route", "attributes.status"]
measures = { "attributes.duration_ms" = "auto" }
step = "1h"
```

For each hour and each pair of route and status, the server then stores one row:

| Hour | route | status | records | count, sum, min, max and distribution of duration_ms |
| --- | --- | --- | ---: | --- |
| 08:00 | /cart | 200 | 1,204 | 1,204, 71,300, 9, 410, ... |
| 08:00 | /cart | 500 | 3 | 3, 201, 44, 90, ... |

The size depends on how many different rows there are, not on how many records.

| It keeps | It does not keep |
| --- | --- |
| How many records had each combination of the fields | Fields that you did not name |
| Count, sum, smallest and largest value of each measure | The single values |
| A distribution of each measure, for percentiles | Messages, stack traces and trace ids |
| Time, to the step | The order of records within a step |

## How it is made

The server writes logs and spans to files. It closes a file after a while, which is
called *sealing*, and compresses it. For each sealed file it makes one part of each
view. It makes the part at the latest before it removes the file, so nothing falls
between the two.

A new view is also made from the sealed files that are still there. What was removed
before you added the view is gone, and answers that reach so far back say so.

## How questions use it

**Plans** do not name views. A plan says what to compute, and `vela plan run` decides
for each file whether to read its records or its part of a view. The answer is the same.
A plan that worked last month still works after the records are gone, if a view has all
of its fields and measures.

**SQL** shows each view as a table, such as `view_http`. The table also has the records
that are still there, each once. So one query covers both old and current data.

**Coverage** stays honest. A query of `logs` that reaches removed records has the
coverage `partial`, and the reason names the view that has their numbers:

```text
# coverage=partial rows=1 truncated=false
# requested range overlaps pruned data
# older records are gone, but view_http has their numbers since 2026-12-21 10:00:00 UTC by route, status (sum(records), see DESCRIBE)
```

A view never fills a gap with a guess. If a part is damaged and its file is gone, or a
range cuts a step for which there are no records, the answer is `partial`.

## When to use one

Use a view for questions that you know in advance and will ask about months:

- requests, errors and latency by route, by hour, for a year
- calls and duration of each tool of an agent
- one kind of event, by customer tier

Do not use one:

- **to keep single records.** Raise `max_age` or set
  [`keep = true`](../guides/retention.md#keep-a-stream-for-good) on the stream.
- **for a field with values that hardly repeat**, such as a user id or a trace id. The
  view gets as large as the records. A file with too many different rows gets no part.
- **for metrics.** They are small already and have their own
  [limits](../reference/configuration.md#signalsmetrics).

## Views of the server and views in SQL

The word has two meanings. The tables `trials`, `steps`, `annotations` and `samples` are
views in the sense of SQL: saved queries, computed from the records each time you use
them. They store nothing, and they lose their rows when the records go.

| | `[[views]]` | `trials`, `steps`, `samples`, ... |
| --- | --- | --- |
| Set up | In `vela.toml` | Always there |
| Stored | Yes, with their own limits | No |
| Outlive the records | Yes | No |
| Table | `view_<name>` | Their own name |

## Repeated and corrected records

If a record has the attribute `vela.key`, only the last record with that key counts. A
view follows this rule as long as it can: when a later record replaces an earlier one,
the server makes the part of the earlier one again, at most once an hour and always
before the file is removed.

Once a file is removed, nothing remembers its keys. A later record with the same key then
counts as another one. So keep the records for longer than repeats and corrections take.

## Next

- [Keep numbers longer than records](../guides/views.md): from the configuration to a
  query over data that is gone.
- [View reference](../reference/views.md): every field, column, limit and error.
