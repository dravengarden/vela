---
description: Every field of [[views]], the columns of view_<name>, limits, errors and what Vela does with damaged, repeated or old data.
---

# Views reference

For an introduction read [Views](../concepts/views.md). For a complete example read
[Keep numbers longer than records](../guides/views.md).

> [!NOTE]
> Views are on `main` and not yet in a release. The last release is 0.3.0. See
> [Install](../install.md#unreleased-features).

## Configuration

Each `[[views]]` table of `vela.toml` declares one view. Unknown fields are refused.

| Field | Type | Default | Meaning |
| --- | --- | --- | --- |
| `name` | text | required | 1 to 64 bytes. Names must differ in more than case and punctuation |
| `service` | text | all services | One service, or a beginning with `*` at the end: `"web-*"` |
| `signal` | text | both | `"logs"` or `"traces"` |
| `fields` | list | none | What you can select and group by |
| `measures` | table | none | Numbers, each with the bounds of its distribution |
| `step` | duration | `"1m"` | From `1s` to `1d`, and a day must be a multiple of it |
| `max_age` | duration | `"365d"` | How long rows stay. `"0"` for no limit, otherwise at least `60s` |
| `max_bytes_per_stream` | size | `"64 MiB"` | At least 1 MiB. The oldest rows go first |
| `max_rows` | number | `20000` | Different rows in one file of records, from 1 to 100,000 |

A view needs at least one field or measure, and has at most 32 of both together.

### Fields

`service`, `level`, `event_name`, `msg` or `attributes.<name>`. For spans, `msg` is the
name of the span, and `attributes.otel.span.kind`, `attributes.otel.span.status` and
`attributes.otel.span.duration_ms` are its kind, status and duration. Attributes of the
resource and the body cannot be fields.

### Measures

The key is `attributes.<name>`. The value is one of these:

| Value | Bounds of the distribution |
| --- | --- |
| A list, such as `[50, 100, 250]` | These. At most 128 finite numbers, each greater than the one before |
| `"auto"` | 121 bounds: ten for each power of ten from 0.001 to 1,000,000,000 |

Two neighbours of `"auto"` are at most 28% apart, so a percentile is known to within that.

### Limits that apply to a view

- A view gets no part of a file that has more than `max_rows` different rows. The records
  of that file are missing from the view once they are gone.
- Age and size are checked together with those of the records, about every minute.

## Messages of `vela config check`

All have the code `invalid_view`, and the last one has `duplicate_view`.

| Message | Cause |
| --- | --- |
| `a view needs fields or measures` | Both are empty |
| `a view has at most 32 fields and measures` | Too many |
| `` `X` cannot be a field: use service, level, event_name, msg or attributes.<name> `` | For example `resource.host.name` or `body` |
| `` `X` cannot be a measure: use attributes.<name> `` | A measure must be an attribute |
| `` `X` is there twice `` | The same field or measure again |
| `` the bounds of `X` must be at most 128 increasing numbers `` | Unsorted, equal or too many bounds |
| `` a view is of `logs` or `traces` `` | `signal = "metrics"` |
| `step must be between 1s and 1d and divide a day` | For example `7m` |
| `max_age must be 0 or at least 60s` | |
| `max_bytes must be at least 1 MiB` | |
| `max_rows must be between 1 and 100000` | |
| `` there is another view `X`, up to case and punctuation `` | Both would have the same table name |

## The table `view_<name>`

`vela sql` shows each view as a table. Its name is the name of the view in lower case,
with `_` for everything but letters and digits. The table has old and current records,
each of them once.

| Column | Type | Meaning |
| --- | --- | --- |
| `ts_ms` | BIGINT | Start of the step, epoch milliseconds |
| `signal` | TEXT | `logs` or `traces` |
| `stream` | TEXT | Directory of the stream, mostly the service |
| One for each field | TEXT | The value as text. `(not kept)` stands for an object, a list or a null |
| `records` | BIGINT | How many records the row stands for |
| `x_count` | BIGINT | How many of them have a number in the measure `x` |
| `x_sum` | DOUBLE | Sum of these numbers |
| `x_min`, `x_max` | DOUBLE | Exact extremes. `NULL` without numbers |
| `x_hist` | STRUCT | Distribution, for `histogram_quantile` |

Column names leave out `attributes.` and `otel.span.`, unless two would then be the same.
Other characters than letters and digits become `_`: `attributes.http.route` is
`http_route`.

- Write `sum(records)`, never `count(*)`. One combination of fields can have several rows
  in a step.
- Do not add a count of `logs`: current records are already in the table.
- The mean is `sum(x_sum) / sum(x_count)`.
- `--from` and `--to` take whole steps, also the ones that they cut.
- `SHOW TABLES` lists the views, `DESCRIBE view_http` shows the columns, and
  `vela sql --schema --data-dir DIR` prints both with comments.

Requests and errors by month:

```sql
SELECT date_trunc('month', to_timestamp_millis(ts_ms)) AS month, sum(records) AS n,
       sum(records) FILTER (WHERE status >= '500') AS errors
FROM view_http GROUP BY 1 ORDER BY 1;
```

The slowest routes, with a p95 and a mean:

```sql
SELECT route, sum(duration_ms_count) AS n,
       histogram_quantile(0.95, duration_ms_hist) ->> 'value' AS p95,
       sum(duration_ms_sum) / sum(duration_ms_count) AS mean, max(duration_ms_max) AS worst
FROM view_http GROUP BY route ORDER BY max(duration_ms_max) DESC LIMIT 20;
```

### `histogram_quantile(q, x_hist)`

An aggregate that returns JSON. `q` is a constant from 0 to 1.

| Field | Meaning |
| --- | --- |
| `value` | Estimate of the percentile |
| `lo`, `hi` | The exact percentile is between them |
| `count`, `sum` | Of the numbers in the group |
| `notes` | `empty_histogram: there are no numbers`, if there are none |

```bash
vela sql "SELECT histogram_quantile(0.95, duration_ms_hist) AS p95 FROM view_http" --data-dir data
```

```text
p95
{"count":7100,"hi":500.0,"lo":400.0,"sum":751078.6000000001,"value":442.36666666666616}
# coverage=complete rows=1 truncated=false
```

One call takes one measure of one view. A group with rows of different bounds is an
error. A function with the same name reads
[raw metrics](sql.md#rates-and-quantiles); it has three arguments.

## Which plans a view can answer

`vela plan run` and live rules use a view if the records are gone, or to save reading.
They need no option for it. A view can answer a plan if all of this is true:

- The view has every field that the plan uses.
- A measure is used only in `min`, `max`, `sum` of integers, `histogram` with bounds that
  the view has, or in a way that needs no value. A sum of fractions depends on the order
  of the records, so only SQL has it.
- The run was not narrowed with `--contains`. `--service` and `--level` need the field
  `service` or `level` in the view.

If several views can answer, Vela takes the one that lacks the least history, then the
one that loses least at the ends of the range, then the smallest.

A step that is only partly in the range is left out if its records are gone. The answer
is then `partial`:

```text
data/logs/web-shop: older data is kept in steps of 3600000 ms, and those only partly in the range were left out: 1797858000000 to 1797861599999
```

## `history` in `vela schema`

`vela schema --data-dir DIR --json` lists what is known about older data, one entry for
each stream and view:

| Field | Meaning |
| --- | --- |
| `stream`, `view`, `table` | Directory of the stream, name of the view, its table in SQL |
| `fields`, `measures` | What a plan may use, and the bounds of each measure |
| `step_ms` | Length of a step |
| `from_ms`, `to_ms` | Time that the view has |
| `missing_up_to_ms` | Records up to this time are missing in it. Absent if none are |
| `keyed` | Records of this stream have a `vela.key`; see below |

`history_unreadable` lists views that a newer version of Vela wrote.

## Life of a view

**Made.** The server makes the part of a view when it seals a file of records, and also
for files that were already there. It does so for streams that no longer receive anything.
It always makes the part before retention removes the file.

**Merged.** 32 neighbouring parts whose files are gone become one, if they have at most
1 MiB together.

**Changed.** A view is identified by its `fields`, `measures` and `step`. If one of them
changes, a new view starts with the records that are there. The old one stays until its
limits, as `view_<name>_<6 hex digits>`. The new one always has the plain name. A change
of `max_age`, `max_bytes_per_stream` or `max_rows` applies to the same view.

**Removed from the configuration.** It gets no new parts, and keeps what it has until its
limits.

**Damaged.** Vela reads the records instead. If they are gone, the answer is `partial`.

**New format.** After an upgrade that changes the files, the server makes them again from
records that are there, and then removes the old files. Numbers of records that are gone
are lost. A server never touches the files of a newer version.

## Records with a `vela.key`

Only the latest record of each key counts.

- While the file is there, a reader uses the part only if it was made without exactly the
  records that are replaced by now. Otherwise it reads the file.
- The server makes such a part again at most once an hour, and always right before it
  removes the file.
- After that the record is final. A later record with the same key counts as another one.
  `history` marks these views with `keyed`.

So `max_age` of the records must be longer than corrections and repeats take.

The normative rules are in the
[specification of views](../../specs/domains/views.md), and the files are described in
[Storage](../storage.md#views-viewskey).
