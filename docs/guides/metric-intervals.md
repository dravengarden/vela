---
description: Count logs in fixed intervals with vela agg, and read the totals with proof of which intervals are complete.
---

# Turn logs into metrics

`vela agg --emit-metrics` counts logs in intervals of fixed length and writes the totals to
files. `vela metrics` adds them up, and says for each interval whether it is complete. Use
it for a stream of logs that `vela serve` does not own, or if a job elsewhere needs the
numbers.

To keep numbers about logs that the server stores, a [view](views.md) needs no schedule.

## Write intervals

```bash
vela agg --dir /var/lib/myapp/logs --emit-metrics \
  --out /var/lib/myapp/metrics --emitter api-logs \
  --interval 60s --group-by service,level --metric-field latency_ms
```

- Each run recomputes the closed intervals ending within the recent window
  (2 × 2 min lateness + one interval) and every stored interval that is not
  `complete`. Schedule it at least once per interval width; runs further
  apart than the window leave `missing` intervals.
- `--from`/`--to` backfill a range of closed intervals instead:
  `vela agg ... --emit-metrics --from 6h`.
- The emitter id is bound to its job (filters, grouping, metric field,
  prefix, width, `--max-points`) and its input streams. A changed job fails
  with "was created with a different job definition"; use a new `--emitter`.
- `--out` must not be inside a log stream. Concurrent emitters on the same
  `--out` fail with "stream is owned by another process"; serialize the runs
  or use separate directories.
- Interval files older than 30 days are deleted by the emitter.
- The command prints a report: `intervals_written`, `intervals_partial`,
  `intervals_stale`, `intervals_deleted`, `records_matched`.

## Read intervals

```bash
vela metrics --dir /var/lib/myapp/metrics --from 1h
vela metrics --dir /var/lib/myapp/metrics --emitter api-logs --name vela.logs.errors --from 24h --json
```

Exit `0` means every interval in the window is `complete`; exit `3` means at
least one is not, and `intervals_incomplete` lists each one with a status and
reason.

| Status | Cause | Action |
| --- | --- | --- |
| `missing` | No file for the interval, unknown emitter, or unreadable `job.json` | Check the emitter schedule; backfill with `--from`/`--to` while the input logs still exist |
| `partial` | The scan could not read some input files, or retention had already removed part of the interval | Recomputed automatically on the next run; persists if the input is gone |
| `stale` | A recomputation saw **less** input than the stored interval (retention or unreadable files), so the stored points were kept | Usually benign: the stored values are the better ones. It cannot become `complete` again once the input is gone |

The current, still-open interval is never emitted, and an interval that
closed after the last emitter run is `missing` until the next run. After the
first run only the recent window exists, so `vela metrics --from 1h` reports
older intervals as `missing` until you backfill them.

## `vela metrics`

```text
vela metrics --dir METRICS_DIR [--emitter ID] [--name METRIC]... [--from 1h] [--to ...] [--combine-emitters] [--json]
```

Prints for each series the sum or the merged histogram of the window, then
`intervals_complete` and the list `intervals_incomplete`. The options that `vela agg`
takes to write intervals are in the
[query language](../query-language.md#vela-agg).
