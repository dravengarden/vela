---
description: The PromQL subset and structured plans of vela metrics query.
---

# Metric queries

`vela metrics query` answers a subset of PromQL over the raw metrics that `vela serve` stores.
Other commands show which metrics, series and scrape targets there are.

| Command | Shows |
| --- | --- |
| `vela metrics schema` | Metrics with kind, unit, labels and interval |
| `vela metrics cardinality` | Metrics with the most series |
| `vela metrics targets` | Scrape targets and their health |
| `vela metrics gaps` | Lost samples and missed scrapes |
| `vela metrics query` | The result of an expression or plan |

`--dir` is the data directory of the server. Omit `--from` for an instant result.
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

`--check` validates an expression without data, and `--explain` shows what a query would
read. For SQL over the same samples, see [Rates and quantiles](sql.md#rates-and-quantiles).

## Rules of evaluation

Use `--file` for a JSON or TOML [MetricPlanV1](../../contracts/metric-plan-v1.json).
`vela capabilities` lists supported functions and limits. The evaluator
uses the last write at a timestamp, left-open range windows and epoch-aligned
subqueries. For counters it includes a bounded predecessor, counts observed
increments across resets and divides by actual elapsed seconds for `rate`.
A move from 10 at second 9 to 16 at second 12 over (10,15] gives increase
6 and rate 2/s. There is no endpoint extrapolation. Check step coverage
and reasons, especially before interpreting `absent` or `unless`. Query
results include labels that diagnostics hide. Treat them as local evidence.
