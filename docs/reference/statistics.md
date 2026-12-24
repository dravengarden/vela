---
description: Means, ratios, differences and their confidence intervals in vela sql, and path_diff to compare two runs.
---

# Statistics functions

These functions of `vela sql` compare runs. Each is an aggregate, like `avg`, and returns a
JSON object as text. For an example with data read
[Compare two versions of an agent](../tutorials/compare-agent-variants.md).

> [!NOTE]
> These functions are on `main` and not yet in a release. The last release is 0.3.0. See
> [Install](../install.md#unreleased-features).

## Which one to use

| Question | Function | Interval |
| --- | --- | --- |
| How high is a rate or a mean? | [`mean_ci(value, cluster)`](#mean_ci) | t |
| How high is a sum divided by a sum, such as cost per success? | [`ratio_ci(num, den, cluster)`](#ratio_ci) | t, linearised over clusters |
| Do A and B differ, if they did **different** tasks? | [`diff_ci(value, is_b, cluster)`](#diff_ci) | Welch |
| Do A and B differ, if they did the **same** tasks? | [`paired_diff_ci(value, is_b, pair)`](#paired_diff_ci) | Paired t |
| How many runs have ended in one way by step N? | [`cuminc_ci(step, ended, at, cluster)`](#cuminc_ci) | Log-log, jackknife over clusters |
| Where do two runs differ? | [`path_diff(is_b, step, label)`](#path_diff) | None |

## Arguments

- **`value`** is a number or a condition, such as `status = 'ok'`. Cast text first:
  `(attributes ->> 'tokens')::BIGINT`.
- **`cluster`** is what is independent of each other, such as a task or a session. It
  counts as one observation, however many rows it has.
- **`is_b`** is a condition, or 0 and 1: true for arm B, false for arm A.
- **`level`** is an optional last argument, a constant between 0 and 1. The default is
  `0.95`.

`FILTER` and `GROUP BY` work. `DISTINCT` and `ORDER BY` inside the call are refused, and so
is a window that does not begin at its first row.

## Result

Read one field with `json_get_float(result, 'estimate')`, or with `result ->> 'estimate'`
as text.

| Field | Meaning |
| --- | --- |
| `estimate` | The value itself |
| `lo`, `hi` | Ends of the interval. `null` if there is none |
| `level`, `se`, `df` | Level, standard error, degrees of freedom |
| `n` | Rows that were used |
| `clusters` | Clusters that were used |
| `unknown` | Rows whose value is `NULL` |
| `skipped` | Rows without a cluster or an arm |
| `max_cluster_share` | Share of the rows that the largest cluster has |
| `note` | Why there is no interval or no estimate |

Report `clusters`, `unknown` and `max_cluster_share` with each estimate. Many unknown values
or one dominant cluster make it weak, and the interval does not show this.

| `note` | Meaning |
| --- | --- |
| `no variation between clusters, so no interval` | For example, all runs passed. Five of five do not prove 100% |
| `fewer than two clusters, so no interval` | |
| `no known values` | Every value is `NULL` |
| `an arm has no known values` | One of the two arms is empty |
| `the denominator is zero` | Only `ratio_ci` |
| `no rows` | |

## `mean_ci`

```text
mean_ci(value, cluster [, level])
```

The mean of the means of the clusters. A task with ten attempts weighs as much as one with a
single attempt.

```sql
SELECT t.variant, mean_ci(a.score_value, t.task_id) AS pass_rate
FROM trials AS t JOIN annotations AS a USING (trace_id)
WHERE a.name = 'pass' GROUP BY t.variant;
```

```json
{"clusters":30,"df":29.0,"estimate":0.6,"hi":0.7860581508444459,"level":0.95,"lo":0.4139418491555541,"max_cluster_share":0.03333333333333333,"n":30,"se":0.09097176522946843,"skipped":0,"unknown":0}
```

For a rate close to 0 or 1, `lo` can be below 0 and `hi` above 1.

## `ratio_ci`

```text
ratio_ci(num, den, cluster [, level])
```

`sum(num) / sum(den)`, with an interval that respects the clusters. Use it for tokens per
successful run or errors per call. With `1` as `den` it is the mean of all rows, not of the
clusters.

```sql
SELECT ratio_ci(input_tokens, 1, run) AS tokens_per_request FROM requests;
```

```json
{"clusters":60,"df":59.0,"estimate":96.0377358490566,"hi":98.15587156624163,"level":0.95,"lo":93.91960013187158,"max_cluster_share":0.018867924528301886,"n":106,"se":1.0585410343169646,"skipped":0,"unknown":0}
```

## `diff_ci`

```text
diff_ci(value, is_b, cluster [, level])
```

The mean of B minus the mean of A, each a mean of cluster means. `a` and `b` have `mean`,
`n`, `clusters`, `unknown` and `max_cluster_share` of each arm.

**`clusters_in_both` should be 0.** If it is not, some clusters are in both arms, and the
arms are not independent. Use `paired_diff_ci` then.

## `paired_diff_ci`

```text
paired_diff_ci(value, is_b, pair [, level])
```

B minus A within each pair, then the mean over the pairs. A pair is mostly a task that both
variants did.

```sql
SELECT paired_diff_ci(a.score_value, t.variant = 'prompt-2', t.task_id) AS effect
FROM trials AS t JOIN annotations AS a USING (trace_id)
WHERE a.name = 'pass' AND t.variant IN ('prompt-1', 'prompt-2');
```

```json
{"a":{"clusters":30,"max_cluster_share":0.03333333333333333,"mean":0.6,"n":30,"unknown":0},"b":{"clusters":30,"max_cluster_share":0.03333333333333333,"mean":0.9666666666666667,"n":30,"unknown":0},"df":29.0,"estimate":0.36666666666666664,"hi":0.5743004248529736,"level":0.95,"lo":0.1590329084803597,"pairs":30,"se":0.10152099984713352,"skipped":0,"unpaired":0}
```

`pairs` is how many pairs were used, and `unpaired` how many had only one arm. Those are
left out. Say in the `WHERE` clause which two variants you mean: everything that is not B is
A.

## `cuminc_ci`

```text
cuminc_ci(step, ended, at, cluster [, level])
```

The share of runs that ended in one way up to step `at`. It is a cumulative incidence, and
it counts runs that are still going on correctly. Give it one row for each run:

- `step`: the last step of the run
- `ended`: `1` if it ended in the way in question, `2` if in any other way, `0` if it still
  goes on
- `at`: the step to ask about, the same for the whole group

Which share of runs had failed within three spans?

```sql
SELECT cuminc_ci(steps, CASE WHEN score_value = 0 THEN 1 ELSE 2 END, 3, trace_id) AS failed
FROM (SELECT trace_id, max(step) AS steps FROM steps WHERE type = 'span' GROUP BY trace_id)
JOIN annotations USING (trace_id);
```

```json
{"at":3.0,"clusters":60,"ended":11,"ended_otherwise":3,"estimate":0.18333333333333332,"hi":0.2898769527942358,"left_running":0,"level":0.95,"lo":0.09787069252858434,"max_cluster_share":0.016666666666666666,"n":60,"se":0.049953682250364395,"skipped":0,"unknown":0}
```

`ended`, `ended_otherwise` and `left_running` count the runs up to that step. There is no
`df`.

## `path_diff`

```text
path_diff(is_b, step, label)
```

Compares the steps of two runs as `diff` compares the lines of two files. The result is a
JSON array of `[step_a, step_b, label]`. A step that only one run has is `null` in the other.

```sql
SELECT path_diff(trace_id = '9c1d...', step, name) AS diff
FROM steps WHERE trace_id IN ('4bf9...', '9c1d...') AND type = 'span';
```

```json
[[1,1,"answer question"],[2,2,"chat"],[null,3,"execute_tool lookup_order"],[null,4,"chat"]]
```

`label` decides what counts as the same step. Use `name` for the course of a run, or add
more, such as `name || ' ' || status`. For a row for each step:

```sql
SELECT pair ->> 0 AS step_a, pair ->> 1 AS step_b, pair ->> 2 AS name
FROM (SELECT unnest(json_get_array(path_diff(trace_id = '9c1d...', step, name))) AS pair
      FROM steps WHERE trace_id IN ('4bf9...', '9c1d...') AND type = 'span');
```

A path can have up to 65,536 steps, and two paths can differ in up to 2,048 steps. Beyond
that the query fails.

## How they are tested

The tests compare the results with R: `t.test`, `survey::svyratio` and `survival::survfit`.
The script is
[`statistics.R`](../../rust/crates/vela-sql/testdata/statistics.R).

A function never decides whether an effect is real, and nothing is withheld. Whether the
variants were assigned at random is in the column `assignment` of `trials`.
