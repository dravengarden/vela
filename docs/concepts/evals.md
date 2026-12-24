---
description: Trials, steps, judgements and graders, how they are stored as OpenTelemetry data, and what Vela does not do.
---

# Evals

An eval asks whether an agent, a prompt or a model got better. You let two variants do the
same tasks, judge each result, and compare. Vela stores the runs and the judgements next to
your other telemetry, and answers questions about them in SQL, with confidence intervals.

> [!NOTE]
> `vela sql` and the tables for evals are on `main` and not yet in a release. The last
> release is 0.3.0. See [Install](../install.md#unreleased-features). The tables
> `requests`, `context`, `messages` and `transcript` are **experimental**: their names and
> columns can still change.

## What Vela does not do

- **It does not run evals.** Your own script or test runner starts the agent.
- **It does not grade.** A test, a person or a model decides, and sends the judgement to
  Vela.
- **It gives no verdict.** You get an estimate, its interval and what weakens it. Nothing
  says "better" or "significant".
- **It has no dashboard.** You ask with `vela sql`, or an agent asks through
  [MCP](../guides/connect-an-agent.md).

## The parts

```text
trial          one run of a variant on a task             a trace
 ├─ step       something that happened in it              a span, a span event or a log
 └─ judgement  what a grader says about it, or a step     a log
```

**Trial.** One run: a trace whose root span has the attribute `task.id` or `variant`. The
table `trials` has one row for each.

**Step.** Every span, span event and log in the trace, numbered in the order of time. The
table `steps` has them, so you can read a run from its first step to its last.

**Judgement.** A statement about a trial or one of its steps, with a score, a label or
both. The table `annotations` has them. Several graders can judge the same trial.

**Grader.** Whoever made the judgement: a test, a person, or a model with a prompt. Its
name and version are part of the judgement, because a new version is a new way to measure.

**Evidence.** What the judgement rests on, such as the id of a span or a path to a test
report. It lets you check the grader.

Nothing here is a format of its own. Trials are spans and judgements are logs, so any
OpenTelemetry SDK can send them, also for real sessions of users:

| Attribute of the root span | Meaning |
| --- | --- |
| `task.id`, `task.version` | What was to be done. Leave it out for real sessions |
| `variant` | What you compare: a name or digest of model, prompt, tools and settings |
| `attempt` | Number of the try, if a task runs more than once |
| `assignment` | How the variant was chosen, such as `random` or `paired` |
| `session.id` or `gen_ai.conversation.id` | What repeated trials have in common |
| `error.type` | Tells a failure of the infrastructure from one of the variant |

Vela defines `task.*`, `variant`, `attempt` and `assignment`. `session.id`, `error.type`
and `gen_ai.*` are names from the semantic conventions of OpenTelemetry.

## Why a judgement is a log of its own

A judgement often comes later than the run, and it can change: a grader had a bug, or a
person looks again. A span cannot be edited once it is stored. So a judgement is a new log
that points at the trial with its `trace_id`. Its event name is `gen_ai.evaluation.result`,
which OpenTelemetry defines for this.

To correct one, send another log with the same `vela.key`. The last one counts, in every
table and query. The file keeps the earlier one until retention removes it. Build the key
from what makes a judgement unique:

```text
<trace id>/<span id, for one step>/<name>/<grader>/<version of the grader>
```

With such a key, running a grader twice does not count twice, and version 2 of a grader
stands next to version 1 so that you can compare them.

## Why a cluster counts once

Ten runs of one task are not ten independent observations: an easy task passes ten times.
An interval that treats them as ten is too narrow. So every
[statistics function](../reference/statistics.md) takes a *cluster*, such as the task or
the session, and counts each cluster once.

If both variants did the same tasks, compare within each task with `paired_diff_ci`. This
removes the differences between tasks, and needs fewer runs to see an effect.

Vela reports what it could not use: `unknown` for trials without a score, `unpaired` for
tasks that only one variant did, and `max_cluster_share` for one cluster that outweighs the
others. It gives no interval, and says why, if there is only one cluster or no variation.

## What the agent saw

A score tells you that a run failed. To see why, read what the model was given. If your
instrumentation records messages, Vela stores each message once for its run and keeps the
order in which each request had them. The table `transcript` puts a request together again.
See [See what an agent sent to its model](../guides/agent-contexts.md).

## What to keep

- Store traces with `mode = "full"`. The other modes drop attributes and healthy spans.
- Set `keep = true` on the streams of your evals. Otherwise they go after 24 hours
  (traces) or 72 hours (logs).
- A [view](views.md) can keep pass rates by variant for a year without the runs. It cannot
  give confidence intervals.

## Next

- [Compare two versions of an agent](../tutorials/compare-agent-variants.md), from the
  first trial to the difference between two runs.
- [Trials, steps and judgements](../reference/evals.md): all columns.
- [Statistics](../reference/statistics.md): all functions.
