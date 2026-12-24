---
description: Columns of trials, steps and annotations, the attributes that fill them, and how to send trials with an OpenTelemetry SDK.
---

# Trials, steps and judgements

`vela sql` has three tables for [evals](../concepts/evals.md): `trials`, `steps` and
`annotations`. They are computed from spans and logs in each query and store nothing.

> [!NOTE]
> These tables are on `main` and not yet in a release. The last release is 0.3.0. See
> [Install](../install.md#unreleased-features).

## `trials`

One row for each trace whose root span has the attribute `task.id` or `variant`.

| Column | Type | From |
| --- | --- | --- |
| `trace_id` | TEXT | The trace |
| `ts_ms`, `end_ms` | BIGINT | Start and end of the root span, epoch milliseconds |
| `duration_ms` | DOUBLE | Duration of the root span |
| `service` | TEXT | `service.name` |
| `name` | TEXT | Name of the root span |
| `status` | TEXT | `unset`, `ok` or `error` |
| `error_type` | TEXT | `error.type`. Tells a failure of the infrastructure from one of the variant |
| `task_id`, `task_version` | TEXT | `task.id`, `task.version` |
| `variant` | TEXT | `variant` |
| `attempt` | BIGINT | `attempt` |
| `assignment` | TEXT | `assignment` |
| `session_id` | TEXT | `session.id`, else `gen_ai.conversation.id` |
| `attributes`, `resource` | TEXT | All attributes, as JSON |

The root span is stored when it ends. So a trial that still runs, or that was killed, has
steps but no row here.

## `steps`

Everything that happened in a trace, in order. All traces have steps, not only trials.

| Column | Type | Meaning |
| --- | --- | --- |
| `trace_id` | TEXT | The trace |
| `step` | BIGINT | Number from 1, in the order of time |
| `ts_ms` | BIGINT | Start, epoch milliseconds |
| `type` | TEXT | `span`, `event` (of a span) or `log` |
| `name` | TEXT | Name of the span or event, or event name of the log |
| `status` | TEXT | Status of a span, level of a log |
| `duration_ms` | DOUBLE | Only for spans |
| `service` | TEXT | `service.name` |
| `span_id`, `parent_span_id` | TEXT | |
| `body` | TEXT | Only for logs. The text of spans and events is in `attributes` |
| `attributes` | TEXT | JSON |

Judgements are not steps.

Read a long run in pages, and search in chosen runs:

```sql
SELECT step, type, name, status, left(body, 500) AS body
FROM steps WHERE trace_id = '4bf9...' AND step BETWEEN 1 AND 50 ORDER BY step;

SELECT trace_id, step, name FROM steps
WHERE trace_id IN (SELECT trace_id FROM trials WHERE variant = 'new' AND status = 'error')
  AND (body ~ 'permission denied' OR attributes ~ 'permission denied');
```

- With literal trace ids, only those traces are read. With a subquery, all traces of the
  time range are numbered first, so set `--from` and `--to`.
- A range also cuts a trace that begins before it. `step` then counts from the first record
  in the range. Use the same range for all pages of a trace, or none.

## `annotations`

One row for each judgement: a log with the event name `gen_ai.evaluation.result`.

| Column | Type | From the attribute |
| --- | --- | --- |
| `ts_ms`, `received_ns` | BIGINT | Time of the judgement (ms), and of its arrival (ns) |
| `service` | TEXT | `service.name` |
| `name` | TEXT | `gen_ai.evaluation.name`: what was judged, such as `pass` |
| `score_value` | DOUBLE | `gen_ai.evaluation.score.value` |
| `score_label` | TEXT | `gen_ai.evaluation.score.label` |
| `explanation` | TEXT | `gen_ai.evaluation.explanation` |
| `grader`, `grader_version` | TEXT | `vela.grader`, `vela.grader.version` |
| `evidence` | TEXT | `vela.evidence` |
| `trace_id` | TEXT | Trace id of the log: the trial |
| `span_id` | TEXT | Span id of the log: one step, if it is about one |
| `vela_key` | TEXT | `vela.key` |
| `attributes`, `resource` | TEXT | All attributes, as JSON |

Of several judgements with the same `vela.key`, only the last one received is there. A key
has at most 256 bytes. Without a key, each judgement stands for itself, and a grader that
runs twice counts twice.

A trial with several judgements gives several rows in a join. Filter by `name`, `grader`
and `grader_version`, so that each trial counts once:

```sql
SELECT t.variant, mean_ci(a.score_value, t.task_id) AS pass_rate
FROM trials AS t JOIN annotations AS a USING (trace_id)
WHERE a.name = 'pass' AND a.grader = 'tests' AND a.grader_version = '3'
GROUP BY t.variant;
```

To see trials that nobody judged, use `LEFT JOIN` and put the conditions on `annotations`
in the `ON` clause.

## Store them

Vela stores no traces by default. Trials need the mode `full`, because the other modes drop
attributes, events and healthy spans:

```toml
[signals.traces]
mode = "full"

[[streams]]
service = "support-bot"
keep = true
```

`keep = true` applies to the traces and logs of the service. See
[Keep a stream for good](../guides/retention.md#keep-a-stream-for-good).

## Send with an OpenTelemetry SDK

This Python program sends one trial and its judgement with the official SDK. It needs
version 1.46 or newer:

```bash
pip install 'opentelemetry-sdk>=1.46' opentelemetry-exporter-otlp-proto-http
export OTEL_SERVICE_NAME=support-bot
export OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4318
python trial.py
```

```python title="trial.py"
import json, time
from opentelemetry import trace
from opentelemetry.logs import LogRecord, SeverityNumber, get_logger, set_logger_provider
from opentelemetry.exporter.otlp.proto.http.log_exporter import OTLPLogExporter
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.logs import LoggerProvider
from opentelemetry.sdk.logs.export import BatchLogRecordProcessor
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

traces = TracerProvider()
traces.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
trace.set_tracer_provider(traces)
logs = LoggerProvider()
logs.add_log_record_processor(BatchLogRecordProcessor(OTLPLogExporter()))
set_logger_provider(logs)
tracer = trace.get_tracer("evals")

with tracer.start_as_current_span("answer question", attributes={
        "task.id": "order-200", "variant": "prompt-2", "attempt": 1}) as root:
    with tracer.start_as_current_span("chat", attributes={
            "gen_ai.operation.name": "chat",
            "gen_ai.input.messages": json.dumps([
                {"role": "user", "parts": [{"type": "text", "content": "Where is order-200?"}]}]),
            "gen_ai.output.messages": json.dumps([
                {"role": "assistant", "parts": [{"type": "text", "content": "It is shipped."}]}])}):
        pass                                        # call the model here
    trace_id = format(root.get_span_context().trace_id, "032x")
    get_logger("evals").emit(LogRecord(             # in the span, so it has its trace id
        timestamp=time.time_ns(),
        event_name="gen_ai.evaluation.result",
        severity_number=SeverityNumber.INFO,
        attributes={
            "gen_ai.evaluation.name": "pass",
            "gen_ai.evaluation.score.value": 1.0,
            "vela.grader": "exact-answer",
            "vela.grader.version": "1",
            "vela.key": f"{trace_id}/pass/exact-answer/1"}))

traces.shutdown()
logs.shutdown()
```

Then:

```bash
vela sql "SELECT t.task_id, t.variant, a.name, a.score_value
          FROM trials AS t JOIN annotations AS a USING (trace_id)" --data-dir data
```

```text
task_id	variant	name	score_value
order-200	prompt-2	pass	1.0
# coverage=complete rows=1 truncated=false
```

A log that is sent outside of the span needs the trace id of the trial set by hand: a
grader that runs later reads it from `trials`. The
[tutorial](../tutorials/compare-agent-variants.md) does this without an SDK.

## Tables of agent contexts

`requests`, `context`, `messages` and `transcript` show what an agent sent with each model
request. They are **experimental** and described in
[See what an agent sent to its model](../guides/agent-contexts.md#columns).
