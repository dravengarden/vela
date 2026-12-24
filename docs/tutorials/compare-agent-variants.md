---
description: Record trials of two prompts, judge them, compare them with a confidence interval, and find out why one of them fails.
---

# Compare two versions of an agent

In this tutorial you run a small agent with two prompts on 30 tasks. You store the runs
and the judgements in Vela, and then answer three questions:

1. Is prompt 2 better, and how sure is that?
2. What went wrong in a run that failed?
3. What did the good run do differently?

The agent is a script with invented answers, so you need no model and no API key. It needs
Vela, Python 3.9 or newer, and about ten minutes. [Evals](../concepts/evals.md) explains
the terms.

> [!NOTE]
> `vela sql` and the tables for evals are on `main` and not yet in a release. The last
> release is 0.3.0. See [Install](../install.md#unreleased-features).

## 1. Start Vela

Work in an empty directory. Save this as `vela.toml`:

```toml title="vela.toml"
machine = "demo"

[server]
http_listen = "127.0.0.1:4318"

[storage]
data_dir = "data"

[signals.traces]
mode = "full"

[[streams]]
service = "support-bot"
keep = true
```

- `mode = "full"` stores every span with all of its attributes.
- `keep = true` means that Vela never removes data of this service. If its size limit is
  reached, new data is refused instead.

```bash
vela serve --config vela.toml
```

```text
vela serve listening on http://127.0.0.1:4318
```

## 2. Record the trials

The agent answers questions such as "Where is order-103?". It can look up the order with a
tool. `prompt-2` tells it to do so before it answers, `prompt-1` does not.

Save this as `evals.py`. For your own agent, replace the inside of `run_trial`.

<details>
<summary>evals.py</summary>

```python title="evals.py"
import json, random, secrets, subprocess, sys, time, urllib.request

URL = "http://127.0.0.1:4318"          # http_listen of vela.toml
DATA_DIR = "data"
PROMPTS = {
    "prompt-1": "You answer questions about orders.",
    "prompt-2": "You answer questions about orders. Look up the order before you answer.",
}
STATES = ["shipped", "delivered", "cancelled"]
TASKS = {f"order-{n}": STATES[n % 3] for n in range(101, 131)}      # task -> right answer


def attributes(values):
    def value(v):
        if isinstance(v, bool):
            return {"boolValue": v}
        if isinstance(v, int):
            return {"intValue": str(v)}
        if isinstance(v, float):
            return {"doubleValue": v}
        return {"stringValue": v if isinstance(v, str) else json.dumps(v)}
    return [{"key": k, "value": value(v)} for k, v in values.items()]


def post(path, body):
    request = urllib.request.Request(URL + path, json.dumps(body).encode(),
                                     {"content-type": "application/json"})
    urllib.request.urlopen(request).read()


RESOURCE = {"attributes": attributes({"service.name": "support-bot"})}


def run_trial(task, variant, start_ns):
    """One trial: a root span and a child span for each step. Replace the inside with your agent."""
    trace_id, root_id, spans = secrets.token_hex(16), secrets.token_hex(8), []
    clock = start_ns

    def span(name, ms, values, span_id=None, parent=root_id, start=None):
        nonlocal clock
        begin = clock if start is None else start
        clock = begin + int(ms * 1e6) if start is None else clock
        spans.append({"traceId": trace_id, "spanId": span_id or secrets.token_hex(8),
                      "parentSpanId": parent, "name": name, "kind": 1,
                      "startTimeUnixNano": str(begin), "endTimeUnixNano": str(clock),
                      "attributes": attributes(values)})

    def chat(messages, answer, ms):
        span("chat", ms, {
            "gen_ai.operation.name": "chat", "gen_ai.request.model": "example-model",
            "gen_ai.system_instructions": [{"type": "text", "content": PROMPTS[variant]}],
            "gen_ai.input.messages": messages, "gen_ai.output.messages": [answer],
            "gen_ai.usage.input_tokens": 40 + 30 * len(messages),
            "gen_ai.usage.output_tokens": 12})

    def text(role, content):
        return {"role": role, "parts": [{"type": "text", "content": content}]}

    messages = [text("user", f"Where is {task}?")]
    looks_up = variant == "prompt-2" or random.random() < 0.5
    if looks_up:
        call = {"role": "assistant", "parts": [{"type": "tool_call", "id": "call-1",
                "name": "lookup_order", "arguments": {"order": task}}]}
        chat(messages, call, random.uniform(300, 600))
        found = TASKS[task] if random.random() < 0.9 else "unknown"
        span("execute_tool lookup_order", random.uniform(20, 60), {
            "gen_ai.operation.name": "execute_tool", "gen_ai.tool.name": "lookup_order"})
        messages += [call, {"role": "tool", "parts": [
            {"type": "tool_call_response", "id": "call-1", "response": {"state": found}}]}]
        said = found
    else:
        said = "shipped"                                            # a guess
    chat(messages, text("assistant", f"It is {said}."), random.uniform(300, 600))
    span("answer question", 0, {
        "task.id": task, "task.version": "1", "variant": variant, "attempt": 1,
        "assignment": "paired", "session.id": f"{task}-{variant}",
        "app.answer": said}, span_id=root_id, parent="", start=start_ns)
    post("/v1/traces", {"resourceSpans": [{"resource": RESOURCE, "scopeSpans": [{"spans": spans}]}]})


def grade():
    """Read the trials that are stored, compare each with the right answer, send a judgement."""
    out = subprocess.run(["vela", "sql", "--data-dir", DATA_DIR, "--objects", "--json", "--limit", "10000",
                          "SELECT trace_id, task_id, attributes ->> 'app.answer' AS answer FROM trials"],
                         capture_output=True, text=True, check=True).stdout
    records = []
    for trial in json.loads(out)["rows"]:
        right = TASKS[trial["task_id"]]
        passed = trial["answer"] == right
        records.append({
            "timeUnixNano": str(time.time_ns()), "eventName": "gen_ai.evaluation.result",
            "traceId": trial["trace_id"], "severityNumber": 9,
            "attributes": attributes({
                "gen_ai.evaluation.name": "pass",
                "gen_ai.evaluation.score.value": 1.0 if passed else 0.0,
                "gen_ai.evaluation.score.label": "pass" if passed else "fail",
                "gen_ai.evaluation.explanation": f"said {trial['answer']}, right is {right}",
                "vela.grader": "exact-answer", "vela.grader.version": "1",
                "vela.key": f"{trial['trace_id']}/pass/exact-answer/1"})})
    post("/v1/logs", {"resourceLogs": [{"resource": RESOURCE, "scopeLogs": [{"logRecords": records}]}]})
    print(f"graded {len(records)} trials")


if sys.argv[1] == "run":
    random.seed(1)
    start = time.time_ns() - 600 * 10**9
    for i, task in enumerate(TASKS):
        for j, variant in enumerate(PROMPTS):
            run_trial(task, variant, start + (2 * i + j) * 5 * 10**9)
    print(f"ran {2 * len(TASKS)} trials")
else:
    grade()
```

</details>

Three parts matter:

- The **root span** has `task.id`, `variant`, `attempt` and `assignment`. It makes the
  trace a trial.
- Each **child span** is a step. The span of a model request has the messages in
  `gen_ai.input.messages` and `gen_ai.output.messages`.
- A **judgement** is a log with the event name `gen_ai.evaluation.result` and the trace id
  of the trial.

Run each task once with each prompt:

```bash
python3 evals.py run
```

```text
ran 60 trials
```

Each trial is a row in the table `trials`:

```bash
vela sql "SELECT trace_id, task_id, variant, round(duration_ms) AS ms
          FROM trials ORDER BY ts_ms LIMIT 4" --data-dir data
```

```text
trace_id	task_id	variant	ms
bde422ef6cd7d211f2c2bcdf84132667	order-101	prompt-1	1033.0
20e13b587cdf53c5b2b67b98cc2cb61a	order-101	prompt-2	815.0
42d4a07c14ad5ef159f8ed1f0601f2cd	order-102	prompt-1	902.0
5fedf9f370ed8239bf4314694bf675fb	order-102	prompt-2	1046.0
# coverage=complete rows=4 truncated=false
```

Your trace ids are different. The other numbers should be the same, as the script starts
its random numbers from a fixed value.

## 3. Judge them

The grader compares each stored answer with the right one, and sends a judgement:

```bash
python3 evals.py grade
```

```text
graded 60 trials
```

You can run it again. Each judgement has a `vela.key` made of the trace id, the name, the
grader and its version, so the second run replaces the first:

```bash
python3 evals.py grade
vela sql "SELECT count(*) AS n FROM annotations" --data-dir data
```

```text
graded 60 trials
n
60
# coverage=complete rows=1 truncated=false
```

If you change how the grader decides, raise its version. Old and new judgements then stand
side by side.

## 4. Compare the prompts

First the pass rate of each prompt. `mean_ci` gives a mean with its 95% confidence
interval, as a JSON object:

```bash
vela sql "SELECT variant, trials,
                 round(json_get_float(ci, 'estimate'), 2) AS pass_rate,
                 round(json_get_float(ci, 'lo'), 2) AS lo,
                 round(json_get_float(ci, 'hi'), 2) AS hi
          FROM (SELECT t.variant, count(*) AS trials,
                       mean_ci(a.score_value, t.task_id) AS ci
                FROM trials AS t JOIN annotations AS a USING (trace_id)
                WHERE a.name = 'pass' AND a.grader = 'exact-answer'
                GROUP BY t.variant)
          ORDER BY variant" --data-dir data
```

```text
variant	trials	pass_rate	lo	hi
prompt-1	30	0.6	0.41	0.79
prompt-2	30	0.97	0.9	1.03
# coverage=complete rows=2 truncated=false
```

An upper limit above 1 is no mistake. The interval uses the t distribution, which does not
know that a rate ends at 1. This happens close to 0 or 1 and with few tasks.

Both prompts did the same tasks. So compare within each task, with `paired_diff_ci`:

```bash
vela sql "SELECT paired_diff_ci(a.score_value, t.variant = 'prompt-2', t.task_id) AS effect
          FROM trials AS t JOIN annotations AS a USING (trace_id)
          WHERE a.name = 'pass' AND a.grader = 'exact-answer'" --data-dir data
```

The result is one line. Here it is on several lines, with rounded numbers:

```json
{
  "estimate": 0.367, "lo": 0.159, "hi": 0.574, "level": 0.95,
  "pairs": 30, "unpaired": 0, "skipped": 0, "se": 0.102, "df": 29.0,
  "a": {"mean": 0.600, "n": 30, "clusters": 30, "unknown": 0, "max_cluster_share": 0.033},
  "b": {"mean": 0.967, "n": 30, "clusters": 30, "unknown": 0, "max_cluster_share": 0.033}
}
```

Prompt 2 passes 37 percentage points more often. The interval goes from 16 to 57 points and
does not contain zero. `pairs` says that all 30 tasks could be compared, and `unpaired` and
`unknown` say that nothing was left out.

## 5. Read a run that failed

What do the failures of prompt 1 have in common? The grader wrote an explanation:

```bash
vela sql "SELECT a.explanation, count(*) AS n
          FROM annotations AS a JOIN trials AS t USING (trace_id)
          WHERE a.score_label = 'fail' AND t.variant = 'prompt-1'
          GROUP BY 1 ORDER BY 2 DESC" --data-dir data
```

```text
explanation	n
said shipped, right is delivered	6
said shipped, right is cancelled	5
said unknown, right is cancelled	1
# coverage=complete rows=3 truncated=false
```

It mostly says "shipped". To see why, find a task that failed with prompt 1 and passed
with prompt 2:

```bash
vela sql "SELECT f.task_id, f.trace_id AS failed, p.trace_id AS passed
          FROM trials AS f JOIN annotations AS fa ON fa.trace_id = f.trace_id
          JOIN trials AS p ON p.task_id = f.task_id
          JOIN annotations AS pa ON pa.trace_id = p.trace_id
          WHERE f.variant = 'prompt-1' AND fa.score_value = 0
            AND p.variant = 'prompt-2' AND pa.score_value = 1
          ORDER BY 1 LIMIT 1" --data-dir data
```

```text
task_id	failed	passed
order-103	ce50ef63d89db3e33594d55cc9c12164	b75def7831ed624e34dd49765b7f90d1
# coverage=complete rows=1 truncated=false
```

Put your two ids in variables, and read what the model saw and said in the failed run:

```bash
failed=ce50ef63d89db3e33594d55cc9c12164
passed=b75def7831ed624e34dd49765b7f90d1

vela sql "SELECT part, position, role, body FROM transcript
          WHERE trace_id = '$failed'
          ORDER BY ts_ms, array_position(['instructions', 'tools', 'input', 'output'], part), position" \
  --data-dir data
```

```text
part	position	role	body
instructions	0	system	{"content":"You answer questions about orders.","type":"text"}
input	0	user	{"parts":[{"content":"Where is order-103?","type":"text"}],"role":"user"}
output	0	assistant	{"parts":[{"content":"It is shipped.","type":"text"}],"role":"assistant"}
# coverage=complete rows=3 truncated=false
```

The model answered without looking up the order. It guessed.

## 6. Compare the two runs

`path_diff` puts the steps of two runs side by side. A step that only one of them has is
`NULL` in the other:

```bash
vela sql "SELECT pair ->> 0 AS failed, pair ->> 1 AS passed, pair ->> 2 AS step
          FROM (SELECT unnest(json_get_array(path_diff(trace_id = '$passed', step, name))) AS pair
                FROM steps
                WHERE trace_id IN ('$failed', '$passed') AND type = 'span')" --data-dir data
```

```text
failed	passed	step
1	1	answer question
2	2	chat
NULL	3	execute_tool lookup_order
NULL	4	chat
# coverage=complete rows=4 truncated=false
```

The run that passed called `lookup_order` and then asked the model again. Is that the
reason in general, and not only for this task? Compare all runs by whether they used the
tool:

```bash
vela sql "SELECT tool, count(*) AS trials, avg(score_value) AS pass_rate
          FROM (SELECT t.trace_id, a.score_value,
                       count(*) FILTER (WHERE s.name = 'execute_tool lookup_order') > 0 AS tool
                FROM trials AS t JOIN annotations AS a USING (trace_id)
                JOIN steps AS s ON s.trace_id = t.trace_id
                GROUP BY t.trace_id, a.score_value)
          GROUP BY tool ORDER BY tool" --data-dir data
```

```text
tool	trials	pass_rate
false	14	0.21428571428571427
true	46	0.9565217391304348
# coverage=complete rows=2 truncated=false
```

## What you did

You recorded trials with plain OpenTelemetry spans, judged them with a script of your own,
and compared them. Nothing in Vela was specific to this agent.

To try again, stop the server and delete the directory `data`. A second `run` without this
adds 60 more trials of the same tasks; the statistics would then take the mean of both for
each task.

## Next

- Send trials with [an OpenTelemetry SDK](../reference/evals.md#send-with-an-opentelemetry-sdk)
  instead of plain JSON.
- Compare more than pass rates: tokens, duration, number of steps. All
  [statistics functions](../reference/statistics.md) take any number.
- Read [what an agent sent to its model](../guides/agent-contexts.md) when it edits its
  own context.
- Let a coding agent ask these questions: [Connect an agent](../guides/connect-an-agent.md).
